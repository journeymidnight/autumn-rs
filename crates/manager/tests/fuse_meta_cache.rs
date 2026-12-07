//! What a mount remembers about stored metadata, to skip reads:
//!
//! - Directory attributes (`FsState::dir_attrs`): this mount's own changes show
//!   at once; another mount's within the TTL.
//! - The bytes it last saw of an inode (`FsState::stored_inodes`), the first
//!   compare-and-set baseline of its next change: a change made elsewhere
//!   since must not swallow this one.
//!
//! Two `FsState`s stand for two mounts, driven through
//! `dispatch::handle_request` — no kernel involved.

mod support;

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use autumn_client::ClusterClient;
use autumn_fs::schema::{self, ROOT_INO};
use autumn_fs::state::{DirAttrs, FsState};
use autumn_fs::{key, meta};
use autumn_fuse::bridge::{self, FsRequest};
use autumn_fuse::dispatch;
use autumn_rpc::client::RpcClient;

use support::*;

const O_RDWR: i32 = 2;
const TTL: Duration = Duration::from_millis(1000);

async fn boot() -> (std::net::SocketAddr, Vec<tempfile::TempDir>) {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let mut dirs = Vec::new();
    let (n1, n2) = (pick_addr(), pick_addr());
    for (addr, id) in [(n1, 1), (n2, 2)] {
        let dir = tempfile::tempdir().expect("node dir");
        start_extent_node(addr, dir.path().to_path_buf(), id);
        dirs.push(dir);
    }
    let mgr = RpcClient::connect(mgr_addr).await.unwrap();
    register_two_nodes(&mgr, n1, n2, 204).await;
    let (log, row, meta) = create_three_streams(&mgr).await;
    upsert_partition(&mgr, 20401, log, row, meta, b"", b"\xff\xff\xff\xff").await;
    let ps_addr = pick_addr();
    start_partition_server(204, mgr_addr, ps_addr);
    compio::time::sleep(Duration::from_millis(1500)).await;
    let _ = RpcClient::connect(ps_addr).await.unwrap();
    create_namespaces(mgr_addr, &["fs"]).await;
    drop(ClusterClient::connect_raw(&mgr_addr.to_string()).await.expect("connect"));
    (mgr_addr, dirs)
}

async fn mount(mgr_addr: std::net::SocketAddr, dir_ttl: Option<Duration>) -> FsState {
    let mut state = FsState::new(&mgr_addr.to_string()).await.expect("FsState::new");
    dispatch::init_root(&mut state).await.expect("init_root");
    state.pipelined_writes = true;
    state.dir_attrs = dir_ttl.map(|t| Rc::new(RefCell::new(DirAttrs::new(t))));
    state
}

async fn call<T: Send + 'static>(state: &mut FsState, make: impl FnOnce(bridge::Reply<T>) -> FsRequest) -> anyhow::Result<T> {
    let (reply, rx) = bridge::reply_channel();
    dispatch::handle_request(state, make(reply), None).await;
    rx.recv_timeout(Duration::from_secs(10)).expect("reply")
}

async fn mkdir(state: &mut FsState, name: &str) -> u64 {
    call(state, |reply| FsRequest::Mkdir { by: autumn_fs::meta::Creator::Process, parent: ROOT_INO, name: name.into(), mode: 0o755, reply }).await.expect("mkdir").ino
}

async fn create_in(state: &mut FsState, parent: u64, name: &str) -> u64 {
    let ino = call(state, |reply| FsRequest::Create { by: autumn_fs::meta::Creator::Process, parent, name: name.into(), mode: 0o644, flags: O_RDWR, reply })
        .await
        .expect("create")
        .1;
    call(state, |reply| FsRequest::Release { ino, flags: O_RDWR, flush: true, reply }).await.expect("release");
    ino
}

async fn mtime(state: &mut FsState, ino: u64) -> std::time::SystemTime {
    call(state, |reply| FsRequest::GetAttr { ino, reply }).await.expect("getattr").mtime
}

/// Sleep into the next wall-clock second: directory mtimes move once a second.
async fn next_second() {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    compio::time::sleep(Duration::from_nanos(1_000_000_000 - now.subsec_nanos() as u64 + 50_000_000)).await;
}

#[test]
fn directory_attributes_show_this_mount_s_changes_at_once_and_others_within_the_ttl() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot().await;
        let mut a = mount(mgr_addr, Some(TTL)).await;
        let mut b = mount(mgr_addr, None).await;
        let d = mkdir(&mut a, "d").await;
        let before = mtime(&mut a, d).await;

        next_second().await;
        create_in(&mut a, d, "own").await;
        let own = mtime(&mut a, d).await;
        assert!(own > before, "this mount's create did not move the directory's mtime on its own GETATTR");

        next_second().await;
        create_in(&mut b, d, "theirs").await;
        let theirs = mtime(&mut b, d).await;
        assert!(theirs > own);
        compio::time::sleep(TTL + Duration::from_millis(100)).await;
        assert_eq!(mtime(&mut a, d).await, theirs, "another mount's change did not show after the TTL");
    });
}

#[test]
fn a_stale_baseline_does_not_swallow_a_change() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot().await;
        let mut a = mount(mgr_addr, None).await;
        let mut b = mount(mgr_addr, None).await;
        let ino = create_in(&mut a, ROOT_INO, "f").await;

        // A has the inode's bytes; B changes it; A then writes back exactly
        // what it last saw, which is a change now.
        let seen = meta::fetch_inode(&mut a, ino).await.expect("fetch");
        let mut theirs = seen.clone();
        theirs.mode = (theirs.mode & !0o7777) | 0o600;
        meta::put_inode(&mut b, ino, &theirs).await.expect("B's chmod");
        meta::put_inode(&mut a, ino, &seen).await.expect("A's write");
        let raw = b.kv_get(&key::inode_key(ino)).await.expect("read");
        let stored = schema::decode_inode_meta(&raw).expect("decode");
        assert_eq!(stored.mode & 0o7777, seen.mode & 0o7777, "A's write was taken as already stored");
    });
}

async fn chmod(state: &mut FsState, ino: u64, mode: u32) -> u16 {
    call(state, |reply| FsRequest::SetAttr { ino, mode: Some(mode), uid: None, gid: None, size: None, atime: None, mtime: None, reply })
        .await
        .expect("setattr")
        .perm
}

async fn perm(state: &mut FsState, ino: u64) -> u16 {
    call(state, |reply| FsRequest::GetAttr { ino, reply }).await.expect("getattr").perm
}

#[test]
fn a_directory_chmod_shows_on_this_mount_at_once() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot().await;
        let mut a = mount(mgr_addr, Some(Duration::from_secs(5))).await;
        let d = mkdir(&mut a, "d").await;
        assert_eq!(perm(&mut a, d).await, 0o755);
        assert_eq!(chmod(&mut a, d, 0o700).await, 0o700);
        assert_eq!(perm(&mut a, d).await, 0o700, "GETATTR answered the mode from before the chmod");
    });
}

#[test]
fn a_directory_changed_elsewhere_still_takes_this_mount_s_mtime() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot().await;
        let mut a = mount(mgr_addr, Some(Duration::from_secs(5))).await;
        let mut b = mount(mgr_addr, None).await;
        let d = mkdir(&mut a, "d").await;
        // A has created in `d` (it is a known parent) and caches its bytes.
        create_in(&mut a, d, "first").await;
        mtime(&mut a, d).await;
        chmod(&mut b, d, 0o700).await; // the cached bytes are stale now
        next_second().await;
        let before = mtime(&mut b, d).await;
        create_in(&mut a, d, "f").await;
        let raw = b.kv_get(&key::inode_key(d)).await.expect("read");
        let stored = schema::decode_inode_meta(&raw).expect("decode");
        let secs = before.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64;
        assert!(stored.mtime_secs > secs, "the create did not move the directory's mtime");
    });
}

#[test]
fn a_directory_chown_keeps_another_mount_s_chmod() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot().await;
        let mut a = mount(mgr_addr, Some(Duration::from_secs(5))).await;
        let mut b = mount(mgr_addr, None).await;
        let d = mkdir(&mut a, "d").await;
        assert_eq!(perm(&mut a, d).await, 0o755); // cached here at 0755
        chmod(&mut b, d, 0o700).await;
        call(&mut a, |reply| FsRequest::SetAttr { ino: d, mode: None, uid: Some(4242), gid: None, size: None, atime: None, mtime: None, reply })
            .await
            .expect("chown");
        let raw = b.kv_get(&key::inode_key(d)).await.expect("read");
        let stored = schema::decode_inode_meta(&raw).expect("decode");
        assert_eq!((stored.mode & 0o7777, stored.uid), (0o700, 4242), "the chown wrote back the cached mode");
    });
}
