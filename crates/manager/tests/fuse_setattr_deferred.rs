//! SETATTR on a file this mount has open for writing goes out with the close
//! (or an fsync), not as a write of its own; and a CREATE takes its lease
//! beside the create, releasing it when the create fails.
//!
//! Two `FsState`s stand for two mounts, driven through
//! `dispatch::handle_request` — no kernel involved.

mod support;

use std::time::{Duration, SystemTime};

use autumn_fs::ino_lease::{self as lease, AcquireResult};
use autumn_client::ClusterClient;
use autumn_fs::schema::{self, ROOT_INO};
use autumn_fs::state::FsState;
use autumn_fs::{key, meta};
use autumn_fuse::bridge::{self, FsRequest};
use autumn_fuse::dispatch;
use autumn_rpc::client::RpcClient;
use autumn_rpc::lease_rpc::MODE_WRITE as LEASE_MODE_WRITE;

use support::*;

const O_RDWR: i32 = 2;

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
    register_two_nodes(&mgr, n1, n2, 203).await;
    let (log, row, meta) = create_three_streams(&mgr).await;
    upsert_partition(&mgr, 20301, log, row, meta, b"", b"\xff\xff\xff\xff").await;
    let ps_addr = pick_addr();
    start_partition_server(203, mgr_addr, ps_addr);
    compio::time::sleep(Duration::from_millis(1500)).await;
    let _ = RpcClient::connect(ps_addr).await.unwrap();
    create_namespaces(mgr_addr, &["fs"]).await;
    drop(ClusterClient::connect_raw(&mgr_addr.to_string()).await.expect("connect"));
    (mgr_addr, dirs)
}

async fn mount(mgr_addr: std::net::SocketAddr) -> FsState {
    let mut state = FsState::new(&mgr_addr.to_string()).await.expect("FsState::new");
    dispatch::init_root(&mut state).await.expect("init_root");
    state.pipelined_writes = true;
    state
}

async fn call<T: Send + 'static>(state: &mut FsState, make: impl FnOnce(bridge::Reply<T>) -> FsRequest) -> anyhow::Result<T> {
    let (reply, rx) = bridge::reply_channel();
    dispatch::handle_request(state, make(reply), None).await;
    rx.recv_timeout(Duration::from_secs(10)).expect("reply")
}

async fn create(state: &mut FsState, name: &str) -> anyhow::Result<u64> {
    call(state, |reply| FsRequest::Create { by: autumn_fs::meta::Creator::Process, parent: ROOT_INO, name: name.into(), mode: 0o644, flags: O_RDWR, reply })
        .await
        .map(|(_, ino)| ino)
}

async fn setattr(state: &mut FsState, ino: u64, mode: Option<u32>, mtime_secs: Option<u64>) -> autumn_fuse::fuser::FileAttr {
    let mtime = mtime_secs.map(|s| autumn_fuse::fuser::TimeOrNow::SpecificTime(SystemTime::UNIX_EPOCH + Duration::from_secs(s)));
    call(state, |reply| FsRequest::SetAttr { ino, mode, uid: None, gid: None, size: None, atime: None, mtime, reply })
        .await
        .expect("setattr")
}

/// The inode as stored in the KV, read past every cache.
async fn stored(probe: &mut FsState, ino: u64) -> schema::InodeMeta {
    let raw = probe.kv_get(&key::inode_key(ino)).await.expect("inode");
    schema::decode_inode_meta(&raw).expect("decode")
}

#[test]
fn setattr_under_an_open_write_fd_goes_out_with_the_close() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot().await;
        let mut a = mount(mgr_addr).await;
        let mut probe = mount(mgr_addr).await;

        // `cp -a`: create, write, set mtime and mode, close.
        let ino = create(&mut a, "copied").await.expect("create");
        let wrote = call(&mut a, |reply| FsRequest::Write { ino, offset: 0, data: vec![7; 4096], reply }).await.expect("write");
        assert_eq!(wrote, 4096);
        let attr = setattr(&mut a, ino, None, Some(1_000_000)).await;
        assert_eq!(attr.mtime, SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000));
        let attr = setattr(&mut a, ino, Some(0o600), None).await;
        assert_eq!(attr.perm, 0o600);
        let before_close = stored(&mut probe, ino).await;
        assert_eq!(before_close.mode & 0o7777, 0o644, "the chmod was written before the close");

        // This mount answers what it set.
        let attr = call(&mut a, |reply| FsRequest::GetAttr { ino, reply }).await.expect("getattr");
        assert_eq!((attr.perm, attr.size), (0o600, 4096));

        call(&mut a, |reply| FsRequest::Flush { ino, reply }).await.expect("flush");
        call(&mut a, |reply| FsRequest::Release { ino, flags: O_RDWR, flush: true, reply }).await.expect("release");
        let after = stored(&mut probe, ino).await;
        assert_eq!(after.mode & 0o7777, 0o600, "the close did not write the chmod");
        assert_eq!(after.mtime_secs, 1_000_000, "the write's mtime replaced the one cp -a set");
        assert_eq!(after.size, 4096);
        let seen = call(&mut probe, |reply| FsRequest::GetAttr { ino, reply }).await.expect("getattr B");
        assert_eq!(seen.perm, 0o600, "another mount does not see the chmod after the close");

        // An fsync writes it too.
        call(&mut a, |reply| FsRequest::Open { ino, flags: O_RDWR, reply }).await.expect("reopen");
        setattr(&mut a, ino, Some(0o640), None).await;
        assert_eq!(stored(&mut probe, ino).await.mode & 0o7777, 0o600);
        call(&mut a, |reply| FsRequest::Fsync { ino, datasync: false, reply }).await.expect("fsync");
        assert_eq!(stored(&mut probe, ino).await.mode & 0o7777, 0o640, "the fsync did not write the chmod");
        call(&mut a, |reply| FsRequest::Release { ino, flags: O_RDWR, flush: true, reply }).await.expect("release");

        // With no write fd open, the chmod is written at once.
        setattr(&mut a, ino, Some(0o604), None).await;
        assert_eq!(stored(&mut probe, ino).await.mode & 0o7777, 0o604, "a chmod of a closed file waited");
    });
}

#[test]
fn a_create_that_loses_the_name_gives_its_lease_back() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot().await;
        let mut a = mount(mgr_addr).await;
        let first = create(&mut a, "taken").await.expect("create");
        call(&mut a, |reply| FsRequest::Release { ino: first, flags: O_RDWR, flush: true, reply }).await.expect("release");

        let next = a.next_inode;
        let e = create(&mut a, "taken").await.expect_err("a second create of one name");
        assert!(e.to_string().contains("EEXIST"), "{e:#}");
        assert_eq!(a.next_inode, next + 1, "the failed create did not use the next inode");
        assert!(!a.held_leases.borrow().contains_key(&next));

        // Its lease was released: another client takes the writer at once.
        let other = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("connect");
        let id = lease::LeaseHolder::new(autumn_rpc::lease_rpc::CLIENT_KIND_FUSE, "other");
        let got = lease::acquire(&other, &id, next, LEASE_MODE_WRITE).await.expect("acquire");
        assert!(matches!(got, AcquireResult::Granted(_)), "the failed create kept its lease: {got:?}");
        assert!(!meta::fetch_inode(&mut a, next).await.is_ok(), "the failed create left its inode");
    });
}
