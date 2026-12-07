//! What one shard of a mount does for an inode another shard owns
//! (`autumn_fuse::shard`): it hands the inode's part to the owner.
//!
//! - Shard 0's periodic sweeps reclaim each inode on its owner, behind that
//!   inode's requests: the sweep checks the inode is not open here, then
//!   reclaims under an EXCLUSIVE lease this mount's own Open does not conflict
//!   with, so a request of the inode must not run in between. Held here by
//!   holding the owner (`test_stall`): the tombstone must outlive two sweeps.
//! - A name resolved on one shard that names an inode of another: LOOKUP,
//!   UNLINK of an open file (reclaimed at its last close, on the owner), and
//!   RENAME over a file. Each must wait while the owner is held — finishing on
//!   the shard that resolved the name answers at once.
//! - An UNLINK answers before its data is reclaimed; the reclaim follows on
//!   the owner.
//!
//! One test, run in order: the held inode is one process-wide failpoint.

mod support;

use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

use autumn_client::ClusterClient;
use autumn_fs::key;
use autumn_fs::schema::ROOT_INO;
use autumn_fs::state::{ino_shard, FsState};
use autumn_fuse::bridge::{self, FsRequest};
use autumn_fuse::dispatch;
use autumn_fuse::shard::{name_shard, test_stall, Shards};
use autumn_rpc::client::RpcClient;

use support::*;

const O_RDWR: i32 = 2;
const SHARDS: u64 = 16;

/// The manager's address; the node directories live as long as the guard.
async fn boot(base_id: u16) -> (std::net::SocketAddr, Vec<tempfile::TempDir>) {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let (n1, n2) = (pick_addr(), pick_addr());
    let mut dirs = Vec::new();
    for (addr, id) in [(n1, 1), (n2, 2)] {
        let dir = tempfile::tempdir().expect("node dir");
        start_extent_node(addr, dir.path().to_path_buf(), id);
        dirs.push(dir);
    }
    let mgr = RpcClient::connect(mgr_addr).await.unwrap();
    register_two_nodes(&mgr, n1, n2, base_id).await;
    let (log, row, meta) = create_three_streams(&mgr).await;
    upsert_partition(&mgr, base_id as u64 * 100 + 1, log, row, meta, b"", b"\xff\xff\xff\xff").await;
    let ps_addr = pick_addr();
    start_partition_server(base_id as u64, mgr_addr, ps_addr);
    compio::time::sleep(Duration::from_millis(1500)).await;
    let _ = RpcClient::connect(ps_addr).await.unwrap();
    create_namespaces(mgr_addr, &["fs"]).await;
    drop(ClusterClient::connect_raw(&mgr_addr.to_string()).await.expect("connect"));
    (mgr_addr, dirs)
}

async fn mount(mgr_addr: std::net::SocketAddr, sync_every: Duration) -> Shards {
    // Forwarding is the path of names in directories not delegated.
    autumn_fuse::params().dir_delegation.set(false);
    let mut base = FsState::new(&mgr_addr.to_string()).await.expect("FsState::new");
    dispatch::init_root(&mut base).await.expect("init_root");
    base.pipelined_writes = true;
    Shards::spawn(&base, SHARDS, None, sync_every)
}

/// The reply, if it comes within 10 s. Polls: it is sent on this thread.
async fn wait<T>(rx: std::sync::mpsc::Receiver<T>) -> Option<T> {
    let until = Instant::now() + Duration::from_secs(10);
    while Instant::now() < until {
        if let Ok(v) = rx.try_recv() {
            return Some(v);
        }
        compio::time::sleep(Duration::from_millis(5)).await;
    }
    None
}

async fn create(shards: &Shards, name: &str) -> u64 {
    let (reply, rx) = bridge::reply_channel();
    shards.send(FsRequest::Create { by: autumn_fs::meta::Creator::Process, parent: ROOT_INO, name: name.into(), mode: 0o644, flags: O_RDWR, reply });
    wait(rx).await.expect("create reply").expect("create").1
}

async fn open(shards: &Shards, ino: u64) {
    let (reply, rx) = bridge::reply_channel();
    shards.send(FsRequest::Open { ino, flags: O_RDWR, reply });
    wait(rx).await.expect("open reply").expect("open");
}

async fn release(shards: &Shards, ino: u64) {
    let (reply, rx) = bridge::reply_channel();
    shards.send(FsRequest::Release { ino, flags: O_RDWR, flush: true, reply });
    wait(rx).await.expect("release reply").expect("release");
}

async fn lookup(shards: &Shards, name: &str) -> Result<u64, String> {
    let (reply, rx) = bridge::reply_channel();
    shards.send(FsRequest::Lookup { parent: ROOT_INO, name: name.into(), reply });
    wait(rx).await.expect("lookup reply").map(|(_, ino)| ino).map_err(|e| e.to_string())
}

async fn rename(shards: &Shards, from: &str, to: &str) {
    let (reply, rx) = bridge::reply_channel();
    shards.send(FsRequest::Rename {
        old_parent: ROOT_INO,
        old_name: from.into(),
        new_parent: ROOT_INO,
        new_name: to.into(),
        reply,
    });
    wait(rx).await.expect("rename reply").expect("rename");
}

/// A name in the root whose shard is not `ino`'s owner.
fn name_off_owner(prefix: &str, ino: u64) -> String {
    (0..)
        .map(|i| format!("{prefix}{i}"))
        .find(|n| name_shard(ROOT_INO, std::ffi::OsStr::new(n), SHARDS) != ino_shard(ino, SHARDS))
        .expect("a name")
}

/// Hold `ino`'s owner on a GETATTR until `let_go`.
fn hold(shards: &Shards, ino: u64) {
    test_stall::STALL_INO.store(ino, Relaxed);
    let (reply, rx) = bridge::reply_channel::<autumn_fuse::fuser::FileAttr>();
    shards.send(FsRequest::GetAttr { ino, reply });
    // Answered once let go; nothing reads it.
    drop(rx);
}

fn let_go() {
    test_stall::STALL_INO.store(0, Relaxed);
}

/// Whether `rx` stays unanswered for 1 s.
async fn waits<T>(rx: &std::sync::mpsc::Receiver<T>) -> bool {
    compio::time::sleep(Duration::from_secs(1)).await;
    rx.try_recv().is_err()
}

/// Wait up to 10 s for `k` to be gone.
async fn gone(probe: &mut FsState, k: &[u8], what: &str) {
    let until = Instant::now() + Duration::from_secs(10);
    while exists(probe, k).await {
        assert!(Instant::now() < until, "{what}");
        compio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn exists(probe: &mut FsState, k: &[u8]) -> bool {
    probe.kv_get_opt(k).await.expect("probe read").is_some()
}

#[test]
fn an_inode_s_part_runs_on_its_owner() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        sweeps_reclaim_behind_the_owner_s_requests().await;
        names_resolved_elsewhere_finish_on_the_owner().await;
    });
}

async fn sweeps_reclaim_behind_the_owner_s_requests() {
    let (mgr_addr, _dirs) = boot(201).await;
    let shards = mount(mgr_addr, Duration::from_millis(500)).await;
    let mut probe = FsState::new(&mgr_addr.to_string()).await.expect("probe");
    // A file owned by a shard other than 0, which runs the sweeps.
    let mut i = 0;
    let x = loop {
        i += 1;
        let x = create(&shards, &format!("swept{i}")).await;
        release(&shards, x).await;
        if ino_shard(x, SHARDS) != 0 {
            break x;
        }
    };
    // Held first, so no sweep can list the tombstone before the owner is busy.
    hold(&shards, x);
    compio::time::sleep(Duration::from_millis(200)).await;
    let tomb = key::unlink_tombstone_key(x);
    probe.kv_put(&tomb, b"1").await.expect("plant tombstone");
    compio::time::sleep(Duration::from_millis(1500)).await;
    let survived = exists(&mut probe, &tomb).await;
    let_go();
    assert!(survived, "the sweep reclaimed X on shard 0 while X's owner was in the middle of a request");

    let until = Instant::now() + Duration::from_secs(10);
    while exists(&mut probe, &tomb).await {
        assert!(Instant::now() < until, "X's owner never reclaimed it");
        compio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!exists(&mut probe, &key::inode_key(x)).await, "X's inode outlived its reclaim");
    shards.send(FsRequest::Destroy);
    shards.join().await;
}

async fn names_resolved_elsewhere_finish_on_the_owner() {
    let (mgr_addr, _dirs) = boot(202).await;
    let shards = mount(mgr_addr, Duration::from_secs(30)).await;
    let mut probe = FsState::new(&mgr_addr.to_string()).await.expect("probe");

    // LOOKUP of a name another shard resolves.
    let a = create(&shards, "a").await;
    release(&shards, a).await;
    let a_name = name_off_owner("moved", a);
    rename(&shards, "a", &a_name).await;
    hold(&shards, a);
    let (reply, rx) = bridge::reply_channel();
    shards.send(FsRequest::Lookup { parent: ROOT_INO, name: a_name.as_str().into(), reply });
    let waited = waits(&rx).await;
    let_go();
    assert!(waited, "the LOOKUP finished on the shard that resolved the name");
    assert_eq!(wait(rx).await.expect("lookup reply").expect("lookup").1, a);

    // UNLINK while open: the data stays until the last close, on the owner.
    open(&shards, a).await;
    hold(&shards, a);
    let (reply, rx) = bridge::reply_channel();
    shards.send(FsRequest::Unlink { parent: ROOT_INO, name: a_name.as_str().into(), reply });
    let waited = waits(&rx).await;
    let_go();
    assert!(waited, "the UNLINK finished on the shard that resolved the name");
    wait(rx).await.expect("unlink reply").expect("unlink");
    assert!(lookup(&shards, &a_name).await.is_err(), "the name outlived its unlink");
    assert!(exists(&mut probe, &key::inode_key(a)).await, "an open file's inode went at its unlink");
    release(&shards, a).await;
    assert!(!exists(&mut probe, &key::inode_key(a)).await, "the last close did not reclaim the unlinked file");
    assert!(!exists(&mut probe, &key::unlink_tombstone_key(a)).await, "the tombstone outlived the reclaim");

    // RENAME over a file whose owner is not the target name's shard.
    let v = create(&shards, "v").await;
    release(&shards, v).await;
    let target = name_off_owner("target", v);
    rename(&shards, "v", &target).await;
    let b = create(&shards, "b").await;
    release(&shards, b).await;
    hold(&shards, v);
    let (reply, rx) = bridge::reply_channel();
    shards.send(FsRequest::Rename {
        old_parent: ROOT_INO,
        old_name: "b".into(),
        new_parent: ROOT_INO,
        new_name: target.as_str().into(),
        reply,
    });
    let waited = waits(&rx).await;
    let_go();
    assert!(waited, "the RENAME over V finished on the shard that resolved the name");
    wait(rx).await.expect("rename reply").expect("rename");
    assert_eq!(lookup(&shards, &target).await.expect("lookup target"), b);
    gone(&mut probe, &key::inode_key(v), "the replaced file was not reclaimed").await;

    // An UNLINK is answered before its data goes: the reclaim queues behind
    // the inode's next request, held here.
    let c = create(&shards, "c").await;
    release(&shards, c).await;
    let (reply, rx) = bridge::reply_channel();
    shards.send(FsRequest::Unlink { parent: ROOT_INO, name: "c".into(), reply });
    hold(&shards, c);
    wait(rx).await.expect("unlink reply").expect("unlink");
    compio::time::sleep(Duration::from_millis(300)).await;
    let kept = exists(&mut probe, &key::inode_key(c)).await;
    let_go();
    assert!(kept, "the UNLINK removed the data before answering");
    gone(&mut probe, &key::inode_key(c), "the unlinked file was not reclaimed").await;

    shards.send(FsRequest::Destroy);
    shards.join().await;
}
