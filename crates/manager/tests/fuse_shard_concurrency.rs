//! A request of one inode does not wait behind another inode's request on a
//! different shard (`autumn_fuse::shard`).
//!
//! The mount used to run every request to completion before taking the next,
//! so one slow request held up the whole mount. Here a shard holds inode A's
//! GETATTR (the `test_stall` failpoint, standing in for a request waiting on
//! the cluster) while inode B's GETATTR goes in; it must be answered. The
//! same run with one shard is the control: there B waits for A.

mod support;

use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use autumn_client::ClusterClient;
use autumn_fs::schema::ROOT_INO;
use autumn_fs::state::{ino_shard, FsState};
use autumn_fuse::bridge::{self, FsRequest};
use autumn_fuse::dispatch;
use autumn_fuse::shard::{test_stall, Shards};
use autumn_rpc::client::RpcClient;

use support::*;

const O_RDWR: i32 = 2;

async fn boot_cluster(mgr_addr: std::net::SocketAddr, n1: std::net::SocketAddr, n2: std::net::SocketAddr) {
    let mgr = RpcClient::connect(mgr_addr).await.unwrap();
    register_two_nodes(&mgr, n1, n2, 198).await;
    let (log, row, meta) = create_three_streams(&mgr).await;
    upsert_partition(&mgr, 19801, log, row, meta, b"", b"\xff\xff\xff\xff").await;
    let ps_addr = pick_addr();
    start_partition_server(198, mgr_addr, ps_addr);
    compio::time::sleep(Duration::from_millis(1500)).await;
    let _ = RpcClient::connect(ps_addr).await.unwrap();
    create_namespaces(mgr_addr, &["fs"]).await;
    drop(ClusterClient::connect_raw(&mgr_addr.to_string()).await.expect("connect"));
}

/// Create `name` in the root through the shards; its inode.
async fn create(shards: &Shards, name: &str) -> u64 {
    let (reply, rx) = bridge::reply_channel();
    shards.send(FsRequest::Create { by: autumn_fs::meta::Creator::Process, parent: ROOT_INO, name: name.into(), mode: 0o644, flags: O_RDWR, reply });
    let (_, ino) = wait(rx, Duration::from_secs(10)).await.expect("create reply").expect("create");
    ino
}

/// The reply, if it comes within `limit`. Polls: the reply is sent on this
/// same runtime thread, so a blocking wait would never see it.
async fn wait<T>(rx: std::sync::mpsc::Receiver<T>, limit: Duration) -> Option<T> {
    let until = std::time::Instant::now() + limit;
    while std::time::Instant::now() < until {
        if let Ok(v) = rx.try_recv() {
            return Some(v);
        }
        compio::time::sleep(Duration::from_millis(5)).await;
    }
    None
}

/// With A's GETATTR held, whether B's is answered within 2 s; then A's once
/// let go.
async fn b_answered_while_a_held(mgr_addr: std::net::SocketAddr, shards_n: u64, tag: &str) -> bool {
    // Files of a delegated directory are served on its shard, not their owner's.
    autumn_fuse::params().dir_delegation.set(false);
    let mut base = FsState::new(&mgr_addr.to_string()).await.expect("FsState::new");
    dispatch::init_root(&mut base).await.expect("init_root");
    base.pipelined_writes = true;
    let shards = Shards::spawn(&base, shards_n, None, Duration::from_secs(30));
    let a = create(&shards, &format!("{tag}-a")).await;
    let mut i = 0;
    let b = loop {
        let b = create(&shards, &format!("{tag}-b{i}")).await;
        if shards_n == 1 || ino_shard(b, shards_n) != ino_shard(a, shards_n) {
            break b;
        }
        i += 1;
    };

    test_stall::STALL_INO.store(a, Relaxed);
    let (ra, rx_a) = bridge::reply_channel();
    shards.send(FsRequest::GetAttr { ino: a, reply: ra });
    let (rb, rx_b) = bridge::reply_channel();
    shards.send(FsRequest::GetAttr { ino: b, reply: rb });
    let b_answered = wait(rx_b, Duration::from_secs(2)).await.is_some();
    test_stall::STALL_INO.store(0, Relaxed);
    let attr = wait(rx_a, Duration::from_secs(10)).await.expect("A's reply once let go").expect("getattr A");
    assert_eq!(attr.ino, a);

    shards.send(FsRequest::Destroy);
    shards.join().await;
    b_answered
}

#[test]
fn a_held_request_holds_up_only_its_own_shard() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        boot_cluster(mgr_addr, n1_addr, n2_addr).await;
        assert!(
            b_answered_while_a_held(mgr_addr, 16, "sharded").await,
            "B's GETATTR waited behind A's on another shard"
        );
        // Control: the mechanism under test is the only way B gets through.
        assert!(
            !b_answered_while_a_held(mgr_addr, 1, "one").await,
            "with one shard B was answered while A was held: the failpoint does not hold A"
        );
    });
}
