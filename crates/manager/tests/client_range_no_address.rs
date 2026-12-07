//! A range scan recovers from a routing table that names a partition server
//! with no address.
//!
//! A stop-the-world upgrade stops every partition server and the manager. The
//! manager evicts the servers (no heartbeat for 10 s) and, with none left,
//! keeps each region on its evicted server. The next leader replays that from
//! etcd with no per-partition listener addresses (those are memory only), so
//! routing names a region whose server has no address. A client that refreshes
//! in that window caches it. When the server is back a point read refreshes on
//! its own; a range scan must too, or a mount's tombstone sweep fails every
//! 30 s for good.

mod support;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_client::{ClusterClient, WriteOptions};
use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;
use autumn_rpc::version_hello::Role;

use support::*;

const PS_ID: u64 = 207;
const PART: u64 = 20701;

/// An etcd-backed manager whose runtime ends (listener and leader lease
/// renewal with it) when the returned flag is set.
fn start_etcd_manager(addr: SocketAddr, etcd: String) -> (Arc<AtomicBool>, std::thread::JoinHandle<()>) {
    let flag = Arc::new(AtomicBool::new(false));
    let flag_thread = flag.clone();
    let handle = std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let manager = autumn_manager::AutumnManager::new_with_etcd(vec![etcd], manager_identity())
                .await
                .expect("manager with etcd");
            compio::runtime::spawn(async move {
                let _ = manager.serve(addr).await;
            })
            .detach();
            while !flag_thread.load(Ordering::Acquire) {
                compio::time::sleep(Duration::from_millis(50)).await;
            }
        });
    });
    wait_accepting(addr, "etcd manager");
    (flag, handle)
}

async fn wait_leader(addr: SocketAddr) {
    for _ in 0..60 {
        if let Ok(mgr) = RpcClient::connect_as(addr, Role::Admin, None).await {
            if let Ok(resp) = mgr.call(MSG_GET_CLUSTER_OVERVIEW, bytes::Bytes::new()).await {
                let ov: GetClusterOverviewResp = rkyv_decode(&resp).expect("decode");
                if ov.code == CODE_OK {
                    return;
                }
            }
        }
        compio::time::sleep(Duration::from_secs(1)).await;
    }
    panic!("manager at {addr} never became leader");
}

#[test]
fn a_range_scan_recovers_after_routing_named_a_server_with_no_address() {
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let (n1, n2) = (pick_addr(), pick_addr());
    start_extent_node(n1, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd_guard, etcd) = start_etcd().await;
        let mgr_addr = pick_addr();
        let (mgr1_stop, mgr1) = start_etcd_manager(mgr_addr, etcd.clone());
        wait_leader(mgr_addr).await;

        let mgr = RpcClient::connect(mgr_addr).await.unwrap();
        register_two_nodes(&mgr, n1, n2, 207).await;
        let (log, row, meta) = create_three_streams(&mgr).await;
        // Starts below the scanned prefix, as an fs partition cut at `fs/` does.
        upsert_partition(&mgr, PART, log, row, meta, b"fs/", b"\xff\xff\xff\xff").await;
        drop(mgr);
        let (ps_stop, ps) = start_partition_server_stoppable(PS_ID, mgr_addr, pick_addr());
        create_namespaces(mgr_addr, &["fs"]).await;

        let client = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("connect");
        client.wait_for_cluster_ready(Duration::from_secs(30), Duration::from_millis(250)).await.expect("ready");
        client.put(b"tomb/1", b"x", WriteOptions::default()).await.expect("put");
        assert_eq!(client.range(b"tomb/", b"", 10).await.expect("range before").entries.len(), 1);

        // The partition server stops and is evicted; then the manager is
        // replaced by one that replays etcd.
        ps_stop.shutdown();
        ps.join().expect("ps thread");
        compio::time::sleep(Duration::from_secs(14)).await;
        mgr1_stop.store(true, Ordering::Release);
        mgr1.join().expect("mgr1 thread");
        let (_mgr2_stop, _mgr2) = start_etcd_manager(mgr_addr, etcd.clone());
        wait_leader(mgr_addr).await;

        // A read in that window fails and refreshes routing on its way.
        let g = client.get(b"tomb/1").await;
        assert!(g.is_err(), "the read succeeded with no server up");
        let r = client.range(b"tomb/", b"", 10).await;
        let msg = format!("{:?}", r.as_ref().map(|r| r.entries.len()));
        eprintln!("range during the outage: {msg}");

        // The same server comes back, at a new address.
        let (_ps2_stop, _ps2) = start_partition_server_stoppable(PS_ID, mgr_addr, pick_addr());
        let probe = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("probe connect");
        probe.wait_for_cluster_ready(Duration::from_secs(30), Duration::from_millis(250)).await.expect("ready again");

        // Only range scans from here on, as a tombstone sweep makes.
        let until = Instant::now() + Duration::from_secs(20);
        let last = loop {
            match client.range(b"tomb/", b"", 10).await {
                Ok(r) => break Ok(r.entries.len()),
                Err(e) if Instant::now() >= until => break Err(e.to_string()),
                Err(e) => {
                    eprintln!("range after the restart: {e}");
                    compio::time::sleep(Duration::from_millis(500)).await
                }
            }
        };
        assert_eq!(last, Ok(1), "the range scan never recovered after the server came back");
    });
}
