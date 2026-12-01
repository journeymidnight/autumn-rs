//! A leader whose process stalls past its lease (SIGSTOP, a VM freeze) wakes
//! with its `leader` flag still set, while a standby has taken over and
//! allocated extents the stalled one has never heard of. A reconcile answered
//! from the stalled one's memory would call such an extent garbage, and the
//! node would delete its copy. The stalled leader's keepalive is held, so its
//! own step-down cannot answer first. Needs `etcd` on `PATH`.

mod support;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use autumn_rpc::client::{Keepalive, RpcClient};
use autumn_manager::KEEPALIVE_TEST_HOLD;
use autumn_rpc::manager_rpc::*;
use support::{pick_addr, start_etcd};

/// A manager whose runtime thread blocks while `frozen` is set once it has
/// seen it set: every task of it, the keepalive loop included, stops as in a
/// SIGSTOP.
fn start_freezable_manager(addr: SocketAddr, etcd: String, frozen: Arc<AtomicBool>) {
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let params = autumn_params::manager::ManagerParams::default();
            params.leader_lease_ttl_secs.set(6);
            let m = autumn_manager::AutumnManager::new_with_etcd_params(vec![etcd], support::manager_identity(), params)
                .await
                .expect("manager");
            compio::runtime::spawn(async move {
                loop {
                    compio::time::sleep(Duration::from_millis(20)).await;
                    while frozen.load(Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
            })
            .detach();
            if let Err(e) = m.serve(addr).await {
                eprintln!("manager serve: {e:#}");
            }
        });
    });
    support::wait_accepting(addr, "freezable manager");
}

async fn leads(mgr: SocketAddr) -> bool {
    match RpcClient::connect(mgr).await {
        Ok(c) => support::get_regions(&c).await.code == CODE_OK,
        Err(_) => false,
    }
}

async fn wait_leader(mgr: SocketAddr, within: Duration) {
    let t0 = std::time::Instant::now();
    while !leads(mgr).await {
        assert!(t0.elapsed() < within, "{mgr} did not lead within {within:?}");
        compio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[test]
fn a_stalled_ex_leader_does_not_condemn_an_extent_of_the_next_term() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd, endpoint) = start_etcd().await;
        let (a_addr, b_addr) = (pick_addr(), pick_addr());
        let frozen = Arc::new(AtomicBool::new(false));
        start_freezable_manager(a_addr, endpoint.clone(), frozen.clone());
        wait_leader(a_addr, Duration::from_secs(20)).await;
        start_freezable_manager(b_addr, endpoint, Arc::new(AtomicBool::new(false)));

        let (n1, n2) = (pick_addr(), pick_addr());
        let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        support::start_extent_node(n1, d1.path().to_path_buf(), 1);
        support::start_extent_node(n2, d2.path().to_path_buf(), 2);
        let a = RpcClient::connect(a_addr).await.unwrap();
        let node1 = support::register_node(&a, &n1.to_string(), "uuid-71").await.node_id;
        support::register_node(&a, &n2.to_string(), "uuid-72").await;

        // Opened before the freeze (a frozen process cannot answer the
        // handshake), and not closed by the dead-peer check while A is frozen.
        let a_peer = RpcClient::connect_with(
            a_addr,
            Keepalive { interval: Duration::from_secs(2), dead_after: Duration::from_secs(600) },
        )
        .await
        .unwrap();
        KEEPALIVE_TEST_HOLD.store(1, Ordering::Relaxed);
        let t0 = std::time::Instant::now();
        while KEEPALIVE_TEST_HOLD.load(Ordering::Relaxed) != 2 {
            assert!(t0.elapsed() < Duration::from_secs(10), "A's keepalive never took the hold");
            compio::time::sleep(Duration::from_millis(5)).await;
        }
        frozen.store(true, Ordering::Relaxed);
        wait_leader(b_addr, Duration::from_secs(30)).await;

        // B's term allocates an extent on node 1.
        let b = RpcClient::connect_as(
            b_addr,
            autumn_rpc::version_hello::Role::Admin,
            Some(autumn_rpc::version_hello::Service::Manager),
        )
        .await
        .unwrap();
        let resp = b
            .call(
                MSG_CREATE_STREAM,
                rkyv_encode(&CreateStreamReq { replicates: 2, ec_data_shard: 2, ec_parity_shard: 0 }),
            )
            .await
            .unwrap();
        let created: CreateStreamResp = rkyv_decode(&resp).unwrap();
        let extent = created.stream.expect("B created the stream").extent_ids[0];

        // Node 1's sweep, still pointed at A, waits in A's socket; then A wakes.
        let req = rkyv_encode(&ReconcileExtentsReq {
            node_id: node1,
            node_uuid: String::new(),
            shard_idx: 0,
            extent_ids: vec![extent],
        });
        let wake = async {
            compio::time::sleep(Duration::from_millis(500)).await;
            frozen.store(false, Ordering::Relaxed);
        };
        let (resp, ()) = futures::join!(a_peer.call(MSG_RECONCILE_EXTENTS, req), wake);
        KEEPALIVE_TEST_HOLD.store(0, Ordering::Relaxed);
        let resp: ReconcileExtentsResp = rkyv_decode(&resp.unwrap()).unwrap();
        assert!(
            !resp.garbage.contains(&extent),
            "the stalled ex-leader condemned extent {extent} of the next term (code {}, {})",
            resp.code,
            resp.message
        );
        assert_eq!(resp.code, CODE_NOT_LEADER, "{}", resp.message);
    });
}
