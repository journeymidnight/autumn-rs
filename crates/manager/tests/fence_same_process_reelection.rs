//! A fenced txn sent in one leader term of a manager must not commit in a
//! later term of the same process. The leader key then holds this process's id
//! again at a newer revision; reading that as "the fence moved within the
//! term" re-sent the old txn under the new fence, after the new term's replay
//! had already rebuilt memory from etcd: a decision of the old term landed in
//! the new one, behind the memory that term had built.
//!
//! A namespace create's txn is held after it took its fence revision (a
//! request still in flight, `FENCED_TXN_TEST_HOLD_*`); the test revokes the
//! leader's etcd lease, the manager steps down and is elected again, then the
//! txn is released. It is sent once (`mgr_call`, no retry), so a namespace in
//! etcd afterwards can only be the old term's. Needs `etcd` on `PATH`.

mod support;

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use autumn_client::ClusterClient;
use autumn_manager::{FENCED_TXN_TEST_HOLD_ARMED, FENCED_TXN_TEST_HOLD_PREFIX, FENCED_TXN_TEST_PARKED};
use autumn_rpc::manager_rpc::{rkyv_decode, rkyv_encode, NamespaceCreateReq, NamespaceCreateResp, CODE_OK, MSG_NAMESPACE_CREATE};
use support::{pick_addr, start_etcd};

const LEADER_KEY: &[u8] = b"autumn-rs/stream-manager/leader";

fn start_manager(addr: SocketAddr, etcd: String) {
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let m = autumn_manager::AutumnManager::new_with_etcd(vec![etcd], support::manager_identity())
                .await
                .expect("manager");
            if let Err(e) = m.serve(addr).await {
                eprintln!("manager serve: {e:#}");
            }
        });
    });
}

async fn leader_lease(aux: &autumn_etcd::EtcdClient) -> Option<i64> {
    aux.get(LEADER_KEY).await.expect("get leader key").kvs.first().map(|kv| kv.lease)
}

/// One namespace create, sent once.
async fn create_once(admin: &ClusterClient, name: &str) -> anyhow::Result<NamespaceCreateResp> {
    let req = rkyv_encode(&NamespaceCreateReq { name: name.to_string(), presplit: Vec::new() });
    let resp = admin.mgr_call(MSG_NAMESPACE_CREATE, req).await?;
    rkyv_decode::<NamespaceCreateResp>(&resp).map_err(|e| anyhow::anyhow!("decode: {e}"))
}

#[test]
fn a_txn_from_an_earlier_term_does_not_land_in_the_next() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd_guard, etcd) = start_etcd().await;
        let mgr = pick_addr();
        start_manager(mgr, etcd.clone());
        let aux = autumn_etcd::EtcdClient::connect(&etcd).await.expect("aux etcd");
        let start = Instant::now();
        let admin = loop {
            if let Ok(c) = ClusterClient::connect_admin(&mgr.to_string()).await {
                if c.namespace_create("probe", Vec::new()).await.is_ok() {
                    // W's call outlasts the park and the re-election (60 s
                    // each below): answered, its txn has gone one way or the
                    // other.
                    c.set_rpc_timeout(Duration::from_secs(150));
                    break std::rc::Rc::new(c);
                }
            }
            assert!(start.elapsed() < Duration::from_secs(30), "manager never led");
            compio::time::sleep(Duration::from_millis(200)).await;
        };

        // W's create parks after taking its fence revision.
        *FENCED_TXN_TEST_HOLD_PREFIX.lock().unwrap() = "namespace/w".to_string();
        let parked = FENCED_TXN_TEST_PARKED.load(Ordering::Relaxed);
        FENCED_TXN_TEST_HOLD_ARMED.store(true, Ordering::Relaxed);
        let w_task = {
            let admin = admin.clone();
            compio::runtime::spawn(async move { create_once(&admin, "w").await })
        };
        while FENCED_TXN_TEST_PARKED.load(Ordering::Relaxed) == parked {
            assert!(start.elapsed() < Duration::from_secs(60), "W's txn never reached etcd");
            compio::time::sleep(Duration::from_millis(10)).await;
        }

        // The leader's lease goes; the same process is elected again.
        let old = leader_lease(&aux).await.expect("leader key");
        aux.lease_revoke(old).await.expect("revoke leader lease");
        let t = Instant::now();
        loop {
            if let Some(new) = leader_lease(&aux).await {
                if new != old {
                    break;
                }
            }
            assert!(t.elapsed() < Duration::from_secs(60), "the manager was not elected again");
            compio::time::sleep(Duration::from_millis(100)).await;
        }

        // W's old-term txn is released.
        FENCED_TXN_TEST_HOLD_ARMED.store(false, Ordering::Relaxed);
        let w_result = w_task.await;
        eprintln!("W: {w_result:?}");
        assert!(matches!(&w_result, Ok(Ok(r)) if r.code != CODE_OK), "W's create: {w_result:?}");
        let stored = aux.get(b"namespace/w").await.expect("get").kvs;
        assert!(stored.is_empty(), "the old term's create landed in the new term");
    });
}
