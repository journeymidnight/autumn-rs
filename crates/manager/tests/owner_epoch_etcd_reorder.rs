//! Two acquires of one owner key whose etcd replies arrive out of commit
//! order: the manager's in-memory epoch must still end at the newest one.
//!
//! After a timeout the etcd client moves to a fresh connection, and the old
//! connection's pending replies are still delivered. So acquire Y (commits,
//! reply held on the old connection) can be answered after acquire X, which
//! found Y's commit by its compare and committed after it on the new one. Spawns `etcd` and
//! `toxiproxy-server` from `$PATH`.

mod support;

use std::net::SocketAddr;
use std::time::Duration;

use autumn_manager::AutumnManager;
use autumn_params::manager::ManagerParams;
use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;

use support::{pick_addr, start_etcd, start_toxiproxy, ToxiproxyCli};

const OWNER_KEY: &str = "partition/777";

fn start_manager(mgr_addr: SocketAddr, endpoints: Vec<String>) {
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let params = ManagerParams::default();
            // The smallest allowed; the held reply must outlive it.
            params.etcd_request_timeout_ms.set(1000);
            let manager = AutumnManager::new_with_etcd_params(endpoints, support::manager_identity(), params)
                .await
                .expect("new manager with etcd");
            let _ = manager.serve(mgr_addr).await;
        });
    });
}

/// Retries until the manager thread is listening.
async fn admin(mgr_addr: SocketAddr) -> std::rc::Rc<RpcClient> {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None).await {
            Ok(c) => return c,
            Err(_) if std::time::Instant::now() < deadline => {
                compio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("connect mgr: {e}"),
        }
    }
}

async fn acquire(mgr: &RpcClient, owner_key: &str) -> AcquireOwnerLockResp {
    let resp = mgr
        .call(
            MSG_ACQUIRE_OWNER_LOCK,
            rkyv_encode(&AcquireOwnerLockReq { owner_key: owner_key.to_string() }),
        )
        .await
        .expect("acquire owner lock");
    rkyv_decode(&resp).expect("decode")
}

/// The manager's in-memory epoch for `partition/777`, read off the fence
/// message of a corrupt-replica report with an epoch that cannot match.
async fn memory_epoch(mgr: &RpcClient) -> i64 {
    let resp = mgr
        .call(
            MSG_REPORT_CORRUPT_REPLICA,
            rkyv_encode(&ReportCorruptReplicaReq {
                partition_id: 777,
                owner_epoch: -1,
                stream_id: 0,
                extent_id: 0,
                eversion: 0,
                corrupt_node_ids: vec![],
            }),
        )
        .await
        .expect("report corrupt replica");
    let resp: ReportCorruptReplicaResp = rkyv_decode(&resp).expect("decode");
    assert_eq!(resp.code, CODE_PRECONDITION, "{}", resp.message);
    let (_, tail) = resp.message.split_once("current Some(").expect(&resp.message);
    tail.split(')').next().unwrap().parse().expect(&resp.message)
}

#[test]
fn a_late_reply_from_the_old_etcd_connection_does_not_lower_the_owner_epoch() {
    let _ = tracing_subscriber::fmt().with_env_filter("autumn_etcd=warn,autumn_manager=warn").try_init();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd_guard, etcd_url) = start_etcd().await;
        let etcd_addr = etcd_url.trim_start_matches("http://").to_string();
        let (_toxi_guard, toxi_admin) = start_toxiproxy().await;
        let toxi = ToxiproxyCli::new(toxi_admin);
        let proxy_addr = pick_addr().to_string();
        toxi.create("etcd", &proxy_addr, &etcd_addr).expect("create proxy");

        // The manager connects to the first endpoint (the proxy); a timeout
        // reconnects it to the next one (etcd directly).
        let mgr_addr = pick_addr();
        start_manager(mgr_addr, vec![format!("http://{proxy_addr}"), etcd_url.clone()]);
        let mgr = admin(mgr_addr).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            if acquire(&mgr, "partition/warmup").await.code == CODE_OK {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "manager never led");
            compio::time::sleep(Duration::from_millis(100)).await;
        }
        let first = acquire(&mgr, OWNER_KEY).await;
        assert_eq!(first.code, CODE_OK, "{}", first.message);

        // Hold every etcd reply (a latency longer than the test; removing the
        // toxic releases what it holds — toxiproxy's `timeout` toxic would
        // discard the bytes instead). Requests still reach etcd and commit.
        toxi.add_toxic("etcd", "latency", "hold", false, &[("latency", "5000"), ("jitter", "0")])
            .expect("toxic add");

        let mgr_c = admin(mgr_addr).await;
        let mgr_y = admin(mgr_addr).await;
        let t0 = std::time::Instant::now();
        // C (another key) times out first and moves the client onto etcd
        // directly; it is only there for that.
        let c_answered = std::rc::Rc::new(std::cell::Cell::new(false));
        let c_flag = c_answered.clone();
        let c = compio::runtime::spawn(async move {
            let r = acquire(&mgr_c, "partition/778").await;
            c_flag.set(true);
            r
        });
        compio::time::sleep(Duration::from_millis(500)).await;
        // Y commits at once; its reply is held until the toxic goes.
        let y = compio::runtime::spawn(async move {
            let r = acquire(&mgr_y, OWNER_KEY).await;
            eprintln!("Y answered at {:?}: epoch {}", t0.elapsed(), r.owner_epoch);
            r
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !c_answered.get() {
            assert!(std::time::Instant::now() < deadline, "C never answered");
            compio::time::sleep(Duration::from_millis(10)).await;
        }
        // X goes to etcd directly: its compare finds Y's commit, it reads the
        // key and commits after it — and is answered first.
        let x = acquire(&mgr, OWNER_KEY).await;
        eprintln!("X answered at {:?}: epoch {}; removing the hold", t0.elapsed(), x.owner_epoch);
        assert_eq!(x.code, CODE_OK, "{}", x.message);
        toxi.remove_toxic("etcd", "hold").expect("toxic remove");
        // Y's held reply arrives now, carrying the older revision.
        let y = y.await.expect("y");
        c.await.expect("c");
        assert_eq!(y.code, CODE_OK, "{}", y.message);
        assert!(
            x.owner_epoch > y.owner_epoch,
            "the reorder did not happen (x={} y={}); the timing assumptions are off",
            x.owner_epoch,
            y.owner_epoch
        );
        // etcd holds X's commit as the key's latest...
        let etcd = autumn_etcd::EtcdClient::connect(&etcd_url).await.expect("etcd");
        let kv = etcd.get(format!("ownerLocks/{OWNER_KEY}")).await.expect("get");
        assert_eq!(kv.kvs[0].mod_revision, x.owner_epoch);
        // ...and the manager must agree, or it fences the real owner.
        assert_eq!(memory_epoch(&mgr).await, x.owner_epoch);
    });
}
