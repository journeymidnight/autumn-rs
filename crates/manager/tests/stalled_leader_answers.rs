//! A leader whose process stalls past its lease (SIGSTOP, a VM freeze) wakes
//! with its `leader` flag still set, while a standby has taken over and
//! changed what the stalled one remembers. An answer read from that memory,
//! which its receiver acts on irreversibly, must not be given. The stalled
//! leader's keepalive is held, so its own step-down cannot answer first. The
//! hold is process-global and earlier tests' managers keep running, so each
//! test needs a process of its own (nextest) to discriminate. Needs `etcd`
//! on `PATH`.

mod support;

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use autumn_manager::{AutumnManager, KEEPALIVE_TEST_HOLD};
use autumn_rpc::client::{Keepalive, RpcClient};
use autumn_rpc::extent_rpc::RecoveryTask;
use autumn_rpc::manager_rpc::*;
use autumn_rpc::version_hello::{Role, Service};
use bytes::Bytes;
use support::{pick_addr, start_etcd};

/// `KEEPALIVE_TEST_HOLD` is process-global.
static SERIAL: Mutex<()> = Mutex::new(());

type Setup = Box<dyn FnOnce(AutumnManager) -> Pin<Box<dyn Future<Output = ()>>> + Send>;

/// A manager whose runtime thread blocks while `frozen` is set once it has
/// seen it set: every task of it, the keepalive loop included, stops as in a
/// SIGSTOP. `setup` runs on its thread before it serves.
fn start_freezable_manager(addr: SocketAddr, etcd: String, frozen: Arc<AtomicBool>, setup: Option<Setup>) {
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let params = autumn_params::manager::ManagerParams::default();
            params.leader_lease_ttl_secs.set(6);
            params.node_suspected_timeout_secs.set(600);
            let m = AutumnManager::new_with_etcd_params(vec![etcd], support::manager_identity(), params)
                .await
                .expect("manager");
            if let Some(setup) = setup {
                setup(m.clone()).await;
            }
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
    let t0 = Instant::now();
    while !leads(mgr).await {
        assert!(t0.elapsed() < within, "{mgr} did not lead within {within:?}");
        compio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn admin(mgr: SocketAddr) -> std::rc::Rc<RpcClient> {
    RpcClient::connect_as(mgr, Role::Admin, Some(Service::Manager)).await.unwrap()
}

/// A peer connection that a frozen manager does not lose: opened before the
/// freeze (a frozen process cannot answer the handshake), and not closed by
/// the dead-peer check while it lasts.
async fn survives_a_freeze(mgr: SocketAddr) -> std::rc::Rc<RpcClient> {
    RpcClient::connect_with(mgr, Keepalive { interval: Duration::from_secs(2), dead_after: Duration::from_secs(600) })
        .await
        .unwrap()
}

/// A stops renewing (keepalive held) and freezes; returns once B leads.
async fn stall_until_taken_over(frozen: &AtomicBool, b: SocketAddr) {
    KEEPALIVE_TEST_HOLD.store(1, Ordering::Relaxed);
    let t0 = Instant::now();
    while KEEPALIVE_TEST_HOLD.load(Ordering::Relaxed) != 2 {
        assert!(t0.elapsed() < Duration::from_secs(10), "A's keepalive never took the hold");
        compio::time::sleep(Duration::from_millis(5)).await;
    }
    frozen.store(true, Ordering::Relaxed);
    wait_leader(b, Duration::from_secs(30)).await;
}

/// Sends `req` to the frozen A, wakes it, and returns its answer.
async fn answer_on_wake(a: &RpcClient, frozen: &AtomicBool, msg: u8, req: Bytes) -> Bytes {
    let wake = async {
        compio::time::sleep(Duration::from_millis(500)).await;
        frozen.store(false, Ordering::Relaxed);
    };
    let (resp, ()) = futures::join!(a.call(msg, req), wake);
    KEEPALIVE_TEST_HOLD.store(0, Ordering::Relaxed);
    resp.unwrap()
}

/// B's term allocates an extent A never heard of; A's reconcile would call it
/// garbage and the node would delete its copy.
#[test]
fn a_stalled_ex_leader_does_not_condemn_an_extent_of_the_next_term() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd, endpoint) = start_etcd().await;
        let (a_addr, b_addr) = (pick_addr(), pick_addr());
        let frozen = Arc::new(AtomicBool::new(false));
        start_freezable_manager(a_addr, endpoint.clone(), frozen.clone(), None);
        wait_leader(a_addr, Duration::from_secs(20)).await;
        start_freezable_manager(b_addr, endpoint, Arc::new(AtomicBool::new(false)), None);

        let (n1, n2) = (pick_addr(), pick_addr());
        let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        support::start_extent_node(n1, d1.path().to_path_buf(), 1);
        support::start_extent_node(n2, d2.path().to_path_buf(), 2);
        let a = RpcClient::connect(a_addr).await.unwrap();
        let node1 = support::register_node(&a, &n1.to_string(), "uuid-71").await.node_id;
        support::register_node(&a, &n2.to_string(), "uuid-72").await;

        let a_peer = survives_a_freeze(a_addr).await;
        stall_until_taken_over(&frozen, b_addr).await;

        let resp = admin(b_addr)
            .await
            .call(
                MSG_CREATE_STREAM,
                rkyv_encode(&CreateStreamReq { replicates: 2, ec_data_shard: 2, ec_parity_shard: 0 }),
            )
            .await
            .unwrap();
        let created: CreateStreamResp = rkyv_decode(&resp).unwrap();
        let extent = created.stream.expect("B created the stream").extent_ids[0];

        // Node 1's sweep, still pointed at A.
        let req = rkyv_encode(&ReconcileExtentsReq {
            node_id: node1,
            node_uuid: String::new(),
            shard_idx: 0,
            extent_ids: vec![extent],
        });
        let resp = answer_on_wake(&a_peer, &frozen, MSG_RECONCILE_EXTENTS, req).await;
        let resp: ReconcileExtentsResp = rkyv_decode(&resp).unwrap();
        assert!(
            !resp.garbage.contains(&extent),
            "the stalled ex-leader condemned extent {extent} of the next term (code {}, {})",
            resp.code,
            resp.message
        );
        assert_eq!(resp.code, CODE_NOT_LEADER, "{}", resp.message);
    });
}

/// An operator withdraws a drop under B; A would still hand it to the
/// partition, which would skip that log record.
#[test]
fn a_stalled_ex_leader_does_not_hand_out_a_withdrawn_drop() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd, endpoint) = start_etcd().await;
        let (a_addr, b_addr) = (pick_addr(), pick_addr());
        let frozen = Arc::new(AtomicBool::new(false));
        start_freezable_manager(a_addr, endpoint.clone(), frozen.clone(), None);
        wait_leader(a_addr, Duration::from_secs(20)).await;
        start_freezable_manager(b_addr, endpoint, Arc::new(AtomicBool::new(false)), None);

        let n1 = pick_addr();
        let d1 = tempfile::tempdir().unwrap();
        support::start_extent_node(n1, d1.path().to_path_buf(), 1);
        let a_admin = admin(a_addr).await;
        support::register_node(&a_admin, &n1.to_string(), "uuid-81").await;
        let (log, row, meta) = (
            support::create_stream(&a_admin, 1).await,
            support::create_stream(&a_admin, 1).await,
            support::create_stream(&a_admin, 1).await,
        );
        const PART: u64 = 81;
        support::upsert_partition(&a_admin, PART, log, row, meta, b"", b"\xff").await;
        let resp = a_admin.call(MSG_STREAM_INFO, rkyv_encode(&StreamInfoReq { stream_ids: vec![log] })).await.unwrap();
        let info: StreamInfoResp = rkyv_decode(&resp).unwrap();
        let extent = info.streams[0].1.extent_ids[0];

        let damage = WalDamage {
            part_id: PART,
            extent_id: extent,
            offset: 4096,
            len: 41,
            records_after: 3,
            detail: "no copy decodes it".into(),
            reported_at: 0,
        };
        let report = rkyv_encode(&ReportWalDamageReq { damage });
        let a_peer = survives_a_freeze(a_addr).await;
        let r: ReportWalDamageResp = rkyv_decode(&a_peer.call(MSG_REPORT_WAL_DAMAGE, report.clone()).await.unwrap()).unwrap();
        assert_eq!(r.code, CODE_OK, "{}", r.message);
        let drop_req = |op: u8| WalDropRecordReq { part_id: PART, extent_id: extent, offset: 4096, len: 41, by: "op".into(), op };
        let r: WalDropRecordResp =
            rkyv_decode(&a_admin.call(MSG_WAL_DROP_RECORD, rkyv_encode(&drop_req(WAL_DROP_CONFIRM))).await.unwrap()).unwrap();
        assert_eq!(r.code, CODE_OK, "confirm: {}", r.message);
        let r: ReportWalDamageResp = rkyv_decode(&a_peer.call(MSG_REPORT_WAL_DAMAGE, report.clone()).await.unwrap()).unwrap();
        assert_eq!(r.drops.len(), 1, "A hands out the confirmed drop");

        stall_until_taken_over(&frozen, b_addr).await;
        let r: WalDropRecordResp =
            rkyv_decode(&admin(b_addr).await.call(MSG_WAL_DROP_RECORD, rkyv_encode(&drop_req(WAL_DROP_CANCEL))).await.unwrap())
                .unwrap();
        assert_eq!(r.code, CODE_OK, "cancel on B: {}", r.message);

        let resp = answer_on_wake(&a_peer, &frozen, MSG_REPORT_WAL_DAMAGE, report).await;
        let resp: ReportWalDamageResp = rkyv_decode(&resp).unwrap();
        assert!(resp.drops.is_empty(), "the stalled ex-leader handed out a drop B withdrew (code {})", resp.code);
        assert_eq!(resp.code, CODE_NOT_LEADER, "{}", resp.message);
    });
}

/// B cancels a recovery attempt (its target fenced); A would still tell the
/// target node the attempt stands.
#[test]
fn a_stalled_ex_leader_does_not_vouch_for_a_cancelled_recovery() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd, endpoint) = start_etcd().await;
        let (a_addr, b_addr) = (pick_addr(), pick_addr());
        let frozen = Arc::new(AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel();
        let target_addr = pick_addr().to_string();
        let setup: Setup = Box::new(move |m: AutumnManager| {
            Box::pin(async move {
                let r = m
                    .handle_register_node(rkyv_encode(&RegisterNodeReq {
                        addr: target_addr,
                        disk_uuids: vec!["disk-target".into()],
                        node_uuid: "target".into(),
                        shard_ports: vec![],
                        control_address: String::new(),
                    }))
                    .await
                    .unwrap();
                let target: RegisterNodeResp = rkyv_decode(&r).unwrap();
                assert_eq!(target.code, CODE_OK, "{}", target.message);
                m._test_seed_persisted_extent(
                    1000,
                    MgrExtentInfo {
                        extent_id: 1000,
                        replicates: vec![100, 200],
                        replicate_disks: vec![101, 201],
                        sealed: true,
                        eversion: 3,
                        refs: 1,
                        avali: 3,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
                let task = RecoveryTask { extent_id: 1000, replace_id: 100, node_id: target.node_id, start_time: 1 };
                let req = m._test_recovery_instruction(task).await.unwrap();
                tx.send((target.node_id, req)).unwrap();
            })
        });
        start_freezable_manager(a_addr, endpoint.clone(), frozen.clone(), Some(setup));
        let (target, instruction) = rx.recv_timeout(Duration::from_secs(30)).unwrap();
        wait_leader(a_addr, Duration::from_secs(20)).await;
        start_freezable_manager(b_addr, endpoint, Arc::new(AtomicBool::new(false)), None);

        let validate = rkyv_encode(&instruction);
        let a_peer = survives_a_freeze(a_addr).await;
        let r: CodeResp = rkyv_decode(&a_peer.call(MSG_VALIDATE_RECOVERY, validate.clone()).await.unwrap()).unwrap();
        assert_eq!(r.code, CODE_OK, "A vouches for its attempt: {}", r.message);

        stall_until_taken_over(&frozen, b_addr).await;
        let b_peer = RpcClient::connect(b_addr).await.unwrap();
        let r: CodeResp = rkyv_decode(&b_peer.call(MSG_VALIDATE_RECOVERY, validate.clone()).await.unwrap()).unwrap();
        assert_eq!(r.code, CODE_OK, "B replayed the attempt: {}", r.message);
        let fence = FenceNodeReq { node_id: target, reason: "test".into(), set_by: "op".into(), force: true };
        let r: CodeResp = rkyv_decode(&admin(b_addr).await.call(MSG_FENCE_NODE, rkyv_encode(&fence)).await.unwrap()).unwrap();
        assert_eq!(r.code, CODE_OK, "fence on B: {}", r.message);
        let r: CodeResp = rkyv_decode(&b_peer.call(MSG_VALIDATE_RECOVERY, validate.clone()).await.unwrap()).unwrap();
        assert_ne!(r.code, CODE_OK, "B cancelled the attempt");

        let resp = answer_on_wake(&a_peer, &frozen, MSG_VALIDATE_RECOVERY, validate).await;
        let resp: CodeResp = rkyv_decode(&resp).unwrap();
        assert_ne!(resp.code, CODE_OK, "the stalled ex-leader vouched for an attempt B cancelled");
        assert_eq!(resp.code, CODE_NOT_LEADER, "{}", resp.message);
    });
}
