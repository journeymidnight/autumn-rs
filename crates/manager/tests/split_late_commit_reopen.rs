//! A split whose commit lands while its partition reopens.
//!
//! The manager's split commit is held in flight (`FENCED_TXN_TEST_HOLD_*`) past
//! the PS's freeze budget, so the PS gives the split up, poisons the partition
//! and reopens it from the pre-split region table. The commit is released while
//! that open is parked before it takes the owner epoch (`set_open_pause`), or
//! while it is acquiring the epoch (the manager holds that acquire until the
//! commit has an outcome). In the third case the commit lands in etcd at once but its reply
//! is lost (`FENCED_TXN_TEST_LOSE_*`), and the manager's settlement of the
//! outcome is held (`DIAGNOSE_FENCE_TEST_HOLD`): etcd holds the split while the
//! manager's memory still holds the table before it. Every write the reopened
//! partition acknowledges must be readable from the partition that owns its key
//! once the layout settles.
//!
//! Spawns `etcd` from `$PATH`.

mod support;

use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_manager::{
    AutumnManager, ACQUIRE_LAYER_WAITS, DIAGNOSE_FENCE_TEST_HOLD as DIAGNOSE_HOLD, FENCED_TXN_TEST_HOLD_ARMED as ARMED,
    FENCED_TXN_TEST_HOLD_PREFIX as PREFIX, FENCED_TXN_TEST_LOSE_N as LOSE_N,
    FENCED_TXN_TEST_LOSE_PREFIX as LOSE_PREFIX, FENCED_TXN_TEST_PARKED as PARKED,
};
use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;
use autumn_rpc::partition_rpc;
use autumn_rpc::version_hello::Role;

use support::*;

const PART: u64 = 28001;
const PS_ID: u64 = 281;

/// The txn hold and the open pause are process-wide.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn start_etcd_manager(addr: SocketAddr, etcd: String) -> Arc<AtomicBool> {
    let stop = Arc::new(AtomicBool::new(false));
    let stop_t = stop.clone();
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let m = AutumnManager::new_with_etcd(vec![etcd], manager_identity()).await.expect("manager");
            compio::runtime::spawn(async move {
                if let Err(e) = m.serve(addr).await {
                    eprintln!("manager serve: {e:#}");
                }
            })
            .detach();
            while !stop_t.load(Ordering::Acquire) {
                compio::time::sleep(Duration::from_millis(50)).await;
            }
        });
    });
    wait_accepting(addr, "manager");
    stop
}

async fn leader(addr: SocketAddr) -> Rc<RpcClient> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Ok(mgr) = RpcClient::connect_as(addr, Role::Admin, None).await {
            if let Ok(resp) = mgr.call(MSG_GET_CLUSTER_OVERVIEW, bytes::Bytes::new()).await {
                if rkyv_decode::<GetClusterOverviewResp>(&resp).is_ok_and(|o| o.code == CODE_OK) {
                    return mgr;
                }
            }
        }
        assert!(Instant::now() < deadline, "manager at {addr} never led");
        compio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn put_at(c: &RpcClient, key: &[u8], region_epoch: u64) -> bool {
    let req = partition_rpc::PutReq {
        part_id: PART,
        key: key.to_vec(),
        expires_at: 0,
        region_epoch,
        lease_name: Vec::new(),
        lease_epoch: 0,
        evict_rank: 0,
    };
    match c.call_put(req, b"stale-layout".to_vec()).await {
        Ok(resp) => partition_rpc::rkyv_decode::<partition_rpc::PutResp>(&resp).is_ok_and(|r| r.code == partition_rpc::CODE_OK),
        Err(_) => false,
    }
}

fn owner(regions: &GetRegionsResp, key: &[u8]) -> u64 {
    regions
        .regions
        .iter()
        .find(|(_, r)| {
            let rg = r.rg.as_ref().expect("range");
            key >= rg.start_key.as_slice() && (rg.end_key.is_empty() || key < rg.end_key.as_slice())
        })
        .map(|(id, _)| *id)
        .expect("a region holds the key")
}

/// Splits `PART` at `m` with the commit held until the PS reopens the
/// partition and parks before its acquire (stage 1) or is acquiring (stage 2);
/// releases the commit, then the open (parked after its region check); writes
/// right-half keys at the pre-split epoch for a few seconds and checks that
/// every acknowledged one is read back from its owner.
fn late_commit_during_reopen(stage: u8) {
    late_commit(stage, false)
}

/// `settle`: the commit lands in etcd, its reply is lost, and the manager's
/// settlement (memory still pre-split) is held until the reopen is acquiring
/// its epoch; the open parks after its region check.
fn late_commit(stage: u8, settle: bool) {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    autumn_partition_server::set_open_pause(0, 0);
    ARMED.store(false, Ordering::Relaxed);
    LOSE_N.store(0, Ordering::Relaxed);
    DIAGNOSE_HOLD.store(0, Ordering::Relaxed);
    let rt = compio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let (_etcd_guard, etcd) = start_etcd().await;
        let mgr_addr = pick_addr();
        let _stop = start_etcd_manager(mgr_addr, etcd);
        let mgr = leader(mgr_addr).await;
        let mut dirs = Vec::new();
        for i in 0..3 {
            let addr = pick_addr();
            let dir = tempfile::tempdir().unwrap();
            let disk = format_node(mgr_addr, addr, &format!("late-split-{i}"));
            start_extent_node_with_manager(addr, dir.path().to_path_buf(), disk, mgr_addr);
            register_node(&mgr, &addr.to_string(), &format!("late-split-{i}")).await;
            dirs.push(dir);
        }
        let (log, row, meta) = (create_stream(&mgr, 3).await, create_stream(&mgr, 3).await, create_stream(&mgr, 3).await);
        upsert_partition(&mgr, PART, log, row, meta, b"a", b"z").await;
        let ps_addr = pick_addr();
        start_partition_server(PS_ID, mgr_addr, ps_addr);
        let router = PsRouter::new(mgr_addr, ps_addr);
        for i in 0..10u32 {
            psr_put(&router, PART, format!("b{i:03}").as_bytes(), b"before").await;
            psr_put(&router, PART, format!("w{i:03}").as_bytes(), b"before").await;
        }
        psr_flush(&router, PART).await;
        let epoch = get_regions(&mgr).await.regions.iter().find(|(id, _)| *id == PART).map(|(_, r)| r.region_epoch).unwrap();

        // The split's commit parks before it is sent, or is sent and its
        // reply lost with the settlement held.
        let before = PARKED.load(Ordering::Relaxed);
        if settle {
            *LOSE_PREFIX.lock().unwrap() = format!("partitions/{PART}");
            LOSE_N.store(1, Ordering::Relaxed);
            DIAGNOSE_HOLD.store(1, Ordering::Relaxed);
        } else {
            *PREFIX.lock().unwrap() = format!("partitions/{PART}");
            ARMED.store(true, Ordering::Relaxed);
        }
        autumn_partition_server::set_open_pause(PART, stage);
        let open_before = autumn_partition_server::open_parked_count();
        let admin = RpcClient::connect_as(mgr_addr, Role::Admin, None).await.unwrap();
        let resp = admin
            .call(
                MSG_OP_SUBMIT,
                rkyv_encode(&OpSubmitReq {
                    kind: OP_KIND_SPLIT,
                    part_id: PART,
                    at_key: Some(b"m".to_vec()),
                    requested_by: "test".to_string(),
                    ..Default::default()
                }),
            )
            .await
            .expect("submit split");
        let r: OpSubmitResp = rkyv_decode(&resp).unwrap();
        assert_eq!(r.code, CODE_OK, "split refused: {}", r.message);
        let deadline = Instant::now() + Duration::from_secs(20);
        if settle {
            while DIAGNOSE_HOLD.load(Ordering::Relaxed) != 2 {
                assert!(Instant::now() < deadline, "the split's settlement never reached the hold");
                compio::time::sleep(Duration::from_millis(20)).await;
            }
        } else {
            while PARKED.load(Ordering::Relaxed) == before {
                assert!(Instant::now() < deadline, "the split's commit never reached the hold");
                compio::time::sleep(Duration::from_millis(20)).await;
            }
        }

        // The PS gives the split up and reopens from the pre-split table. With
        // the commit still in flight the manager holds the open's acquire
        // behind it, so the open parks only at stage 1 (before the acquire);
        // for stage 2 the commit is let go once the acquire waits there.
        let waits_before = ACQUIRE_LAYER_WAITS.load(Ordering::Relaxed);
        let deadline = Instant::now() + Duration::from_secs(60);
        while autumn_partition_server::open_parked_count() == open_before
            && ACQUIRE_LAYER_WAITS.load(Ordering::Relaxed) == waits_before
        {
            assert!(Instant::now() < deadline, "the partition never reopened");
            compio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(get_regions(&mgr).await.regions.len(), 1, "non-vacuity: memory still holds the pre-split table");

        // The commit lands (or settles); the open that then gets through parks.
        ARMED.store(false, Ordering::Relaxed);
        DIAGNOSE_HOLD.store(0, Ordering::Relaxed);
        let deadline = Instant::now() + Duration::from_secs(60);
        while autumn_partition_server::open_parked_count() == open_before {
            assert!(Instant::now() < deadline, "the partition never reopened after the commit");
            compio::time::sleep(Duration::from_millis(20)).await;
        }
        let committed = poll_until_async(Duration::from_secs(15), Duration::from_millis(50), || {
            let mgr = mgr.clone();
            async move { get_regions(&mgr).await.regions.len() == 2 }
        })
        .await;
        autumn_partition_server::set_open_pause(0, 0);

        // A client still on the pre-split layout writes the right half.
        let mut acked = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(8);
        let mut i = 0u32;
        while Instant::now() < deadline {
            let key = format!("x{i:04}");
            i += 1;
            if let Ok(c) = router.try_client_for(PART).await {
                if put_at(&c, key.as_bytes(), epoch).await {
                    acked.push(key);
                }
            }
            compio::time::sleep(Duration::from_millis(20)).await;
        }
        eprintln!("stage {stage}: split committed: {committed}; acked at the pre-split epoch: {}", acked.len());
        // Every case commits: the open's acquire waits for the commit's
        // outcome, and no partition then serves the pre-split epoch.
        assert!(committed, "the split did not commit");
        assert!(acked.is_empty(), "{} writes acked at the pre-split epoch after the split committed", acked.len());

        let regions = get_regions(&mgr).await;
        let read = |key: String| {
            let router = &router;
            let pid = owner(&regions, key.as_bytes());
            async move {
                let deadline = Instant::now() + Duration::from_secs(30);
                loop {
                    if let Ok(c) = router.try_client_for(pid).await {
                        if let Ok(r) = try_ps_get(&c, pid, key.as_bytes()).await {
                            if r.code == partition_rpc::CODE_OK || r.code == partition_rpc::CODE_NOT_FOUND {
                                return r.code == partition_rpc::CODE_OK;
                            }
                        }
                    }
                    if Instant::now() > deadline {
                        return false;
                    }
                    compio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        };
        for i in 0..10u32 {
            assert!(read(format!("w{i:03}")).await, "a key written before the split is gone");
        }
        let mut lost = Vec::new();
        for key in &acked {
            if !read(key.clone()).await {
                lost.push(key.clone());
            }
        }
        assert!(lost.is_empty(), "{} of {} writes acked by the reopened partition are gone: {lost:?}", lost.len(), acked.len());
    });
}

/// The commit lands after the reopen read the region table, before it took the
/// owner epoch.
#[test]
fn a_split_committed_before_the_reopen_takes_its_epoch_loses_nothing() {
    late_commit_during_reopen(1);
}

/// The commit is still in flight when the reopen asks for its epoch.
#[test]
fn a_split_committed_while_the_reopen_acquires_loses_nothing() {
    late_commit_during_reopen(2);
}

/// The commit lands in etcd but its reply is lost; the manager's memory stays
/// pre-split while it settles the outcome, and the reopen asks for its epoch
/// meanwhile.
#[test]
fn a_split_settled_while_the_reopen_acquires_loses_nothing() {
    late_commit(2, true);
}
