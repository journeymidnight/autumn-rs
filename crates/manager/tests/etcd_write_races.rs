//! Every manager etcd write compares the key it writes with the value it was
//! decided on. One writer's etcd write is held in flight
//! (`FENCED_TXN_TEST_HOLD_*`) while another writer of that key commits;
//! released, it must not undo that writer.
//!
//! - Isolating a corrupt replica while a split adds a reference to the extent.
//!   Overwritten with the isolation's older copy, etcd says one reference
//!   while two streams hold the extent; the next leader replays that, and the
//!   first partition to drop its reference deletes the extent under the other.
//! - Isolating a corrupt replica while a punch drops the last reference and
//!   deletes the record. Written back, the extent exists again with no stream
//!   holding it.
//! - An allocation sealing the stream's open tail while a split seals it and
//!   adds a reference: the same lost reference, from the allocation.
//! - A partition upsert, which wrote every partition and region record from
//!   memory, cloned before a split and written after it: the split's narrowed
//!   range was replaced by the range before it, so after the next leader's
//!   replay two partitions covered the same keys. Writers of these records now
//!   take one lock, so the split waits for the held write instead.
//! - A rebalance moving the partition's region to another PS, decided before
//!   a split and written after it: the same, from the region record.
//! - A split whose etcd write takes more than a second: the next split of the
//!   same partition compares against what the first one wrote.
//! - Two presplit recordings on one namespace: the second's points were
//!   overwritten by the first's union.
//! - A maintenance override expiring while the node is fenced: the expiry's
//!   delete removed the fence.
//!
//! Spawns `etcd` from `$PATH`.

mod support;

use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_manager::{
    AutumnManager, FENCED_TXN_TEST_HOLD_ARMED as ARMED, FENCED_TXN_TEST_HOLD_PREFIX as PREFIX,
    FENCED_TXN_TEST_LOSE_N as LOSE_N, FENCED_TXN_TEST_LOSE_PREFIX as LOSE_PREFIX,
    FENCED_TXN_TEST_PARKED as PARKED,
};
use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;
use autumn_rpc::version_hello::Role;

use support::*;

const PART: u64 = 27001;

/// The txn failpoint is process-wide.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    let g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    ARMED.store(false, Ordering::Relaxed);
    PREFIX.lock().unwrap_or_else(|e| e.into_inner()).clear();
    LOSE_N.store(0, Ordering::Relaxed);
    g
}

/// An etcd-backed manager on its own thread; it stops (its leader lease
/// with it) when the flag is set.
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

/// An admin connection to `addr` once it answers as the leader.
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

async fn acquire(mgr: &RpcClient, key: &str) -> i64 {
    let resp = mgr
        .call(MSG_ACQUIRE_OWNER_LOCK, rkyv_encode(&AcquireOwnerLockReq { owner_key: key.to_string() }))
        .await
        .expect("acquire owner lock");
    let r: AcquireOwnerLockResp = rkyv_decode(&resp).expect("decode");
    assert_eq!(r.code, CODE_OK, "acquire {key}: {}", r.message);
    r.owner_epoch
}

async fn extent(mgr: &RpcClient, extent_id: u64) -> Option<MgrExtentInfo> {
    let resp = mgr.call(MSG_EXTENT_INFO, rkyv_encode(&ExtentInfoReq { extent_id })).await.expect("extent_info");
    rkyv_decode::<ExtentInfoResp>(&resp).expect("decode").extent
}

async fn streams_holding(mgr: &RpcClient, extent_id: u64) -> usize {
    let resp = mgr.call(MSG_STREAM_INFO, rkyv_encode(&StreamInfoReq { stream_ids: vec![] })).await.expect("stream_info");
    let r: StreamInfoResp = rkyv_decode(&resp).expect("decode");
    r.streams.iter().filter(|(_, s)| s.extent_ids.contains(&extent_id)).count()
}

/// Two managers on one etcd (the first leads), three extent nodes, and a
/// partition whose log stream's first extent `E` is sealed with every replica
/// lit. Returns the leader's address and stop flag, the standby's address, the
/// log stream, `E`, the owner key and its epoch.
struct Cluster {
    _etcd: EtcdGuard,
    mgr1: SocketAddr,
    stop1: Arc<AtomicBool>,
    mgr2: SocketAddr,
    log: u64,
    extent: u64,
    key: String,
    epoch: i64,
    _dirs: Vec<tempfile::TempDir>,
}

async fn cluster() -> Cluster {
    cluster_with(true).await
}

/// `cluster`; with `seal` false the log stream's extent stays its open tail.
async fn cluster_with(seal: bool) -> Cluster {
    let (etcd_guard, etcd) = start_etcd().await;
    let mgr1 = pick_addr();
    let stop1 = start_etcd_manager(mgr1, etcd.clone());
    let mgr = leader(mgr1).await;
    let mgr2 = pick_addr();
    let _stop2 = start_etcd_manager(mgr2, etcd.clone());

    let mut dirs = Vec::new();
    for i in 0..3 {
        let addr = pick_addr();
        let dir = tempfile::tempdir().unwrap();
        let disk = format_node(mgr1, addr, &format!("isolation-race-{i}"));
        start_extent_node_with_manager(addr, dir.path().to_path_buf(), disk, mgr1);
        register_node(&mgr, &addr.to_string(), &format!("isolation-race-{i}")).await;
        dirs.push(dir);
    }
    let (log, row, meta) = (create_stream(&mgr, 3).await, create_stream(&mgr, 3).await, create_stream(&mgr, 3).await);
    upsert_partition(&mgr, PART, log, row, meta, b"a", b"z").await;
    let key = format!("partition/{PART}");
    let epoch = acquire(&mgr, &key).await;

    let resp = mgr.call(MSG_STREAM_INFO, rkyv_encode(&StreamInfoReq { stream_ids: vec![log] })).await.expect("stream_info");
    let info: StreamInfoResp = rkyv_decode(&resp).expect("decode");
    let extent_id = info.streams[0].1.extent_ids[0];
    if seal {
        let req = CheckCommitLengthReq { stream_id: log, owner_key: key.clone(), owner_epoch: epoch };
        let resp = mgr.call(MSG_SEAL_TAIL, rkyv_encode(&req)).await.expect("seal tail");
        let sealed: CheckCommitLengthResp = rkyv_decode(&resp).expect("decode");
        assert_eq!(sealed.code, CODE_OK, "seal tail: {}", sealed.message);
        let ex = extent(&mgr, extent_id).await.expect("extent");
        assert!(ex.sealed && ex.avali == 0b111 && ex.refs == 1, "non-vacuity: sealed, every replica lit, one reference: {ex:?}");
    }

    Cluster { _etcd: etcd_guard, mgr1, stop1, mgr2, log, extent: extent_id, key, epoch, _dirs: dirs }
}

/// Arms the hold for the next etcd write of `extent`'s record.
fn hold_next_write_of(extent: u64) -> u64 {
    *PREFIX.lock().unwrap() = format!("extents/{extent}");
    let before = PARKED.load(Ordering::Relaxed);
    ARMED.store(true, Ordering::Relaxed);
    before
}

/// Arms the hold for the next etcd write of `key` (by prefix).
fn hold_next_write_of_key(key: &str) -> u64 {
    *PREFIX.lock().unwrap() = key.to_string();
    let before = PARKED.load(Ordering::Relaxed);
    ARMED.store(true, Ordering::Relaxed);
    before
}

async fn wait_parked(before: u64, what: &str) {
    wait_parked_for(before, what, Duration::from_secs(10)).await
}

async fn wait_parked_for(before: u64, what: &str, within: Duration) {
    let deadline = Instant::now() + within;
    while PARKED.load(Ordering::Relaxed) == before {
        assert!(Instant::now() < deadline, "{what}: the write never reached the hold");
        compio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A split sent on its own task.
fn spawn_split(mgr: &Rc<RpcClient>, req: MultiModifySplitReq) -> compio::runtime::JoinHandle<CodeResp> {
    let m = mgr.clone();
    compio::runtime::spawn(async move {
        let resp = m.call(MSG_MULTI_MODIFY_SPLIT, rkyv_encode(&req)).await.expect("split");
        rkyv_decode::<CodeResp>(&resp).expect("decode")
    })
}

fn split_req(c: &Cluster) -> MultiModifySplitReq {
    MultiModifySplitReq {
        part_id: PART,
        owner_key: c.key.clone(),
        owner_epoch: c.epoch,
        mid_key: b"m".to_vec(),
        log_stream_sealed_length: 0,
        row_stream_sealed_length: 0,
        meta_stream_sealed_length: 0,
        log_tail_extent_id: 0,
        row_tail_extent_id: 0,
        meta_tail_extent_id: 0,
        op_id: 0,
    }
}

/// Sends the corrupt-replica report for one replica of the extent and returns
/// once its etcd write is parked, before it is sent.
async fn park_isolation(c: &Cluster) -> compio::runtime::JoinHandle<ReportCorruptReplicaResp> {
    let mgr = leader(c.mgr1).await;
    let ex = extent(&mgr, c.extent).await.expect("extent");
    let req = ReportCorruptReplicaReq {
        partition_id: PART,
        owner_epoch: c.epoch,
        stream_id: c.log,
        extent_id: c.extent,
        eversion: ex.eversion,
        corrupt_node_ids: vec![ex.replicates[0]],
    };
    let before = hold_next_write_of(c.extent);
    let peer = RpcClient::connect_as(c.mgr1, Role::Peer, None).await.expect("peer connection");
    let report = compio::runtime::spawn(async move {
        let resp = peer.call(MSG_REPORT_CORRUPT_REPLICA, rkyv_encode(&req)).await.expect("report");
        rkyv_decode::<ReportCorruptReplicaResp>(&resp).expect("decode")
    });
    wait_parked(before, "the isolation").await;
    report
}

/// The first manager stops; what the second one replays from etcd.
async fn after_failover(c: &Cluster) -> Rc<RpcClient> {
    c.stop1.store(true, Ordering::Release);
    leader(c.mgr2).await
}

#[test]
fn a_late_isolation_does_not_undo_a_splits_reference() {
    let _serial = serial();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = cluster().await;
        let mgr = leader(c.mgr1).await;
        let report = park_isolation(&c).await;

        let r: CodeResp = rkyv_decode(&mgr.call(MSG_MULTI_MODIFY_SPLIT, rkyv_encode(&split_req(&c))).await.unwrap()).unwrap();
        assert_eq!(r.code, CODE_OK, "split: {}", r.message);
        let live = extent(&mgr, c.extent).await.expect("extent");
        assert_eq!((live.refs, streams_holding(&mgr, c.extent).await), (2, 2), "non-vacuity: the split shares the extent");

        ARMED.store(false, Ordering::Relaxed);
        let answered = report.await.expect("report task");
        assert_eq!(answered.code, CODE_PRECONDITION, "the held isolation is refused: {}", answered.message);
        let live = extent(&mgr, c.extent).await.expect("extent");
        assert_eq!(live.refs, 2, "the leader's own view");

        let mgr2 = after_failover(&c).await;
        let replayed = extent(&mgr2, c.extent).await.expect("extent after failover");
        assert_eq!(
            (replayed.refs, streams_holding(&mgr2, c.extent).await),
            (2, 2),
            "etcd lost the split's reference: {replayed:?}"
        );
    });
}

#[test]
fn a_late_isolation_does_not_bring_back_a_deleted_extent() {
    let _serial = serial();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = cluster().await;
        let mgr = leader(c.mgr1).await;
        // A new tail, so the sealed extent can be punched out of the stream.
        let alloc = StreamAllocExtentReq {
            stream_id: c.log,
            owner_key: c.key.clone(),
            owner_epoch: c.epoch,
            seal_commit: None,
            exclude_node_ids: vec![],
            seal_extent_id: 0,
        };
        let r: StreamAllocExtentResp = rkyv_decode(&mgr.call(MSG_STREAM_ALLOC_EXTENT, rkyv_encode(&alloc)).await.unwrap()).unwrap();
        assert_eq!(r.code, CODE_OK, "alloc: {}", r.message);

        let report = park_isolation(&c).await;
        let punch = PunchHolesReq { stream_id: c.log, owner_key: c.key.clone(), owner_epoch: c.epoch, extent_ids: vec![c.extent] };
        let r: PunchHolesResp = rkyv_decode(&mgr.call(MSG_STREAM_PUNCH_HOLES, rkyv_encode(&punch)).await.unwrap()).unwrap();
        assert_eq!(r.code, CODE_OK, "punch: {}", r.message);
        assert!(extent(&mgr, c.extent).await.is_none(), "non-vacuity: the last reference is gone and the extent with it");

        ARMED.store(false, Ordering::Relaxed);
        let answered = report.await.expect("report task");
        assert_eq!(answered.code, CODE_PRECONDITION, "the held isolation is refused: {}", answered.message);
        assert!(extent(&mgr, c.extent).await.is_none(), "the leader has the deleted extent again");

        let mgr2 = after_failover(&c).await;
        assert!(extent(&mgr2, c.extent).await.is_none(), "etcd has the deleted extent again");
        assert_eq!(streams_holding(&mgr2, c.extent).await, 0);
    });
}

#[test]
fn a_late_tail_seal_does_not_undo_a_splits_reference() {
    let _serial = serial();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = cluster_with(false).await;
        let mgr = leader(c.mgr1).await;
        let ex = extent(&mgr, c.extent).await.expect("extent");
        assert!(!ex.sealed && ex.refs == 1, "non-vacuity: the stream's open tail, one reference: {ex:?}");

        // The writer rolls its tail at its commit (0): the allocation seals
        // the tail and writes it back, held before it is sent.
        let before = hold_next_write_of(c.extent);
        let alloc = StreamAllocExtentReq {
            stream_id: c.log,
            owner_key: c.key.clone(),
            owner_epoch: c.epoch,
            seal_commit: Some(0),
            exclude_node_ids: vec![],
            seal_extent_id: c.extent,
        };
        let a = mgr.clone();
        let alloc = compio::runtime::spawn(async move {
            let resp = a.call(MSG_STREAM_ALLOC_EXTENT, rkyv_encode(&alloc)).await.expect("alloc");
            rkyv_decode::<StreamAllocExtentResp>(&resp).expect("decode")
        });
        wait_parked(before, "the allocation").await;

        let r: CodeResp = rkyv_decode(&mgr.call(MSG_MULTI_MODIFY_SPLIT, rkyv_encode(&split_req(&c))).await.unwrap()).unwrap();
        assert_eq!(r.code, CODE_OK, "split: {}", r.message);
        assert_eq!(extent(&mgr, c.extent).await.expect("extent").refs, 2, "non-vacuity: the split shares the tail");

        ARMED.store(false, Ordering::Relaxed);
        let answered = alloc.await.expect("alloc task");
        assert_eq!(answered.code, CODE_PRECONDITION, "the held allocation is refused: {}", answered.message);
        let live = extent(&mgr, c.extent).await.expect("extent");
        assert_eq!((live.refs, streams_holding(&mgr, c.extent).await), (2, 2), "the leader's own view");

        let mgr2 = after_failover(&c).await;
        let replayed = extent(&mgr2, c.extent).await.expect("extent after failover");
        assert_eq!(
            (replayed.refs, streams_holding(&mgr2, c.extent).await),
            (2, 2),
            "etcd lost the split's reference: {replayed:?}"
        );
    });
}

async fn regions(mgr: &RpcClient) -> Vec<(u64, MgrRegionInfo)> {
    let resp = mgr.call(MSG_GET_REGIONS, bytes::Bytes::new()).await.expect("get regions");
    let r: GetRegionsResp = rkyv_decode(&resp).expect("decode");
    assert_eq!(r.code, CODE_OK, "get regions: {}", r.message);
    r.regions
}

fn range_of(regions: &[(u64, MgrRegionInfo)], part: u64) -> (Vec<u8>, Vec<u8>) {
    let (_, r) = regions.iter().find(|(id, _)| *id == part).unwrap_or_else(|| panic!("region of {part}: {regions:?}"));
    let rg = r.rg.as_ref().expect("range");
    (rg.start_key.clone(), rg.end_key.clone())
}

#[test]
fn a_late_partition_upsert_does_not_undo_a_split() {
    let _serial = serial();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = cluster().await;
        let mgr = leader(c.mgr1).await;
        // A PS, so the partitions have regions.
        let req = RegisterPsReq { ps_id: 41, address: "127.0.0.1:1".into(), slot_cap: 0 };
        let r: CodeResp = rkyv_decode(&mgr.call(MSG_REGISTER_PS, rkyv_encode(&req)).await.unwrap()).unwrap();
        assert_eq!(r.code, CODE_OK, "register ps: {}", r.message);
        assert_eq!(range_of(&regions(&mgr).await, PART), (b"a".to_vec(), b"z".to_vec()));

        // Another partition's upsert, its etcd write held before it is sent.
        const OTHER: u64 = 27002;
        let (log, row, meta) = (create_stream(&mgr, 3).await, create_stream(&mgr, 3).await, create_stream(&mgr, 3).await);
        *PREFIX.lock().unwrap() = format!("partitions/{OTHER}");
        let before = PARKED.load(Ordering::Relaxed);
        ARMED.store(true, Ordering::Relaxed);
        let m = mgr.clone();
        let upsert = compio::runtime::spawn(async move {
            let req = UpsertPartitionReq {
                meta: MgrPartitionMeta {
                    part_id: OTHER,
                    log_stream: log,
                    row_stream: row,
                    meta_stream: meta,
                    rg: Some(MgrRange { start_key: b"z".to_vec(), end_key: b"zz".to_vec() }),
                },
            };
            let resp = m.call(MSG_UPSERT_PARTITION, rkyv_encode(&req)).await.expect("upsert");
            rkyv_decode::<UpsertPartitionResp>(&resp).expect("decode")
        });
        wait_parked(before, "the upsert").await;

        let split = spawn_split(&mgr, split_req(&c));
        compio::time::sleep(Duration::from_millis(300)).await;
        ARMED.store(false, Ordering::Relaxed);
        let answered = upsert.await.expect("upsert task");
        assert_eq!(answered.code, CODE_OK, "upsert: {}", answered.message);
        let r = split.await.expect("split task");
        assert_eq!(r.code, CODE_OK, "split: {}", r.message);
        assert_eq!(range_of(&regions(&mgr).await, PART), (b"a".to_vec(), b"m".to_vec()), "the leader's own view");

        let mgr2 = after_failover(&c).await;
        assert_eq!(range_of(&regions(&mgr2).await, PART), (b"a".to_vec(), b"m".to_vec()), "etcd lost the split");
    });
}

#[test]
fn a_late_rebalance_does_not_undo_a_split() {
    let _serial = serial();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = cluster().await;
        let mgr = leader(c.mgr1).await;
        // Two partitions on one PS, then a second PS: a rebalance moves the
        // one with the largest id, PART.
        let register = |ps_id: u64| {
            let mgr = mgr.clone();
            async move {
                let req = RegisterPsReq { ps_id, address: format!("127.0.0.1:{ps_id}"), slot_cap: 0 };
                let r: CodeResp = rkyv_decode(&mgr.call(MSG_REGISTER_PS, rkyv_encode(&req)).await.unwrap()).unwrap();
                assert_eq!(r.code, CODE_OK, "register ps {ps_id}: {}", r.message);
            }
        };
        register(41).await;
        const OTHER: u64 = 27000;
        let (log, row, meta) = (create_stream(&mgr, 3).await, create_stream(&mgr, 3).await, create_stream(&mgr, 3).await);
        upsert_partition(&mgr, OTHER, log, row, meta, b"z", b"zz").await;
        register(42).await;
        let on = |regions: &[(u64, MgrRegionInfo)], part: u64| regions.iter().find(|(id, _)| *id == part).map(|(_, r)| r.ps_id);
        let before = regions(&mgr).await;
        assert_eq!((on(&before, PART), on(&before, OTHER)), (Some(41), Some(41)), "non-vacuity: both on PS 41");

        let held = PARKED.load(Ordering::Relaxed);
        *PREFIX.lock().unwrap() = format!("regions/{PART}");
        ARMED.store(true, Ordering::Relaxed);
        let m = mgr.clone();
        let rebalance = compio::runtime::spawn(async move {
            let resp = m.call(MSG_REBALANCE_REGIONS, rkyv_encode(&RebalanceRegionsReq { max_moves: 0 })).await.expect("rebalance");
            rkyv_decode::<RebalanceRegionsResp>(&resp).expect("decode")
        });
        wait_parked(held, "the rebalance").await;

        // The split waits for the rebalance, then splits the moved partition.
        let split = spawn_split(&mgr, split_req(&c));
        compio::time::sleep(Duration::from_millis(300)).await;
        ARMED.store(false, Ordering::Relaxed);
        let answered = rebalance.await.expect("rebalance task");
        assert_eq!((answered.code, answered.moved), (CODE_OK, 1), "rebalance: {}", answered.message);
        let r = split.await.expect("split task");
        assert_eq!(r.code, CODE_OK, "split: {}", r.message);
        let after = regions(&mgr).await;
        assert_eq!(range_of(&after, PART), (b"a".to_vec(), b"m".to_vec()), "the leader's own view");
        assert_eq!(on(&after, PART), Some(42), "the split kept the move");

        let mgr2 = after_failover(&c).await;
        let replayed = regions(&mgr2).await;
        assert_eq!(range_of(&replayed, PART), (b"a".to_vec(), b"m".to_vec()), "etcd lost the split");
        assert_eq!(on(&replayed, PART), Some(42), "etcd lost the move");
    });
}

#[test]
fn a_split_slower_than_a_second_does_not_block_the_next() {
    let _serial = serial();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = cluster().await;
        let mgr = leader(c.mgr1).await;
        let before = PARKED.load(Ordering::Relaxed);
        *PREFIX.lock().unwrap() = format!("partitions/{PART}");
        ARMED.store(true, Ordering::Relaxed);
        let (m, req) = (mgr.clone(), split_req(&c));
        let split = compio::runtime::spawn(async move {
            let resp = m.call(MSG_MULTI_MODIFY_SPLIT, rkyv_encode(&req)).await.expect("split");
            rkyv_decode::<CodeResp>(&resp).expect("decode")
        });
        wait_parked(before, "the split").await;
        compio::time::sleep(Duration::from_millis(1200)).await;
        ARMED.store(false, Ordering::Relaxed);
        let r = split.await.expect("split task");
        assert_eq!(r.code, CODE_OK, "split: {}", r.message);

        // The left child keeps the partition id: split it again.
        let again = MultiModifySplitReq { mid_key: b"f".to_vec(), ..split_req(&c) };
        let r: CodeResp = rkyv_decode(&mgr.call(MSG_MULTI_MODIFY_SPLIT, rkyv_encode(&again)).await.unwrap()).unwrap();
        assert_eq!(r.code, CODE_OK, "the next split: {}", r.message);
    });
}

#[test]
fn concurrent_presplit_recordings_keep_both_points() {
    let _serial = serial();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = cluster().await;
        let mgr = leader(c.mgr1).await;
        let r: NamespaceCreateResp = rkyv_decode(
            &mgr.call(MSG_NAMESPACE_CREATE, rkyv_encode(&NamespaceCreateReq { name: "ns".into(), presplit: vec![] }))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(r.code, CODE_OK, "namespace create: {}", r.message);
        let record = |points: &[&[u8]]| {
            let (m, req) = (mgr.clone(), NamespaceSetPresplitReq { name: "ns".into(), points: points.iter().map(|p| p.to_vec()).collect() });
            compio::runtime::spawn(async move {
                let resp = m.call(MSG_NAMESPACE_SET_PRESPLIT, rkyv_encode(&req)).await.expect("set presplit");
                rkyv_decode::<CodeResp>(&resp).expect("decode")
            })
        };
        let before = PARKED.load(Ordering::Relaxed);
        *PREFIX.lock().unwrap() = "namespace/ns".into();
        ARMED.store(true, Ordering::Relaxed);
        let first = record(&[b"ns/a"]);
        wait_parked(before, "the first recording").await;
        let second = record(&[b"ns/b"]);
        compio::time::sleep(Duration::from_millis(300)).await;
        ARMED.store(false, Ordering::Relaxed);
        let (first, second) = (first.await.expect("first"), second.await.expect("second"));
        assert_eq!((first.code, second.code), (CODE_OK, CODE_OK), "{} / {}", first.message, second.message);

        let points = |mgr: Rc<RpcClient>| async move {
            let resp = mgr.call(MSG_NAMESPACE_LIST, bytes::Bytes::new()).await.expect("list");
            let r: NamespaceListResp = rkyv_decode(&resp).expect("decode");
            r.namespaces.into_iter().find(|n| n.name == "ns").expect("ns").presplit
        };
        let both = vec![b"ns/a".to_vec(), b"ns/b".to_vec()];
        assert_eq!(points(mgr.clone()).await, both, "the leader's own view");
        let mgr2 = after_failover(&c).await;
        assert_eq!(points(mgr2).await, both, "etcd lost a recording");
    });
}

#[test]
fn an_expiring_maintenance_does_not_remove_a_fence() {
    let _serial = serial();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = cluster().await;
        let mgr = leader(c.mgr1).await;
        let node = extent(&mgr, c.extent).await.expect("extent").replicates[0];
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
        let req = SetNodeMaintenanceReq { node_id: node, reason: "test".into(), set_by: "test".into(), expire_at: now + 2 };
        let r: CodeResp = rkyv_decode(&mgr.call(MSG_SET_NODE_MAINTENANCE, rkyv_encode(&req)).await.unwrap()).unwrap();
        assert_eq!(r.code, CODE_OK, "maintenance: {}", r.message);

        // The expiry (the recovery tick, every 2 s) is held before its delete.
        let before = hold_next_write_of_key(&format!("node_override/{node}"));
        wait_parked_for(before, "the expiry", Duration::from_secs(20)).await;
        let req = FenceNodeReq { node_id: node, reason: "test".into(), set_by: "test".into(), force: true };
        let m = mgr.clone();
        let fence = compio::runtime::spawn(async move {
            let resp = m.call(MSG_FENCE_NODE, rkyv_encode(&req)).await.expect("fence");
            rkyv_decode::<CodeResp>(&resp).expect("decode")
        });
        compio::time::sleep(Duration::from_millis(300)).await;
        ARMED.store(false, Ordering::Relaxed);
        let r = fence.await.expect("fence task");
        assert_eq!(r.code, CODE_OK, "fence: {}", r.message);
        // Give a refused expiry its next tick: the fence has no expiry.
        compio::time::sleep(Duration::from_secs(3)).await;

        let kind = |mgr: Rc<RpcClient>| async move {
            let resp = mgr.call(MSG_LIST_NODE_STATES, bytes::Bytes::new()).await.expect("node states");
            let r: ListNodeStatesResp = rkyv_decode(&resp).expect("decode");
            r.nodes.into_iter().find(|n| n.node_id == node).expect("node").operator_override.map(|o| o.kind)
        };
        assert_eq!(kind(mgr.clone()).await, Some(NODE_OVERRIDE_FENCED), "the leader's own view");
        let mgr2 = after_failover(&c).await;
        assert_eq!(kind(mgr2).await, Some(NODE_OVERRIDE_FENCED), "etcd lost the fence");
    });
}

/// The third attempt of a write whose first two outcomes were lost commits,
/// and its reply is lost too: the manager must find that out and answer OK,
/// or memory stays behind etcd and every later compare on the key fails.
#[test]
fn a_third_lost_reply_is_settled_like_the_first_two() {
    let _serial = serial();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd, endpoint) = start_etcd().await;
        let addr = pick_addr();
        let _stop = start_etcd_manager(addr, endpoint.clone());
        let mgr = leader(addr).await;
        *LOSE_PREFIX.lock().unwrap() = "namespace/lost".into();
        LOSE_N.store(3, Ordering::Relaxed);
        let create = |name: &str| {
            let req = rkyv_encode(&NamespaceCreateReq { name: name.into(), presplit: vec![] });
            let mgr = mgr.clone();
            async move { rkyv_decode::<NamespaceCreateResp>(&mgr.call(MSG_NAMESPACE_CREATE, req).await.unwrap()).unwrap() }
        };
        let r = create("lost").await;
        assert_eq!(LOSE_N.load(Ordering::Relaxed), 0, "the failpoint was not reached three times");
        let etcd = autumn_etcd::EtcdClient::connect(&endpoint).await.unwrap();
        assert!(!etcd.get(b"namespace/lost").await.unwrap().kvs.is_empty(), "the third attempt did not commit");
        assert_eq!(r.code, CODE_OK, "a committed create answered: {}", r.message);
        let resp = mgr
            .call(MSG_NAMESPACE_DELETE, rkyv_encode(&NamespaceDeleteReq { name: "lost".into() }))
            .await
            .unwrap();
        let d: CodeResp = rkyv_decode(&resp).unwrap();
        assert_eq!(d.code, CODE_OK, "memory agrees with etcd: {}", d.message);
    });
}
