//! A log record that no copy decodes is never dropped by the reader. The
//! partition reports it; an operator's confirmation (`autumn-op
//! wal-drop-record`) is the only thing that gives it up, and only that one
//! record, and only while no copy decodes it.

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use autumn_partition_server::PartitionServer;
use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;
use autumn_rpc::partition_rpc;
use autumn_rpc::version_hello::Role;

use support::*;

const PART: u64 = 2001;
const PS_ID: u64 = 201;
const KEYS: u32 = 40;
/// The record every test damages: the sixth put, `k005`.
const DAMAGED: usize = 5;

#[test]
fn child_ps() {
    child_ps_main();
}

async fn extent_info(mgr: &RpcClient, extent_id: u64) -> MgrExtentInfo {
    let resp = mgr.call(MSG_EXTENT_INFO, rkyv_encode(&ExtentInfoReq { extent_id })).await.expect("extent_info");
    let r: ExtentInfoResp = rkyv_decode(&resp).expect("decode extent_info");
    r.extent.expect("extent present")
}

async fn stream_extents(mgr: &RpcClient, stream_id: u64) -> Vec<u64> {
    let resp = mgr.call(MSG_STREAM_INFO, rkyv_encode(&StreamInfoReq { stream_ids: vec![stream_id] })).await.expect("stream_info");
    let resp: StreamInfoResp = rkyv_decode(&resp).expect("decode StreamInfoResp");
    resp.streams.into_iter().find(|(id, _)| *id == stream_id).expect("stream").1.extent_ids
}

fn find_file(dir: &Path, name: &str) -> Option<PathBuf> {
    std::fs::read_dir(dir).expect("read_dir").map(|sub| sub.expect("dir entry").path().join(name)).find(|p| p.is_file())
}

/// Start and whole length of the record `skip` records into `dat`.
fn record_at(dat: &[u8], skip: usize) -> (usize, usize) {
    let mut at = 0usize;
    for _ in 0..skip {
        assert_eq!(dat[at], 0xff, "a record starts at {at}");
        at += 9 + u32::from_le_bytes(dat[at + 1..at + 5].try_into().unwrap()) as usize;
    }
    assert_eq!(dat[at], 0xff, "a record starts at {at}");
    (at, 9 + u32::from_le_bytes(dat[at + 1..at + 5].try_into().unwrap()) as usize)
}

/// Flip one content bit of record `DAMAGED` in every replica of `extent`;
/// returns the record's (offset, length) and each replica's bytes before.
fn rot_every_replica(dirs: &[tempfile::TempDir], extent: u64) -> ((u64, u64), Vec<(PathBuf, Vec<u8>)>) {
    let mut before = Vec::new();
    let mut span = (0, 0);
    for d in dirs {
        let path = find_file(d.path(), &format!("extent-{extent}.dat")).expect("replica .dat");
        before.push((path.clone(), std::fs::read(&path).expect("read .dat")));
        span = rot_record(&path, DAMAGED);
    }
    (span, before)
}

/// Flip the last payload bit of record `skip` in one replica file; returns
/// the record's (offset, length).
fn rot_record(path: &Path, skip: usize) -> (u64, u64) {
    let mut bytes = std::fs::read(path).expect("read .dat");
    let (start, total) = record_at(&bytes, skip);
    bytes[start + total - 5] ^= 0x01;
    std::fs::write(path, &bytes).expect("write .dat");
    (start as u64, total as u64)
}

/// Mirrors the stream client's start replica for a read of `(extent, offset)`
/// (`rotated_replica_start`). If that rotation changes, the isolations
/// asserted below no longer happen and the tests say so.
fn first_replica_read(extent_id: u64, offset: u64, n: u64) -> usize {
    let mut x = extent_id ^ (offset << 32) ^ 0x9e37_79b9_7f4a_7c15;
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    (x % n) as usize
}

/// The data dir of the replica in `slot` of `extent`.
async fn replica_dir<'a>(mgr: &RpcClient, dirs: &'a [tempfile::TempDir], node_ids: &[u64], extent: u64, slot: usize) -> &'a Path {
    let node = extent_info(mgr, extent).await.replicates[slot];
    dirs[node_ids.iter().position(|id| *id == node).expect("the replica's node")].path()
}

fn start_nodes(mgr_addr: SocketAddr) -> (Vec<tempfile::TempDir>, Vec<SocketAddr>) {
    let mut dirs = Vec::new();
    let mut addrs = Vec::new();
    for i in 0..3 {
        let addr = pick_addr();
        let dir = tempfile::tempdir().unwrap();
        let disk = format_node(mgr_addr, addr, &format!("wal-drop-{i}"));
        start_extent_node_with_manager(addr, dir.path().to_path_buf(), disk, mgr_addr);
        dirs.push(dir);
        addrs.push(addr);
    }
    (dirs, addrs)
}

/// Registers the nodes and a partition with three-replica streams; returns the
/// manager client, the log stream and the node ids (in `addrs` order).
async fn partition(mgr_addr: SocketAddr, addrs: &[SocketAddr]) -> (std::rc::Rc<RpcClient>, u64, Vec<u64>) {
    let mgr = RpcClient::connect_as(mgr_addr, Role::Admin, None).await.expect("mgr");
    let mut node_ids = Vec::new();
    for (i, addr) in addrs.iter().enumerate() {
        node_ids.push(register_node(&mgr, &addr.to_string(), &format!("wal-drop-{i}")).await.node_id);
    }
    let (log, row, meta) = (create_stream(&mgr, 3).await, create_stream(&mgr, 3).await, create_stream(&mgr, 3).await);
    upsert_partition(&mgr, PART, log, row, meta, b"", b"\xff").await;
    (mgr, log, node_ids)
}

/// KEYS acked puts in the log tail, never flushed, the partition server killed.
async fn unflushed_puts(mgr_addr: SocketAddr, mgr: &RpcClient, log: u64) -> u64 {
    let a1 = pick_addr();
    let mut ps1 = ChildPs::spawn(PS_ID, mgr_addr, a1, ChildFailpoints::default());
    let ps = RpcClient::connect(a1).await.expect("connect ps1");
    for i in 0..KEYS {
        ps_put(&ps, PART, format!("k{i:03}").as_bytes(), format!("v{i}").as_bytes()).await;
    }
    let tail = *stream_extents(mgr, log).await.last().expect("log tail");
    drop(ps);
    ps1.kill();
    tail
}

/// A partition server that is not waited for: its partition may never open.
fn start_ps(mgr_addr: SocketAddr, ps_addr: SocketAddr) -> (ShutdownFlag, std::thread::JoinHandle<()>) {
    let flag = ShutdownFlag::new();
    let flag_thread = flag.clone();
    let handle = std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let ps = PartitionServer::connect_with_advertise_and_port(
                PS_ID,
                &mgr_addr.to_string(),
                Some(ps_addr.to_string()),
                ps_addr,
            )
            .await
            .expect("connect partition server");
            if let Err(e) = ps.sync_regions_once().await {
                eprintln!("first region sync: {e:#}");
            }
            let shutdown = async move {
                while !flag_thread.is_shutdown() {
                    compio::time::sleep(Duration::from_millis(50)).await;
                }
            };
            if let Err(e) = ps.serve_until_shutdown(ps_addr, shutdown).await {
                eprintln!("partition server serve: {e:#}");
            }
        });
    });
    (flag, handle)
}

async fn list(mgr: &RpcClient) -> WalDamageListResp {
    let resp = mgr.call(MSG_WAL_DAMAGE_LIST, rkyv_encode(&WalDamageListReq { part_id: PART })).await.expect("wal damage list");
    let r: WalDamageListResp = rkyv_decode(&resp).expect("decode list");
    assert_eq!(r.code, CODE_OK, "list: {}", r.message);
    r
}

/// The one record the partition reports unreadable, once it does.
async fn reported(mgr: &RpcClient) -> WalDamage {
    let found = poll_until_async(Duration::from_secs(60), Duration::from_millis(300), || async {
        !list(mgr).await.reported.is_empty()
    })
    .await;
    assert!(found, "the partition never reported an unreadable record");
    let mut all = list(mgr).await.reported;
    assert_eq!(all.len(), 1, "one record is damaged: {all:?}");
    all.remove(0)
}

async fn drop_record(mgr: &RpcClient, extent_id: u64, offset: u64, len: u64, op: u8) -> WalDropRecordResp {
    let req = WalDropRecordReq { part_id: PART, extent_id, offset, len, by: "alice".into(), op };
    let resp = mgr.call(MSG_WAL_DROP_RECORD, rkyv_encode(&req)).await.expect("wal drop record");
    rkyv_decode(&resp).expect("decode drop")
}

async fn served(addr: SocketAddr, within: Duration) -> Option<std::rc::Rc<RpcClient>> {
    let ok = poll_until_async(within, Duration::from_millis(300), || async move {
        let Ok(ps) = RpcClient::connect(addr).await else {
            return false;
        };
        matches!(try_ps_get(&ps, PART, b"k000").await, Ok(g) if g.code == partition_rpc::CODE_OK)
    })
    .await;
    if ok {
        Some(RpcClient::connect(addr).await.expect("connect ps"))
    } else {
        None
    }
}

/// Every key reads its value, except `dropped`, which is gone.
async fn assert_keys(ps: &RpcClient, dropped: Option<u32>) {
    for i in 0..KEYS {
        let key = format!("k{i:03}");
        if dropped == Some(i) {
            let g = try_ps_get(ps, PART, key.as_bytes()).await;
            assert!(!matches!(&g, Ok(g) if g.code == partition_rpc::CODE_OK), "{key} was dropped, yet it reads");
            continue;
        }
        let g = ps_get(ps, PART, key.as_bytes()).await;
        assert_eq!(g.code, partition_rpc::CODE_OK, "{key}: {}", g.message);
        assert_eq!(g.value, format!("v{i}").into_bytes(), "{key}");
    }
}

/// One record rotted on every replica of the log tail. The partition does not
/// open and reports the record; once an operator confirms, it opens with every
/// other key.
#[test]
fn a_record_no_copy_decodes_is_dropped_only_on_an_operators_word() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let (dirs, addrs) = start_nodes(mgr_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, log, _node_ids) = partition(mgr_addr, &addrs).await;
        let tail = unflushed_puts(mgr_addr, &mgr, log).await;
        let ((offset, len), _clean) = rot_every_replica(&dirs, tail);

        let ps_addr = pick_addr();
        let (stop, join) = start_ps(mgr_addr, ps_addr);
        let d = reported(&mgr).await;
        assert_eq!((d.part_id, d.extent_id, d.offset, d.len), (PART, tail, offset, len));
        assert_eq!(d.records_after as usize, KEYS as usize - DAMAGED - 1, "the records after it still decode");
        assert!(served(ps_addr, Duration::from_secs(5)).await.is_none(), "the partition opened past an unreadable record");

        // Another offset was not reported; this one is.
        assert_eq!(drop_record(&mgr, tail, offset + 1, len, WAL_DROP_CONFIRM).await.code, CODE_PRECONDITION);
        let r = drop_record(&mgr, tail, offset, len, WAL_DROP_CONFIRM).await;
        assert_eq!(r.code, CODE_OK, "confirm: {}", r.message);
        assert_eq!(r.drop.map(|d| (d.len, d.by)), Some((len, "alice".to_string())));

        let ps = served(ps_addr, Duration::from_secs(60)).await.expect("the partition never opened after the confirmation");
        assert_keys(&ps, Some(DAMAGED as u32)).await;
        let l = list(&mgr).await;
        assert_eq!(l.confirmed.len(), 1);
        assert_eq!(extent_info(&mgr, tail).await.avali.count_ones(), 3, "no replica is blamed for a record none holds");
        drop(ps);
        stop.shutdown();
        join.join().expect("join ps");
    });
}

/// The same damage, confirmed while no partition server runs; then one replica
/// gets its bytes back. The open reads the record from it: a confirmation is
/// not applied while a copy decodes.
#[test]
fn a_confirmed_drop_is_not_applied_while_a_copy_decodes() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let (dirs, addrs) = start_nodes(mgr_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, log, node_ids) = partition(mgr_addr, &addrs).await;
        let tail = unflushed_puts(mgr_addr, &mgr, log).await;
        let ((offset, _len), clean) = rot_every_replica(&dirs, tail);

        let a1 = pick_addr();
        let (stop, join) = start_ps(mgr_addr, a1);
        let d = reported(&mgr).await;
        stop.shutdown();
        join.join().expect("join the partition server that could not open");

        assert_eq!(drop_record(&mgr, tail, d.offset, d.len, WAL_DROP_CONFIRM).await.code, CODE_OK);
        assert_eq!(d.offset, offset);
        // Restore a replica the replay does NOT read first, so the open has to
        // go looking for it.
        let restored = (first_replica_read(tail, 0, 3) + 1) % 3;
        let dir = replica_dir(&mgr, &dirs, &node_ids, tail, restored).await;
        let (path, bytes) = clean.iter().find(|(p, _)| p.starts_with(dir)).expect("that replica's bytes");
        std::fs::write(path, bytes).expect("restore one replica");

        let a2 = pick_addr();
        let (stop, join) = start_ps(mgr_addr, a2);
        let ps = served(a2, Duration::from_secs(60)).await.expect("the partition never opened with one clean replica");
        assert_keys(&ps, None).await;
        assert_eq!(
            extent_info(&mgr, tail).await.avali,
            1u32 << restored,
            "non-vacuity: the record was read from the restored replica, the other two named"
        );
        drop(ps);
        stop.shutdown();
        join.join().expect("join ps");
    });
}

/// Two damaged records in one replay window: an earlier one rotted only on the
/// replica read first, a later one on every replica. The earlier one is read
/// from another replica and never offered for dropping; only the later one is
/// reported, and after its confirmation the earlier key is there.
#[test]
fn a_record_another_copy_decodes_is_never_offered_for_dropping() {
    const ONE_REPLICA: usize = 3;
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let (dirs, addrs) = start_nodes(mgr_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, log, node_ids) = partition(mgr_addr, &addrs).await;
        let tail = unflushed_puts(mgr_addr, &mgr, log).await;
        let first = first_replica_read(tail, 0, 3);
        let dir = replica_dir(&mgr, &dirs, &node_ids, tail, first).await;
        rot_record(&find_file(dir, &format!("extent-{tail}.dat")).expect("replica .dat"), ONE_REPLICA);
        let ((offset, len), _clean) = rot_every_replica(&dirs, tail);

        let ps_addr = pick_addr();
        let (stop, join) = start_ps(mgr_addr, ps_addr);
        let d = reported(&mgr).await;
        assert_eq!((d.offset, d.len), (offset, len), "only the record no copy decodes is reported");
        assert_eq!(drop_record(&mgr, tail, offset, len, WAL_DROP_CONFIRM).await.code, CODE_OK);

        let ps = served(ps_addr, Duration::from_secs(60)).await.expect("the partition never opened after the confirmation");
        assert_keys(&ps, Some(DAMAGED as u32)).await;
        assert_eq!(
            extent_info(&mgr, tail).await.avali,
            0b111 & !(1u32 << first),
            "the replica wrong where the others are right is isolated; nobody is for the record none holds"
        );
        assert_eq!(list(&mgr).await.reported.len(), 0, "the earlier record was never reported");
        drop(ps);
        stop.shutdown();
        join.join().expect("join ps");
    });
}

/// The record is in a flushed extent GC wants. GC keeps the extent and reports
/// the record; after the confirmation it reclaims the extent.
#[test]
fn gc_keeps_an_extent_with_an_unreadable_record_until_it_is_confirmed() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let (dirs, addrs) = start_nodes(mgr_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, log, _node_ids) = partition(mgr_addr, &addrs).await;
        let ps_addr = pick_addr();
        let (stop, join) = start_partition_server_stoppable(PS_ID, mgr_addr, ps_addr);
        let ps = RpcClient::connect(ps_addr).await.expect("connect ps");
        for i in 0..KEYS {
            ps_put(&ps, PART, format!("k{i:03}").as_bytes(), format!("v{i}").as_bytes()).await;
        }
        ps_flush(&ps, PART).await;
        let e0 = *stream_extents(&mgr, log).await.last().expect("log tail");
        let resp = ps
            .call(
                partition_rpc::MSG_ROLL_TAILS,
                partition_rpc::rkyv_encode(&partition_rpc::RollTailsReq { part_id: PART, entries: vec![(log, e0)] }),
            )
            .await
            .expect("roll_tails rpc");
        let rolled: partition_rpc::RollTailsResp = partition_rpc::rkyv_decode(&resp).expect("decode RollTailsResp");
        assert_eq!((rolled.code, rolled.rolled), (partition_rpc::CODE_OK, 1), "roll the log tail: {}", rolled.message);
        ps_put(&ps, PART, b"post-roll", b"x").await;
        ps_flush(&ps, PART).await;

        let ((offset, len), _clean) = rot_every_replica(&dirs, e0);
        let force_gc = || async {
            let resp = ps
                .call(
                    partition_rpc::MSG_MAINTENANCE,
                    partition_rpc::rkyv_encode(&partition_rpc::MaintenanceReq {
                        part_id: PART,
                        op: partition_rpc::MAINTENANCE_FORCE_GC,
                        extent_ids: vec![e0],
                        gc_ratio: None,
                        gc_max_size: None,
                        gc_stream_debt: None,
                        gc_dead_bytes_high: None,
                        gc_empty_only: false,
                        gc_policy_is_standing: false,
                        op_id: 0,
                    }),
                )
                .await
                .expect("maintenance rpc");
            let r: partition_rpc::MaintenanceResp = partition_rpc::rkyv_decode(&resp).expect("decode MaintenanceResp");
            assert_eq!(r.code, partition_rpc::CODE_OK, "force gc: {}", r.message);
        };

        force_gc().await;
        let d = reported(&mgr).await;
        assert_eq!((d.extent_id, d.offset, d.len), (e0, offset, len));
        assert!(stream_extents(&mgr, log).await.contains(&e0), "GC reclaimed an extent with an unreadable record");

        assert_eq!(drop_record(&mgr, e0, offset, len, WAL_DROP_CONFIRM).await.code, CODE_OK);
        // GC backs off after a failed run; ask until it takes the extent.
        let reclaimed = poll_until_async(Duration::from_secs(90), Duration::from_secs(2), || async {
            force_gc().await;
            compio::time::sleep(Duration::from_millis(500)).await;
            !stream_extents(&mgr, log).await.contains(&e0)
        })
        .await;
        assert!(reclaimed, "GC never reclaimed the extent after the confirmation");
        // Flushed before the damage: every key is in an SST.
        assert_keys(&ps, None).await;
        // The extent is deleted, and its confirmed drop with it.
        let gone = poll_until_async(Duration::from_secs(30), Duration::from_millis(300), || async {
            list(&mgr).await.confirmed.is_empty()
        })
        .await;
        assert!(gone, "the confirmed drop outlived its extent");
        drop(ps);
        stop.shutdown();
        join.join().expect("join ps");
    });
}
