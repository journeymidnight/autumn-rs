//! A meta extent whose last checkpoint record cannot be read must not open
//! the partition from an older record, or from none.
//!
//! Recovery takes the last record of each meta extent. Every case here leaves
//! an older record, which lists none of the keys, readable before the damage:
//! - the record's content rotted on the only copy: the open fails;
//! - rotted on the copy read first: another copy is read;
//! - one of the record's two lengths flipped to point past the extent's end,
//!   on the only copy: read through the other length (with one length it read
//!   as a torn append and the older record stood in);
//! - the copy read first cut short at a record boundary: a full copy is read
//!   (the short one decodes cleanly, to the older record);
//! - both lengths of the record damaged alike on the copy read first, so it
//!   reads as a torn append there: the copy that reads further is taken.

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Duration;

use autumn_rpc::client::RpcClient;
use autumn_rpc::partition_rpc;
use autumn_stream::{ConnPool, StreamClient};

use support::*;

const PART: u64 = 1501;
const PS_ID: u64 = 97;
const KEYS: u32 = 20;

async fn extents(mgr: &RpcClient, stream: u64) -> Vec<u64> {
    use autumn_rpc::manager_rpc::{self, StreamInfoReq, StreamInfoResp, MSG_STREAM_INFO};
    let resp = mgr
        .call(MSG_STREAM_INFO, manager_rpc::rkyv_encode(&StreamInfoReq { stream_ids: vec![stream] }))
        .await
        .expect("stream_info rpc");
    let resp: StreamInfoResp = manager_rpc::rkyv_decode(&resp).expect("decode StreamInfoResp");
    resp.streams.into_iter().find(|(id, _)| *id == stream).expect("stream").1.extent_ids
}

async fn roll(ps: &RpcClient, stream: u64, tail: u64) {
    let resp = ps
        .call(
            partition_rpc::MSG_ROLL_TAILS,
            partition_rpc::rkyv_encode(&partition_rpc::RollTailsReq { part_id: PART, entries: vec![(stream, tail)] }),
        )
        .await
        .expect("roll_tails rpc");
    let resp: partition_rpc::RollTailsResp = partition_rpc::rkyv_decode(&resp).expect("decode RollTailsResp");
    assert_eq!((resp.code, resp.rolled), (partition_rpc::CODE_OK, 1), "roll_tails: {}", resp.message);
}

async fn force_gc(ps: &RpcClient, extent_ids: Vec<u64>) {
    let resp = ps
        .call(
            partition_rpc::MSG_MAINTENANCE,
            partition_rpc::rkyv_encode(&partition_rpc::MaintenanceReq {
                part_id: PART,
                op: partition_rpc::MAINTENANCE_FORCE_GC,
                extent_ids,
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
        .expect("forcegc");
    let r: partition_rpc::MaintenanceResp = partition_rpc::rkyv_decode(&resp).expect("decode");
    assert_eq!(r.code, partition_rpc::CODE_OK, "forcegc: {}", r.message);
}

/// The `.dat` of `extent_id` under the extent node's data directory.
fn dat_file(root: &Path, extent_id: u64) -> PathBuf {
    let name = format!("extent-{extent_id}.dat");
    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).expect("read_dir").flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else if p.file_name().is_some_and(|n| n == name.as_str()) {
                return p;
            }
        }
    }
    panic!("{name} not under {root:?}");
}

/// (start, payload length) of every record in a meta extent's bytes.
fn records(dat: &[u8]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut at = 0usize;
    while at < dat.len() {
        assert_eq!(&dat[at..at + 4], b"ACK2", "a record starts at {at}");
        let len = u32::from_le_bytes(dat[at + 4..at + 8].try_into().unwrap()) as usize;
        out.push((at, len));
        at += 16 + len;
    }
    assert_eq!(at, dat.len(), "whole records only");
    out
}

/// The payloads of the records from byte `from` on, their lengths and the
/// records before them intact. Returns the bytes as they were.
fn rot_from(path: &Path, from: usize) -> Vec<u8> {
    let orig = std::fs::read(path).expect("read meta .dat");
    let mut bytes = orig.clone();
    let mut rotted = 0;
    for (at, len) in records(&orig).into_iter().filter(|(at, _)| *at >= from) {
        for b in &mut bytes[at + 12..at + 12 + len] {
            *b ^= 0xA5;
        }
        rotted += 1;
    }
    assert!(from > 0 && rotted > 0, "non-vacuity: older records precede the rotted ones ({from}, {rotted})");
    std::fs::write(path, &bytes).expect("rot meta .dat");
    orig
}

/// One extent node per dir, every stream at that many replicas: a first
/// checkpoint without the keys, then `KEYS` keys flushed into a second, and
/// the log they were written to GC'd, so only the second's tables hold them.
/// Returns the meta extent and where the records listing the keys start.
async fn flushed_and_log_gone(mgr_addr: SocketAddr, dirs: &[PathBuf]) -> (u64, usize) {
    let (eid, keyless, _) = cluster(mgr_addr, dirs, false).await;
    (eid, keyless)
}

/// One extent node: where it listens, its manager id, and how to stop it.
struct Node {
    addr: SocketAddr,
    node_id: u64,
    dir: PathBuf,
    disk_id: u64,
    stop: ShutdownFlag,
    thread: std::thread::JoinHandle<()>,
}

/// `flushed_and_log_gone`, and with `seal_meta` the meta extent sealed (its
/// tail rolled), so its length is the manager's whatever a replica holds.
async fn cluster(mgr_addr: SocketAddr, dirs: &[PathBuf], seal_meta: bool) -> (u64, usize, Vec<Node>) {
    let mgr = RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None)
        .await
        .expect("mgr");
    let mut nodes = Vec::new();
    for (i, d) in dirs.iter().enumerate() {
        let addr = pick_addr();
        let disk_id = (i + 1) as u64;
        let (stop, thread) = start_extent_node_stoppable(addr, d.clone(), disk_id);
        let node_id = register_node(&mgr, &addr.to_string(), &format!("uuid-meta-record-rot-{i}")).await.node_id;
        nodes.push(Node { addr, node_id, dir: d.clone(), disk_id, stop, thread });
    }
    let n = dirs.len() as u32;
    let (log, row, meta) = (create_stream(&mgr, n).await, create_stream(&mgr, n).await, create_stream(&mgr, n).await);
    upsert_partition(&mgr, PART, log, row, meta, b"", b"\xff").await;
    let ps_addr = pick_addr();
    start_partition_server(PS_ID, mgr_addr, ps_addr);
    let ps = RpcClient::connect(ps_addr).await.expect("ps");
    ps_put(&ps, PART, b"early", b"e").await;
    ps_flush(&ps, PART).await;
    let early = extents(&mgr, meta).await;
    assert_eq!(early.len(), 1, "one meta extent: {early:?}");
    let keyless = std::fs::metadata(dat_file(&dirs[0], early[0])).expect("meta .dat").len() as usize;
    for i in 0..KEYS {
        ps_put(&ps, PART, format!("k{i:03}").as_bytes(), b"v").await;
    }
    ps_flush(&ps, PART).await;
    let log0 = *extents(&mgr, log).await.last().unwrap();
    roll(&ps, log, log0).await;
    ps_put(&ps, PART, b"pad", b"pad").await;
    ps_flush(&ps, PART).await;
    force_gc(&ps, vec![log0]).await;
    let punched = poll_until_async(Duration::from_secs(20), Duration::from_millis(50), || {
        let mgr = &mgr;
        async move { !extents(mgr, log).await.contains(&log0) }
    })
    .await;
    assert!(punched, "non-vacuity: GC must punch the first log extent");
    let meta_ids = extents(&mgr, meta).await;
    assert_eq!(meta_ids, early, "the records listing the keys are in the same extent");
    if seal_meta {
        roll(&ps, meta, meta_ids[0]).await;
    }
    (meta_ids[0], keyless, nodes)
}

/// The reopened partition serves every key.
async fn opens_with_every_key(ps2_addr: SocketAddr, within: Duration) {
    let up = poll_until_async(within, Duration::from_millis(200), || async move {
        let Ok(ps2) = RpcClient::connect(ps2_addr).await else {
            return false;
        };
        match try_ps_get(&ps2, PART, b"k000").await {
            Ok(g) => {
                assert!(g.code != partition_rpc::CODE_NOT_FOUND, "k000 reads absent: the partition opened from the older record");
                g.code == partition_rpc::CODE_OK
            }
            Err(_) => false,
        }
    })
    .await;
    assert!(up, "the partition never opened");
    let ps2 = RpcClient::connect(ps2_addr).await.expect("ps2");
    for i in 0..KEYS {
        let k = format!("k{i:03}");
        assert_eq!(ps_get(&ps2, PART, k.as_bytes()).await.value, b"v", "{k}");
    }
}

/// Applies `damage` (which returns the bytes as they were) to one copy at a
/// time until a read of the extent returns the damaged bytes: that is the copy
/// a reopen reads first. Every copy holds the same records.
async fn damage_the_copy_read_first(mgr_addr: SocketAddr, paths: &[PathBuf], eid: u64, damage: impl Fn(&Path) -> Vec<u8>) {
    let sc = StreamClient::connect(&mgr_addr.to_string(), "rot-probe".into(), 128 << 20, Rc::new(ConnPool::new()))
        .await
        .expect("stream client");
    for p in paths {
        let file = dat_file(p, eid);
        let orig = damage(&file);
        let (got, _) = sc.read_bytes_from_extent(eid, 0, 0).await.expect("read meta");
        if got.as_ref() != orig.as_slice() {
            return;
        }
        std::fs::write(&file, &orig).expect("restore");
    }
    panic!("non-vacuity: no damaged copy was the one read first");
}

/// Mirrors the stream client's start replica for a read of `(extent, offset)`
/// (`rotated_replica_start`).
fn first_replica_read(extent_id: u64, offset: u64, n: u64) -> usize {
    let mut x = extent_id ^ (offset << 32) ^ 0x9e37_79b9_7f4a_7c15;
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    (x % n) as usize
}

/// Crash: a same-id PS takes the partition over and reopens it.
fn reopen(mgr_addr: SocketAddr) -> SocketAddr {
    let ps2_addr = pick_addr();
    spawn_partition_server(PS_ID, mgr_addr, ps2_addr);
    ps2_addr
}

#[test]
fn the_only_copy_rotted_does_not_open() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let dir = tempfile::tempdir().expect("tempdir");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (eid, keyless) = flushed_and_log_gone(mgr_addr, &[dir.path().to_path_buf()]).await;
        let file = dat_file(dir.path(), eid);
        let orig = rot_from(&file, keyless);
        let ps2_addr = reopen(mgr_addr);
        // The takeover's first region sync waits on the open, so a PS whose
        // open fails never listens; one that opened from the older record
        // serves k000 as absent well inside the window.
        let served = poll_until_async(Duration::from_secs(8), Duration::from_millis(200), || async move {
            let Ok(ps2) = RpcClient::connect(ps2_addr).await else {
                return false;
            };
            let Ok(g) = try_ps_get(&ps2, PART, b"k000").await else {
                return false;
            };
            assert!(
                g.code != partition_rpc::CODE_NOT_FOUND,
                "k000 reads absent: the partition opened from the older record"
            );
            g.code == partition_rpc::CODE_OK
        })
        .await;
        assert!(!served, "the partition served with no copy of its checkpoint decoding");
        // The rot is the reason: with the bytes back, the same server's next
        // attempt opens it.
        std::fs::write(&file, &orig).expect("restore meta .dat");
        opens_with_every_key(ps2_addr, Duration::from_secs(60)).await;
    });
}

#[test]
fn the_copy_read_first_rotted_opens_from_another() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let dirs: Vec<tempfile::TempDir> = (0..3).map(|_| tempfile::tempdir().expect("tempdir")).collect();
    let paths: Vec<PathBuf> = dirs.iter().map(|d| d.path().to_path_buf()).collect();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (eid, keyless) = flushed_and_log_gone(mgr_addr, &paths).await;
        damage_the_copy_read_first(mgr_addr, &paths, eid, |file| rot_from(file, keyless)).await;

        opens_with_every_key(reopen(mgr_addr), Duration::from_secs(20)).await;
    });
    drop(dirs);
}

/// One length of the record that first lists the keys points past the
/// extent's end, on the only copy. Its other length and its CRC say where it
/// ends; nothing after it is hidden.
#[test]
fn a_flipped_length_on_the_only_copy_is_read_through_the_other() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let dir = tempfile::tempdir().expect("tempdir");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (eid, keyless) = flushed_and_log_gone(mgr_addr, &[dir.path().to_path_buf()]).await;
        let file = dat_file(dir.path(), eid);
        let mut bytes = std::fs::read(&file).expect("read meta .dat");
        let layout = records(&bytes);
        assert!(layout.iter().any(|(at, _)| *at == keyless) && keyless > 0, "non-vacuity: a record starts at {keyless}: {layout:?}");
        bytes[keyless + 7] ^= 0x40; // the first length, + 1 GiB
        std::fs::write(&file, &bytes).expect("damage meta .dat");
        opens_with_every_key(reopen(mgr_addr), Duration::from_secs(20)).await;
    });
}

/// The replica read first lost everything after the older record (its node
/// restarted on the shortened file, so it answers short with code OK). What it
/// holds decodes cleanly; only the extent's length says it is not all there.
#[test]
fn a_short_copy_read_first_opens_from_a_full_one() {
    use autumn_rpc::manager_rpc::{self, ExtentInfoReq, ExtentInfoResp, MSG_EXTENT_INFO};
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let dirs: Vec<tempfile::TempDir> = (0..3).map(|_| tempfile::tempdir().expect("tempdir")).collect();
    let paths: Vec<PathBuf> = dirs.iter().map(|d| d.path().to_path_buf()).collect();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (eid, keyless, mut nodes) = cluster(mgr_addr, &paths, true).await;
        let mgr = RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("mgr");
        let resp = mgr.call(MSG_EXTENT_INFO, manager_rpc::rkyv_encode(&ExtentInfoReq { extent_id: eid })).await.expect("extent_info");
        let ex = manager_rpc::rkyv_decode::<ExtentInfoResp>(&resp).expect("decode").extent.expect("extent");
        assert!(ex.sealed && ex.sealed_length as usize > keyless, "non-vacuity: sealed past the older record");
        let first = ex.replicates[first_replica_read(eid, 0, 3)];
        let at = nodes.iter().position(|n| n.node_id == first).expect("the replica's node");
        let node = nodes.remove(at);
        node.stop.shutdown();
        node.thread.join().expect("join EN");
        let file = dat_file(&node.dir, eid);
        let full = std::fs::read(&file).expect("read meta .dat");
        std::fs::write(&file, &full[..keyless]).expect("cut meta .dat");
        let _restarted = start_extent_node_stoppable(node.addr, node.dir.clone(), node.disk_id);

        // Non-vacuity: a plain read of the extent now gets the short copy.
        let sc = StreamClient::connect(&mgr_addr.to_string(), "short-probe".into(), 128 << 20, Rc::new(ConnPool::new()))
            .await
            .expect("stream client");
        let (got, _) = sc.read_bytes_from_extent(eid, 0, ex.sealed_length).await.expect("read meta");
        assert_eq!(got.len(), keyless, "non-vacuity: the short copy is the one read first");

        opens_with_every_key(reopen(mgr_addr), Duration::from_secs(20)).await;
    });
    drop(dirs);
}

/// Both lengths of the record that first lists the keys are damaged the same
/// way on the copy read first and point past the extent's end: there the
/// record reads as an append torn before its ack, with the older record the
/// last one. The other copies read to the extent's end.
#[test]
fn a_tail_that_reads_torn_on_the_copy_read_first_is_read_from_another() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let dirs: Vec<tempfile::TempDir> = (0..3).map(|_| tempfile::tempdir().expect("tempdir")).collect();
    let paths: Vec<PathBuf> = dirs.iter().map(|d| d.path().to_path_buf()).collect();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (eid, keyless) = flushed_and_log_gone(mgr_addr, &paths).await;
        damage_the_copy_read_first(mgr_addr, &paths, eid, |file| {
            let orig = std::fs::read(file).expect("read meta .dat");
            assert!(records(&orig).iter().any(|(at, _)| *at == keyless) && keyless > 0, "non-vacuity: a record starts at {keyless}");
            let mut bytes = orig.clone();
            bytes[keyless + 7] ^= 0x40;
            bytes[keyless + 11] ^= 0x40;
            std::fs::write(file, &bytes).expect("damage meta .dat");
            orig
        })
        .await;
        opens_with_every_key(reopen(mgr_addr), Duration::from_secs(20)).await;
    });
    drop(dirs);
}
