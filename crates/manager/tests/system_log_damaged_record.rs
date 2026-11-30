//! A replay or a GC scan meets a damaged record in a sealed log extent: it
//! reads the window from another copy and carries on.
//!
//! - Replicated: the other replicas are the copies, and the damaged replica is
//!   reported for isolation — by a replay before the partition serves, by GC
//!   when another partition shares the extent (it outlives the punch).
//! - EC: a reconstruction with the damaged data shard left out is the copy.

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;
use autumn_rpc::partition_rpc::{self, SplitPartReq, SplitPartResp, MSG_SPLIT_PART};
use autumn_rpc::version_hello::Role;

use support::*;

const PART: u64 = 1901;
const PS_ID: u64 = 191;
const KEYS: u32 = 40;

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

/// `name` under an extent node's data dir (hashed subdirs), if it is there.
fn find_file(dir: &Path, name: &str) -> Option<PathBuf> {
    std::fs::read_dir(dir).expect("read_dir").map(|sub| sub.expect("dir entry").path().join(name)).find(|p| p.is_file())
}

fn flip(path: &Path, at: usize) {
    let mut bytes = std::fs::read(path).expect("read");
    bytes[at] ^= 0x01;
    std::fs::write(path, &bytes).expect("write");
}

/// The last payload byte of the record that starts at `skip` records in.
fn a_content_byte(dat: &[u8], skip: usize) -> usize {
    let mut at = 0usize;
    for _ in 0..skip {
        assert_eq!(dat[at], 0xff, "a record starts at {at}");
        at += 9 + u32::from_le_bytes(dat[at + 1..at + 5].try_into().unwrap()) as usize;
    }
    assert_eq!(dat[at], 0xff, "a record starts at {at}");
    at + 5 + u32::from_le_bytes(dat[at + 1..at + 5].try_into().unwrap()) as usize - 1
}

/// A client on `part`'s own listener, once it answers a read of `key`.
async fn served(router: &PsRouter, part: u64, key: &[u8]) -> std::rc::Rc<RpcClient> {
    let ok = poll_until_async(Duration::from_secs(60), Duration::from_millis(300), || async move {
        let Ok(ps) = router.try_client_for(part).await else {
            return false;
        };
        matches!(try_ps_get(&ps, part, key).await, Ok(g) if g.code == partition_rpc::CODE_OK)
    })
    .await;
    assert!(ok, "partition {part} never served");
    router.try_client_for(part).await.expect("connect ps")
}

async fn assert_keys(ps: &RpcClient, part: u64, keys: std::ops::Range<u32>) {
    for i in keys {
        let g = ps_get(ps, part, format!("k{i:03}").as_bytes()).await;
        assert_eq!(g.code, partition_rpc::CODE_OK, "k{i:03}: {}", g.message);
        assert_eq!(g.value, format!("v{i}").into_bytes());
    }
}

async fn force_gc(ps: &RpcClient, part: u64, extent: u64) {
    let resp = ps
        .call(
            partition_rpc::MSG_MAINTENANCE,
            partition_rpc::rkyv_encode(&partition_rpc::MaintenanceReq {
                part_id: part,
                op: partition_rpc::MAINTENANCE_FORCE_GC,
                extent_ids: vec![extent],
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
}

async fn reclaimed(mgr: &RpcClient, log: u64, extent: u64) -> bool {
    poll_until_async(Duration::from_secs(30), Duration::from_millis(200), || async {
        !stream_extents(mgr, log).await.contains(&extent)
    })
    .await
}

/// Manager, three extent nodes (their dirs and node ids) and a partition whose
/// log stream is `log`: KEYS acked puts in its tail, the partition server that
/// took them killed.
struct Cluster {
    mgr_addr: SocketAddr,
    mgr: std::rc::Rc<RpcClient>,
    dirs: Vec<tempfile::TempDir>,
    node_ids: Vec<u64>,
    log: u64,
    tail: u64,
}

async fn cluster(mgr_addr: SocketAddr, dirs: Vec<tempfile::TempDir>, addrs: Vec<SocketAddr>, log_req: CreateStreamReq) -> Cluster {
    let mgr = RpcClient::connect_as(mgr_addr, Role::Admin, None).await.expect("mgr");
    let mut node_ids = Vec::new();
    for (i, addr) in addrs.iter().enumerate() {
        node_ids.push(register_node(&mgr, &addr.to_string(), &format!("gc-damage-{i}")).await.node_id);
    }
    let resp = mgr.call(MSG_CREATE_STREAM, rkyv_encode(&log_req)).await.expect("create stream");
    let created: CreateStreamResp = rkyv_decode(&resp).expect("decode");
    assert_eq!(created.code, CODE_OK, "create_stream: {}", created.message);
    let log = created.stream.expect("stream").stream_id;
    let (row, meta) = (create_stream(&mgr, 3).await, create_stream(&mgr, 3).await);
    upsert_partition(&mgr, PART, log, row, meta, b"", b"\xff").await;

    let a1 = pick_addr();
    let mut ps1 = ChildPs::spawn(PS_ID, mgr_addr, a1, ChildFailpoints::default());
    let ps = RpcClient::connect(a1).await.expect("connect ps1");
    for i in 0..KEYS {
        ps_put(&ps, PART, format!("k{i:03}").as_bytes(), format!("v{i}").as_bytes()).await;
    }
    let tail = *stream_extents(&mgr, log).await.last().expect("log tail");
    drop(ps);
    ps1.kill();
    Cluster { mgr_addr, mgr, dirs, node_ids, log, tail }
}

fn start_nodes(mgr_addr: SocketAddr) -> (Vec<tempfile::TempDir>, Vec<SocketAddr>) {
    let mut dirs = Vec::new();
    let mut addrs = Vec::new();
    for i in 0..3 {
        let addr = pick_addr();
        let dir = tempfile::tempdir().unwrap();
        let disk = format_node(mgr_addr, addr, &format!("gc-damage-{i}"));
        start_extent_node_with_manager(addr, dir.path().to_path_buf(), disk, mgr_addr);
        dirs.push(dir);
        addrs.push(addr);
    }
    (dirs, addrs)
}

/// The log extent is converted to EC, then its first data shard rots inside a
/// record with no checksum left to catch it at the stream layer. GC reads the
/// window again with that shard left out and reclaims the extent.
#[test]
fn gc_reads_a_rotted_ec_shard_from_the_other_shards() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let (dirs, addrs) = start_nodes(mgr_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let log_req = CreateStreamReq { replicates: 2, ec_data_shard: 2, ec_parity_shard: 1 };
        let c = cluster(mgr_addr, dirs, addrs, log_req).await;
        let (mgr, tail) = (&c.mgr, c.tail);

        // Reopen (seals the tail), then move the replay floor past it.
        let a2 = pick_addr();
        let (stop, join) = start_partition_server_stoppable(PS_ID, c.mgr_addr, a2);
        let router = PsRouter::new(c.mgr_addr, a2);
        let ps = served(&router, PART, b"k000").await;
        ps_put(&ps, PART, b"after", b"gc").await;
        ps_flush(&ps, PART).await;
        let accepted = poll_until_async(Duration::from_secs(60), Duration::from_millis(500), || async {
            let resp = mgr.call(MSG_FORCE_EC_CONVERT, rkyv_encode(&ForceEcConvertReq { extent_id: tail })).await.expect("force_ec");
            rkyv_decode::<ForceEcConvertResp>(&resp).expect("decode force_ec").code == CODE_OK
        })
        .await;
        assert!(accepted, "the flushed log extent was never accepted for conversion");
        let converted = poll_until_async(Duration::from_secs(60), Duration::from_millis(200), || async {
            extent_info(mgr, tail).await.ec_converted
        })
        .await;
        assert!(converted, "the log extent never converted");

        // Shard 0 holds the first half of the extent: flip a content bit of
        // its second record, and drop the shard's checksum sidecar.
        let shard = c.dirs.iter().find_map(|d| find_file(d.path(), &format!("extent-{tail}.shard0"))).expect("shard 0 file");
        let ck = shard.with_file_name(format!("extent-{tail}.shard0.ck"));
        if ck.is_file() {
            std::fs::remove_file(&ck).expect("remove shard sidecar");
        }
        let at = a_content_byte(&std::fs::read(&shard).expect("read shard"), 1);
        flip(&shard, at);

        force_gc(&ps, PART, tail).await;
        assert!(reclaimed(mgr, c.log, tail).await, "GC never reclaimed the extent with a rotted shard");
        assert_keys(&ps, PART, 0..KEYS).await;
        drop(ps);
        stop.shutdown();
        join.join().expect("join ps");
    });
}

/// Mirrors the stream client's start replica for a read of `(extent, offset)`
/// (`rotated_replica_start`). If that rotation changes, the isolation asserted
/// below no longer happens and the test says so.
fn first_replica_read(extent_id: u64, offset: u64, n: u64) -> usize {
    let mut x = extent_id ^ (offset << 32) ^ 0x9e37_79b9_7f4a_7c15;
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    (x % n) as usize
}

/// The replica a replay reads first has a record rotted in the middle of the
/// log tail. The open reads the window from another replica, has the rotted
/// one isolated, and only then serves, every acked key there.
#[test]
fn replay_reads_past_a_rotted_replica_and_isolates_it() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let (dirs, addrs) = start_nodes(mgr_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let log_req = CreateStreamReq { replicates: 3, ec_data_shard: 3, ec_parity_shard: 0 };
        let c = cluster(mgr_addr, dirs, addrs, log_req).await;
        let (mgr, tail) = (&c.mgr, c.tail);

        let slot = first_replica_read(tail, 0, 3);
        let node = extent_info(mgr, tail).await.replicates[slot];
        let dir = &c.dirs[c.node_ids.iter().position(|id| *id == node).expect("the replica's node")];
        let dat = find_file(dir.path(), &format!("extent-{tail}.dat")).expect("replica .dat");
        let at = a_content_byte(&std::fs::read(&dat).expect("read .dat"), 5);
        flip(&dat, at);

        let a2 = pick_addr();
        let (stop, join) = start_partition_server_stoppable(PS_ID, c.mgr_addr, a2);
        let router = PsRouter::new(c.mgr_addr, a2);
        let ps = served(&router, PART, b"k000").await;
        assert_keys(&ps, PART, 0..KEYS).await;
        let ex = extent_info(mgr, tail).await;
        assert_eq!(ex.avali, 0b111 & !(1u32 << slot), "the rotted replica, and only it, is dark once the partition serves");
        drop(ps);
        stop.shutdown();
        join.join().expect("join ps");
    });
}

/// Two replicas rotted at different records of one replay window, the third
/// clean. The open reads from the clean one and has BOTH others isolated: the
/// one read first, and the one whose damage lies further on.
#[test]
fn replay_isolates_every_replica_the_clean_one_proves_wrong() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let (dirs, addrs) = start_nodes(mgr_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let log_req = CreateStreamReq { replicates: 3, ec_data_shard: 3, ec_parity_shard: 0 };
        let c = cluster(mgr_addr, dirs, addrs, log_req).await;
        let (mgr, tail) = (&c.mgr, c.tail);

        let first = first_replica_read(tail, 0, 3);
        let replicates = extent_info(mgr, tail).await.replicates;
        for (slot, record) in [(first, 5), ((first + 1) % 3, 9)] {
            let dir = &c.dirs[c.node_ids.iter().position(|id| *id == replicates[slot]).expect("the replica's node")];
            let dat = find_file(dir.path(), &format!("extent-{tail}.dat")).expect("replica .dat");
            let at = a_content_byte(&std::fs::read(&dat).expect("read .dat"), record);
            flip(&dat, at);
        }

        let a2 = pick_addr();
        let (stop, join) = start_partition_server_stoppable(PS_ID, c.mgr_addr, a2);
        let router = PsRouter::new(c.mgr_addr, a2);
        let ps = served(&router, PART, b"k000").await;
        assert_keys(&ps, PART, 0..KEYS).await;
        let clean = (first + 2) % 3;
        assert_eq!(extent_info(mgr, tail).await.avali, 1u32 << clean, "only the clean replica stays in service");
        drop(ps);
        stop.shutdown();
        join.join().expect("join ps");
    });
}

/// A replicated log extent shared by a split's two children, the replica GC
/// reads first rotted inside a record. The left child's GC scans on from
/// another replica, drops the extent from its log, and reports the rotted
/// replica: the extent lives on for the right child.
#[test]
fn gc_reads_past_a_rotted_replica_and_reports_it_when_the_extent_is_shared() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let (dirs, addrs) = start_nodes(mgr_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let log_req = CreateStreamReq { replicates: 3, ec_data_shard: 3, ec_parity_shard: 0 };
        let c = cluster(mgr_addr, dirs, addrs, log_req).await;
        let (mgr, tail) = (&c.mgr, c.tail);

        let a2 = pick_addr();
        let (stop, join) = start_partition_server_stoppable(PS_ID, c.mgr_addr, a2);
        let router = PsRouter::new(c.mgr_addr, a2);
        let ps = served(&router, PART, b"k000").await;
        let bytes = ps
            .call(MSG_SPLIT_PART, partition_rpc::rkyv_encode(&SplitPartReq { part_id: PART, at_key: Some(b"k020".to_vec()), op_id: 0 }))
            .await
            .expect("split");
        let sr: SplitPartResp = partition_rpc::rkyv_decode(&bytes).expect("decode split");
        assert_eq!(sr.code, partition_rpc::CODE_OK, "split: {}", sr.message);
        let right = get_regions(mgr).await.regions.iter().map(|(id, _)| *id).find(|id| *id != PART).expect("right child");
        let ps = served(&router, PART, b"k000").await;
        let ps_right = served(&router, right, b"k020").await;

        // The left child's replay floor moves past the shared extent.
        ps_put(&ps, PART, b"k00after", b"gc").await;
        ps_flush(&ps, PART).await;
        let before = extent_info(mgr, tail).await;
        assert_eq!((before.refs, before.avali), (2, 0b111), "non-vacuity: shared by both children, every replica lit");

        // Rot the replica GC's first read of the extent goes to.
        let slot = first_replica_read(tail, 0, 3);
        let node = before.replicates[slot];
        let dir = &c.dirs[c.node_ids.iter().position(|id| *id == node).expect("the replica's node")];
        let dat = find_file(dir.path(), &format!("extent-{tail}.dat")).expect("replica .dat");
        let at = a_content_byte(&std::fs::read(&dat).expect("read .dat"), 5);
        flip(&dat, at);

        let left_log = get_regions(mgr).await.regions.iter().find(|(id, _)| *id == PART).expect("left region").1.log_stream;
        force_gc(&ps, PART, tail).await;
        assert!(reclaimed(mgr, left_log, tail).await, "GC never dropped the extent with a rotted replica");
        let isolated = poll_until_async(Duration::from_secs(30), Duration::from_millis(200), || async {
            extent_info(mgr, tail).await.avali == 0b111 & !(1u32 << slot)
        })
        .await;
        assert!(isolated, "the rotted replica was not isolated: avali {:#b}", extent_info(mgr, tail).await.avali);
        assert_eq!(extent_info(mgr, tail).await.refs, 1, "the right child still holds the extent");

        assert_keys(&ps, PART, 0..20).await;
        assert_keys(&ps_right, right, 20..KEYS).await;
        drop(ps_right);
        drop(ps);
        stop.shutdown();
        join.join().expect("join ps");
    });
}
