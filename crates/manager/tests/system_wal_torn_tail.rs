//! Damage in a log extent is judged by what the bytes are, on whatever copy
//! answers.
//!
//! - A crash can leave a replica ending in part of a record that was never
//!   acked: an append in flight when the node lost power (an extent node loads
//!   an extent's length from its file size, and opening the partition seals
//!   the log tail at the shortest replica). The partition opens with every
//!   acked write, also from that one replica; GC reclaims the extent, as
//!   replicas or converted to EC.
//! - A record whose length field is damaged is read by its payload header's
//!   lengths: one replica is enough.
//! - A whole record that fails its CRC is damage, even as the last record: one
//!   replica alone does not open the partition, and another replica heals it.

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::{
    self, rkyv_decode, rkyv_encode, CreateStreamReq, CreateStreamResp, ExtentInfoReq, ExtentInfoResp,
    ForceEcConvertReq, ForceEcConvertResp, ListNodeStatesReq, ListNodeStatesResp, StreamInfoReq, StreamInfoResp,
    MSG_CREATE_STREAM, MSG_EXTENT_INFO, MSG_FORCE_EC_CONVERT, MSG_LIST_NODE_STATES, MSG_STREAM_INFO,
    NODE_AUTO_STATE_ONLINE,
};
use autumn_rpc::partition_rpc::{self, CODE_OK};
use autumn_stream::{ExtentNode, ExtentNodeConfig};

use support::*;

const PART: u64 = 1701;
const PS_ID: u64 = 171;
const KEYS: u32 = 40;

#[test]
fn child_ps() {
    child_ps_main();
}

async fn stream_extents(mgr: &RpcClient, stream_id: u64) -> Vec<u64> {
    let resp = mgr
        .call(MSG_STREAM_INFO, manager_rpc::rkyv_encode(&StreamInfoReq { stream_ids: vec![stream_id] }))
        .await
        .expect("stream_info rpc");
    let resp: StreamInfoResp = manager_rpc::rkyv_decode(&resp).expect("decode StreamInfoResp");
    assert_eq!(resp.code, manager_rpc::CODE_OK, "stream_info: {}", resp.message);
    resp.streams.into_iter().find(|(id, _)| *id == stream_id).expect("stream in response").1.extent_ids
}

/// `extent-<id>.dat` under an extent node's data dir (hashed subdirs).
fn dat_file(dir: &Path, extent: u64) -> PathBuf {
    let name = format!("extent-{extent}.dat");
    for sub in std::fs::read_dir(dir).expect("read_dir") {
        let p = sub.expect("dir entry").path().join(&name);
        if p.is_file() {
            return p;
        }
    }
    panic!("{name} not under {dir:?}");
}

/// End offsets of the WAL records in `dat` (V1: sentinel, u32 length, payload,
/// crc); every record must be complete.
fn record_ends(dat: &[u8]) -> Vec<usize> {
    let mut ends = Vec::new();
    let mut at = 0usize;
    while at < dat.len() {
        assert!(at + 9 <= dat.len() && dat[at] == 0xff, "record at {at} is not a V1 record");
        let len = u32::from_le_bytes(dat[at + 1..at + 5].try_into().unwrap()) as usize;
        at += 9 + len;
        assert!(at <= dat.len(), "the last record is incomplete");
        ends.push(at);
    }
    ends
}

/// An extent node that can be stopped and started again over the same data
/// dir and port.
struct En {
    dir: PathBuf,
    disk_id: u64,
    tag: String,
    addr: SocketAddr,
    stop: ShutdownFlag,
    thread: Option<std::thread::JoinHandle<()>>,
}

fn spawn_en(dir: PathBuf, disk_id: u64, addr: SocketAddr, mgr_addr: SocketAddr) -> (ShutdownFlag, std::thread::JoinHandle<()>) {
    let flag = ShutdownFlag::new();
    let flag_thread = flag.clone();
    let handle = std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let cfg = ExtentNodeConfig::new(dir, disk_id).with_manager_endpoint(mgr_addr.to_string());
            let n = ExtentNode::new(cfg).await.expect("extent node");
            compio::runtime::spawn(async move {
                if let Err(e) = n.serve(addr).await {
                    eprintln!("EN serve({addr}) exited: {e}");
                }
            })
            .detach();
            while !flag_thread.is_shutdown() {
                compio::time::sleep(Duration::from_millis(50)).await;
            }
        });
    });
    wait_accepting(addr, "extent node");
    (flag, handle)
}

impl En {
    fn start(dir: PathBuf, disk_id: u64, tag: &str, mgr_addr: SocketAddr) -> En {
        let addr = pick_addr();
        let (stop, thread) = spawn_en(dir.clone(), disk_id, addr, mgr_addr);
        En { dir, disk_id, tag: tag.to_string(), addr, stop, thread: Some(thread) }
    }

    async fn register(&self, mgr: &RpcClient) {
        let r = register_node_with_uuid(
            mgr,
            &self.addr.to_string(),
            &format!("torn-disk-{}", self.tag),
            &format!("torn-node-{}", self.tag),
        )
        .await;
        assert_eq!(r.code, CODE_OK, "register {}: {}", self.addr, r.message);
    }

    async fn online(&self, mgr: &RpcClient) {
        let address = self.addr.to_string();
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(bytes) = mgr.call(MSG_LIST_NODE_STATES, rkyv_encode(&ListNodeStatesReq {})).await {
                if let Ok(r) = rkyv_decode::<ListNodeStatesResp>(&bytes) {
                    if r.nodes.iter().any(|n| n.address == address && n.auto_state == NODE_AUTO_STATE_ONLINE) {
                        return;
                    }
                }
            }
            assert!(std::time::Instant::now() < deadline, "{address} never came back Online");
            compio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    fn stop(&mut self) {
        self.stop.shutdown();
        self.thread.take().expect("running").join().expect("join EN");
    }

    async fn restart(&mut self, mgr: &RpcClient, mgr_addr: SocketAddr) {
        let (stop, thread) = spawn_en(self.dir.clone(), self.disk_id, self.addr, mgr_addr);
        self.stop = stop;
        self.thread = Some(thread);
        self.online(mgr).await;
    }
}

#[test]
fn a_torn_record_on_the_shortest_log_replica_does_not_stop_the_open() {
    torn_tail_case(false);
}

/// The same extent converted to EC before GC scans it: the torn tail is in
/// the shards.
#[test]
fn a_torn_log_extent_converted_to_ec_is_reclaimed() {
    torn_tail_case(true);
}

async fn ec_converted(mgr: &RpcClient, extent_id: u64) -> bool {
    let resp = mgr.call(MSG_EXTENT_INFO, rkyv_encode(&ExtentInfoReq { extent_id })).await.expect("extent_info");
    let r: ExtentInfoResp = rkyv_decode(&resp).expect("decode extent_info");
    r.extent.expect("extent present").ec_converted
}

fn torn_tail_case(log_ec: bool) {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let dirs: Vec<tempfile::TempDir> = (0..3).map(|_| tempfile::tempdir().expect("en tmpdir")).collect();
    let mut ens: Vec<En> = dirs
        .iter()
        .enumerate()
        .map(|(i, d)| En::start(d.path().to_path_buf(), PART + i as u64, &i.to_string(), mgr_addr))
        .collect();

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, log, tail) = seed(mgr_addr, &mut ens, log_ec).await;
        // The shortest replica keeps half of a record past the acked ones,
        // the others all of it.
        for (i, d) in dirs.iter().enumerate() {
            let path = dat_file(d.path(), tail);
            let bytes = std::fs::read(&path).expect("read tail .dat");
            let ends = record_ends(&bytes);
            assert!(ends.len() >= 2, "non-vacuity: the acked puts are in the tail ({} records)", ends.len());
            let last = &bytes[ends[ends.len() - 2]..];
            let extra = if i == 0 { &last[..last.len() / 2] } else { last };
            let mut f = std::fs::OpenOptions::new().append(true).open(&path).expect("open tail .dat");
            std::io::Write::write_all(&mut f, extra).expect("append");
            f.sync_all().expect("sync");
        }
        for en in ens.iter_mut() {
            en.restart(&mgr, mgr_addr).await;
        }

        // A same-id PS takes the partition over; its first region sync opens
        // the partition, and a PS whose open fails never serves it.
        let ps2_addr = pick_addr();
        let (stop2, join2) = start_partition_server_stoppable(PS_ID, mgr_addr, ps2_addr);
        let ps2 = served(ps2_addr, Duration::from_secs(40)).await.expect("the partition never opened past the torn record");
        assert_keys(&ps2, false).await;

        // Move the replay cursor past the torn extent, then collect it.
        ps_put(&ps2, PART, b"after", b"gc").await;
        ps_flush(&ps2, PART).await;
        assert!(stream_extents(&mgr, log).await.contains(&tail), "non-vacuity: the torn extent is still there");
        if log_ec {
            // Accepted once the partition's replay floor is past the extent.
            let accepted = poll_until_async(Duration::from_secs(60), Duration::from_millis(500), || async {
                let resp = mgr
                    .call(MSG_FORCE_EC_CONVERT, rkyv_encode(&ForceEcConvertReq { extent_id: tail }))
                    .await
                    .expect("force_ec");
                rkyv_decode::<ForceEcConvertResp>(&resp).expect("decode force_ec").code == manager_rpc::CODE_OK
            })
            .await;
            assert!(accepted, "the flushed torn extent was never accepted for conversion");
            let converted =
                poll_until_async(Duration::from_secs(60), Duration::from_millis(200), || ec_converted(&mgr, tail)).await;
            assert!(converted, "the torn extent never converted");
        }
        force_gc(&ps2, tail).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while stream_extents(&mgr, log).await.contains(&tail) {
            assert!(std::time::Instant::now() < deadline, "GC never reclaimed the torn extent");
            compio::time::sleep(Duration::from_millis(200)).await;
        }
        assert_keys(&ps2, true).await;
        drop(ps2);
        stop2.shutdown();
        join2.join().expect("join ps2");

        let ps3_addr = pick_addr();
        let (stop3, join3) = start_partition_server_stoppable(PS_ID, mgr_addr, ps3_addr);
        let ps3 = served(ps3_addr, Duration::from_secs(40)).await.expect("the partition never reopened after GC");
        assert_keys(&ps3, true).await;
        drop(ps3);
        stop3.shutdown();
        join3.join().expect("join ps3");
        for en in ens.iter_mut() {
            en.stop();
        }
    });
}

/// Three extent nodes, a partition with KEYS acked puts in its log tail, the
/// partition server killed and every extent node stopped.
async fn seed(mgr_addr: SocketAddr, ens: &mut [En], log_ec: bool) -> (std::rc::Rc<RpcClient>, u64, u64) {
    let mgr = RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("connect mgr");
    for en in ens.iter() {
        en.register(&mgr).await;
    }
    let log = if log_ec {
        // Three replicas while open, EC 2+1 once converted.
        let req = CreateStreamReq { replicates: 3, ec_data_shard: 2, ec_parity_shard: 1 };
        let resp = mgr.call(MSG_CREATE_STREAM, rkyv_encode(&req)).await.expect("create stream");
        let created: CreateStreamResp = rkyv_decode(&resp).expect("decode create_stream");
        assert_eq!(created.code, manager_rpc::CODE_OK, "create_stream: {}", created.message);
        created.stream.expect("stream").stream_id
    } else {
        create_stream(&mgr, 3).await
    };
    let (row, meta) = (create_stream(&mgr, 3).await, create_stream(&mgr, 3).await);
    upsert_partition(&mgr, PART, log, row, meta, b"", b"\xff").await;

    let ps1_addr = pick_addr();
    let mut ps1 = ChildPs::spawn(PS_ID, mgr_addr, ps1_addr, ChildFailpoints::default());
    let ps = RpcClient::connect(ps1_addr).await.expect("connect ps1");
    for i in 0..KEYS {
        ps_put(&ps, PART, format!("k{i:03}").as_bytes(), format!("v{i}").as_bytes()).await;
    }
    let tail = *stream_extents(&mgr, log).await.last().expect("log tail");
    drop(ps);
    ps1.kill();
    for en in ens.iter_mut() {
        en.stop();
    }
    (mgr, log, tail)
}

/// What the partition does while replica 0 is the only one back.
enum Alone {
    /// Opens with every acked key.
    Serves,
    /// Does not open: the damage needs another copy, or an operator.
    Refuses,
}

/// Only replica 0's node comes back at first, its log tail damaged by
/// `damage(bytes, record ends)`. Once the other two nodes are back the
/// partition serves every acked key.
fn sole_copy_case(alone: Alone, damage: impl FnOnce(&mut Vec<u8>, &[usize])) {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let dirs: Vec<tempfile::TempDir> = (0..3).map(|_| tempfile::tempdir().expect("en tmpdir")).collect();
    let mut ens: Vec<En> = dirs
        .iter()
        .enumerate()
        .map(|(i, d)| En::start(d.path().to_path_buf(), PART + i as u64, &i.to_string(), mgr_addr))
        .collect();

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _log, tail) = seed(mgr_addr, &mut ens, false).await;
        let path = dat_file(dirs[0].path(), tail);
        let mut bytes = std::fs::read(&path).expect("read tail .dat");
        let ends = record_ends(&bytes);
        assert!(ends.len() >= 4, "non-vacuity: the acked puts are in the tail ({} records)", ends.len());
        damage(&mut bytes, &ends);
        std::fs::write(&path, &bytes).expect("write tail .dat");
        ens[0].restart(&mgr, mgr_addr).await;

        let ps2_addr = pick_addr();
        spawn_partition_server(PS_ID, mgr_addr, ps2_addr);
        let first = served(ps2_addr, Duration::from_secs(15)).await;
        match alone {
            Alone::Serves => {
                let ps2 = first.expect("the partition did not open from the one replica");
                assert_keys(&ps2, false).await;
            }
            Alone::Refuses => assert!(first.is_none(), "the partition opened from a damaged sole replica"),
        }
        for en in ens[1..].iter_mut() {
            en.restart(&mgr, mgr_addr).await;
        }
        let ps2 = served(ps2_addr, Duration::from_secs(120)).await.expect("the partition never opened with all three replicas back");
        assert_keys(&ps2, false).await;
    });
}

/// A record in the middle whose length field rotted to run past the end, the
/// acked records after it intact.
#[test]
fn a_sole_replica_with_a_rotted_length_serves_every_acked_record() {
    sole_copy_case(Alone::Serves, |bytes, ends| {
        let at = ends[ends.len() / 2 - 1];
        assert_eq!(bytes[at], 0xff, "a record starts here");
        bytes[at + 4] |= 0x40;
    });
}

/// The one replica ends in half a record nobody was acked for.
#[test]
fn a_sole_replica_with_a_torn_tail_serves_every_acked_record() {
    sole_copy_case(Alone::Serves, |bytes, ends| {
        let last = bytes[ends[ends.len() - 2]..].to_vec();
        bytes.extend_from_slice(&last[..last.len() / 2]);
    });
}

/// The last acked record, whole, with one content bit flipped: not a torn
/// tail. It is not dropped; the other replicas hold it.
#[test]
fn a_sole_replica_with_a_rotted_last_record_waits_for_another() {
    sole_copy_case(Alone::Refuses, |bytes, ends| {
        let at = ends[ends.len() - 2];
        assert_eq!(bytes[at], 0xff, "a record starts here");
        let last = bytes.len() - 5;
        bytes[last] ^= 0x01;
    });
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

async fn assert_keys(ps: &RpcClient, after: bool) {
    for i in 0..KEYS {
        let g = ps_get(ps, PART, format!("k{i:03}").as_bytes()).await;
        assert_eq!(g.code, partition_rpc::CODE_OK, "k{i:03}: {}", g.message);
        assert_eq!(g.value, format!("v{i}").into_bytes(), "k{i:03} reads other bytes");
    }
    if after {
        let g = ps_get(ps, PART, b"after").await;
        assert_eq!((g.code, g.value.as_slice()), (partition_rpc::CODE_OK, &b"gc"[..]), "after: {}", g.message);
    }
}

async fn force_gc(ps: &RpcClient, extent: u64) {
    let resp = ps
        .call(
            partition_rpc::MSG_MAINTENANCE,
            partition_rpc::rkyv_encode(&partition_rpc::MaintenanceReq {
                part_id: PART,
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
