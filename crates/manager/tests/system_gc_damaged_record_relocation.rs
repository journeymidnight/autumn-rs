//! GC relocates live large values correctly after reading a damaged record
//! from another replica.
//!
//! The scan runs in 512-byte chunks, so every 8 KiB record spans many reads
//! and the damaged one sits behind a carry: after the heal, GC goes on over
//! the other replica's bytes at a non-zero offset. A wrong offset there would
//! judge a live value dead and the punch would free it. The extent is not
//! shared, so the punch deletes it and every value must read back from where
//! GC moved it.
//!
//! This binary is its own test target: it overrides a process-wide PS
//! parameter.

mod support;

use std::path::{Path, PathBuf};
use std::time::Duration;

use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;
use autumn_rpc::partition_rpc;
use autumn_rpc::version_hello::Role;

use support::*;

const PART: u64 = 1951;
const PS_ID: u64 = 195;
const KEYS: u8 = 6;
const GC_CHUNK: u32 = 512;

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

/// Start and payload length of the record `skip` records into `dat`.
fn record_at(dat: &[u8], skip: usize) -> (usize, usize) {
    let mut at = 0usize;
    for _ in 0..skip {
        assert_eq!(dat[at], 0xff, "a record starts at {at}");
        at += 9 + u32::from_le_bytes(dat[at + 1..at + 5].try_into().unwrap()) as usize;
    }
    assert_eq!(dat[at], 0xff, "a record starts at {at}");
    (at, u32::from_le_bytes(dat[at + 1..at + 5].try_into().unwrap()) as usize)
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

fn value(i: u8) -> Vec<u8> {
    vec![b'A' + i; 8 * 1024]
}

#[test]
fn gc_relocates_live_values_after_reading_a_damaged_record_from_another_replica() {
    autumn_partition_server::params().gc_read_chunk_bytes.set(GC_CHUNK);

    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let mut dirs = Vec::new();
    let mut addrs = Vec::new();
    for i in 0..3 {
        let addr = pick_addr();
        let dir = tempfile::tempdir().unwrap();
        let disk = format_node(mgr_addr, addr, &format!("gc-reloc-{i}"));
        start_extent_node_with_manager(addr, dir.path().to_path_buf(), disk, mgr_addr);
        dirs.push(dir);
        addrs.push(addr);
    }
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect_as(mgr_addr, Role::Admin, None).await.expect("mgr");
        let mut node_ids = Vec::new();
        for (i, addr) in addrs.iter().enumerate() {
            node_ids.push(register_node(&mgr, &addr.to_string(), &format!("gc-reloc-{i}")).await.node_id);
        }
        let (log, row, meta) = (create_stream(&mgr, 3).await, create_stream(&mgr, 3).await, create_stream(&mgr, 3).await);
        upsert_partition(&mgr, PART, log, row, meta, b"", b"\xff").await;
        let ps_addr = pick_addr();
        let (stop, join) = start_partition_server_stoppable(PS_ID, mgr_addr, ps_addr);
        let ps = RpcClient::connect(ps_addr).await.expect("connect ps");

        // Live large values, all in one log extent.
        for i in 0..KEYS {
            ps_put(&ps, PART, format!("big-{i}").as_bytes(), &value(i)).await;
        }
        ps_flush(&ps, PART).await;
        let e0 = *stream_extents(&mgr, log).await.last().expect("log tail");

        // Seal it and move the replay floor past it.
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
        let ex = extent_info(&mgr, e0).await;
        assert_eq!((ex.refs, ex.avali), (1, 0b111), "non-vacuity: not shared, every replica lit");

        // One content bit of the fourth value, flipped on the replica that
        // serves the GC chunk holding it. The record starts 3 values in, far
        // past the first chunk.
        let any = find_file(dirs[0].path(), &format!("extent-{e0}.dat")).expect("replica .dat");
        let (start, len) = record_at(&std::fs::read(&any).expect("read .dat"), 3);
        assert!(len > 8 * 1024 && start > GC_CHUNK as usize, "non-vacuity: a large record behind a carry ({start}, {len})");
        let at = start + 5 + len - 1;
        let chunk = (at as u64 / GC_CHUNK as u64) * GC_CHUNK as u64;
        let node = ex.replicates[first_replica_read(e0, chunk, 3)];
        let dir = &dirs[node_ids.iter().position(|id| *id == node).expect("the replica's node")];
        let dat = find_file(dir.path(), &format!("extent-{e0}.dat")).expect("replica .dat");
        let mut bytes = std::fs::read(&dat).expect("read .dat");
        bytes[at] ^= 0x01;
        std::fs::write(&dat, &bytes).expect("write .dat");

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
        let reclaimed = poll_until_async(Duration::from_secs(60), Duration::from_millis(200), || async {
            !stream_extents(&mgr, log).await.contains(&e0)
        })
        .await;
        assert!(reclaimed, "GC never reclaimed the extent with a rotted replica");

        // Once every replica's file is deleted, a value can only be read
        // from where GC moved it.
        let name = format!("extent-{e0}.dat");
        let deleted = poll_until_async(Duration::from_secs(60), Duration::from_millis(200), || async {
            dirs.iter().all(|d| find_file(d.path(), &name).is_none())
        })
        .await;
        assert!(deleted, "the freed extent's files were never deleted");
        for i in 0..KEYS {
            let g = ps_get(&ps, PART, format!("big-{i}").as_bytes()).await;
            assert_eq!(g.code, partition_rpc::CODE_OK, "big-{i}: {}", g.message);
            assert!(g.value == value(i), "big-{i} reads other bytes after the relocation");
        }
        drop(ps);
        stop.shutdown();
        join.join().expect("join ps");
    });
}
