//! An unreadable log record that is cut by the replay's read window. Its
//! sentinel is damaged on every replica, so the decoder calls it damage before
//! the record is whole; the replay reads on until the record's end can be
//! told, and only then reports it — with its length, so it can be confirmed.
//!
//! This binary is its own test target: it overrides a process-wide PS
//! parameter.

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

const PART: u64 = 2201;
const PS_ID: u64 = 221;
const KEYS: u8 = 8;
const CHUNK: u64 = 1024 * 1024;
const VALUE: usize = 300 * 1024;

#[test]
fn child_ps() {
    child_ps_main();
}

fn value(i: u8) -> Vec<u8> {
    vec![b'a' + i; VALUE]
}

fn find_file(dir: &Path, name: &str) -> Option<PathBuf> {
    std::fs::read_dir(dir).expect("read_dir").map(|sub| sub.expect("dir entry").path().join(name)).find(|p| p.is_file())
}

/// (start, whole length) of every record in `dat`.
fn records(dat: &[u8]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut at = 0usize;
    while at < dat.len() {
        assert_eq!(dat[at], 0xff, "a record starts at {at}");
        let total = 9 + u32::from_le_bytes(dat[at + 1..at + 5].try_into().unwrap()) as usize;
        out.push((at, total));
        at += total;
    }
    out
}

async fn list(mgr: &RpcClient) -> WalDamageListResp {
    let resp = mgr.call(MSG_WAL_DAMAGE_LIST, rkyv_encode(&WalDamageListReq { part_id: PART })).await.expect("wal damage list");
    let r: WalDamageListResp = rkyv_decode(&resp).expect("decode list");
    assert_eq!(r.code, CODE_OK, "list: {}", r.message);
    r
}

#[test]
fn a_damaged_record_cut_by_the_read_window_is_reported_with_its_length() {
    autumn_partition_server::params().replay_chunk_bytes.set(CHUNK);

    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let mut dirs = Vec::new();
    let mut addrs = Vec::new();
    for i in 0..3 {
        let addr = pick_addr();
        let dir = tempfile::tempdir().unwrap();
        let disk = format_node(mgr_addr, addr, &format!("wal-drop-chunk-{i}"));
        start_extent_node_with_manager(addr, dir.path().to_path_buf(), disk, mgr_addr);
        dirs.push(dir);
        addrs.push(addr);
    }
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect_as(mgr_addr, Role::Admin, None).await.expect("mgr");
        for (i, addr) in addrs.iter().enumerate() {
            register_node(&mgr, &addr.to_string(), &format!("wal-drop-chunk-{i}")).await;
        }
        let (log, row, meta) = (create_stream(&mgr, 3).await, create_stream(&mgr, 3).await, create_stream(&mgr, 3).await);
        upsert_partition(&mgr, PART, log, row, meta, b"", b"\xff").await;

        // Acked 300 KiB values, never flushed; the partition server killed.
        let a1 = pick_addr();
        let mut ps1 = ChildPs::spawn(PS_ID, mgr_addr, a1, ChildFailpoints::default());
        let ps = RpcClient::connect(a1).await.expect("connect ps1");
        for i in 0..KEYS {
            ps_put(&ps, PART, format!("big-{i}").as_bytes(), &value(i)).await;
        }
        let resp = mgr.call(MSG_STREAM_INFO, rkyv_encode(&StreamInfoReq { stream_ids: vec![log] })).await.expect("stream_info");
        let info: StreamInfoResp = rkyv_decode(&resp).expect("decode stream_info");
        let tail = *info.streams[0].1.extent_ids.last().expect("log tail");
        drop(ps);
        ps1.kill();

        // The record that crosses the first read window's end: its first byte
        // is no longer the sentinel, on every replica.
        let name = format!("extent-{tail}.dat");
        let layout = records(&std::fs::read(find_file(dirs[0].path(), &name).expect("replica .dat")).expect("read .dat"));
        let (cut, &(start, total)) = layout
            .iter()
            .enumerate()
            .find(|(_, (s, t))| (*s as u64) < CHUNK && (*s + *t) as u64 > CHUNK)
            .expect("non-vacuity: a record crosses the first window's end");
        for d in &dirs {
            let path = find_file(d.path(), &name).expect("replica .dat");
            let mut bytes = std::fs::read(&path).expect("read .dat");
            bytes[start] = 0x7f;
            std::fs::write(&path, &bytes).expect("write .dat");
        }

        let ps_addr = pick_addr();
        start_ps(mgr_addr, ps_addr);
        let found = poll_until_async(Duration::from_secs(60), Duration::from_millis(300), || async {
            !list(&mgr).await.reported.is_empty()
        })
        .await;
        assert!(found, "the partition never reported the unreadable record");
        let d = list(&mgr).await.reported.remove(0);
        assert_eq!((d.extent_id, d.offset, d.len), (tail, start as u64, total as u64), "its end was found past the window");

        let req = WalDropRecordReq { part_id: PART, extent_id: tail, offset: d.offset, len: d.len, by: "alice".into(), op: WAL_DROP_CONFIRM };
        let resp = mgr.call(MSG_WAL_DROP_RECORD, rkyv_encode(&req)).await.expect("wal drop record");
        let r: WalDropRecordResp = rkyv_decode(&resp).expect("decode drop");
        assert_eq!(r.code, CODE_OK, "confirm: {}", r.message);

        let served = poll_until_async(Duration::from_secs(60), Duration::from_millis(300), || async move {
            let Ok(ps) = RpcClient::connect(ps_addr).await else {
                return false;
            };
            matches!(try_ps_get(&ps, PART, b"big-0").await, Ok(g) if g.code == partition_rpc::CODE_OK)
        })
        .await;
        assert!(served, "the partition never opened after the confirmation");
        let ps = RpcClient::connect(ps_addr).await.expect("connect ps");
        for i in 0..KEYS {
            let key = format!("big-{i}");
            if i as usize == cut {
                let g = try_ps_get(&ps, PART, key.as_bytes()).await;
                assert!(!matches!(&g, Ok(g) if g.code == partition_rpc::CODE_OK), "{key} was dropped, yet it reads");
                continue;
            }
            let g = ps_get(&ps, PART, key.as_bytes()).await;
            assert_eq!(g.code, partition_rpc::CODE_OK, "{key}: {}", g.message);
            assert!(g.value == value(i), "{key} reads other bytes");
        }
    });
}

/// A partition server that is not waited for: its partition may never open.
fn start_ps(mgr_addr: SocketAddr, ps_addr: SocketAddr) {
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let ps = PartitionServer::connect_with_advertise_and_port(PS_ID, &mgr_addr.to_string(), Some(ps_addr.to_string()), ps_addr)
                .await
                .expect("connect partition server");
            if let Err(e) = ps.sync_regions_once().await {
                eprintln!("first region sync: {e:#}");
            }
            if let Err(e) = ps.serve(ps_addr).await {
                eprintln!("partition server serve: {e:#}");
            }
        });
    });
}
