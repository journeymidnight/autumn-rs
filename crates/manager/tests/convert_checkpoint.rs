//! `autumn-convert checkpoint`: a partition whose checkpoint 0.4.x wrote
//! (envelope `ACK1`) does not open; converted, it opens with every value, and
//! a rerun changes nothing. Damaged bytes are refused and left as they are.

mod support;

use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use autumn_partition_server::checkpoint_convert::{
    append_converted_for_tests, append_torn_old_record_for_tests, convert_partition, downgrade_partition_for_tests,
    records_for_tests, Outcome,
};
use autumn_partition_server::PartitionServer;
use autumn_rpc::client::RpcClient;
use autumn_rpc::partition_rpc::{CHECKPOINT_KIND_FREEZE, CHECKPOINT_KIND_NORMAL, CODE_NOT_FOUND, CODE_OK};
use autumn_stream::{ConnPool, StreamClient};
use support::*;

const PART: u64 = 1461;
/// Two 0.4.x freeze records: a merge whose survivor has not opened since.
const MERGED: u64 = 1462;
/// Never checkpointed; its first 0.4.x checkpoint append was torn.
const TORN: u64 = 1464;
/// Current form, the head of its only checkpoint damaged on its only copy.
const ROTTED: u64 = 1465;
/// Current form, untouched: it opens whenever the server runs.
const CONTROL: u64 = 1466;
/// A conversion stopped between its append and its cut.
const STOPPED: u64 = 1467;
const KEYS: usize = 30;
/// (in 0.4.x's form, kind) of a record.
const OLD_NORMAL: (bool, u32) = (true, CHECKPOINT_KIND_NORMAL);
const OLD_FREEZE: (bool, u32) = (true, CHECKPOINT_KIND_FREEZE);
const CURRENT: (bool, u32) = (false, CHECKPOINT_KIND_NORMAL);

fn spawn_ps(mgr_addr: SocketAddr, ps_addr: SocketAddr, stop: Arc<AtomicBool>) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let ps = PartitionServer::connect_with_advertise_and_port(
                1,
                &mgr_addr.to_string(),
                Some(ps_addr.to_string()),
                ps_addr,
            )
            .await
            .expect("connect partition server");
            let _ = ps.sync_regions_once().await;
            let stop_fut = async move {
                while !stop.load(Ordering::Acquire) {
                    compio::time::sleep(Duration::from_millis(50)).await;
                }
            };
            ps.serve_until_shutdown(ps_addr, stop_fut).await.expect("serve_until_shutdown");
        });
    })
}

fn stop_ps(stop: &AtomicBool, join: std::thread::JoinHandle<()>) {
    stop.store(true, Ordering::Release);
    join.join().expect("PS thread panicked");
}

fn key(i: usize) -> String {
    format!("k{i:03}")
}

/// (in the old form, kind) of the last record of each non-empty meta extent.
async fn records(mgr_addr: SocketAddr, meta: u64) -> Vec<(bool, u32)> {
    let sc = StreamClient::connect(&mgr_addr.to_string(), "convert-probe".into(), 128 << 20, Rc::new(ConnPool::new()))
        .await
        .expect("stream client");
    records_for_tests(&sc, meta).await.expect("read meta")
}

/// The meta stream's extents.
async fn meta_extents(mgr_addr: SocketAddr, meta: u64) -> Vec<u64> {
    let sc = StreamClient::connect(&mgr_addr.to_string(), "convert-probe".into(), 128 << 20, Rc::new(ConnPool::new()))
        .await
        .expect("stream client");
    sc.get_stream_info(meta).await.expect("meta info").extent_ids
}

/// The `.dat` of `extent_id` under the extent node's data directory.
fn dat_file(root: &std::path::Path, extent_id: u64) -> std::path::PathBuf {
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

/// The partition answers a read at all (its key may be absent).
async fn serves(router: &PsRouter, part: u64, within: Duration) -> bool {
    poll_until_async(within, Duration::from_millis(200), || async move {
        match router.try_client_for(part).await {
            Ok(c) => try_ps_get(&c, part, b"t-probe").await.is_ok_and(|r| r.code == CODE_OK || r.code == CODE_NOT_FOUND),
            Err(_) => false,
        }
    })
    .await
}

async fn opens(router: &PsRouter, part: u64, key: &[u8], within: Duration) -> bool {
    poll_until_async(within, Duration::from_millis(200), || async move {
        match router.try_client_for(part).await {
            Ok(c) => try_ps_get(&c, part, key).await.is_ok_and(|r| r.code == CODE_OK),
            Err(_) => false,
        }
    })
    .await
}

#[test]
fn a_0_4_checkpoint_is_refused_until_converted() {
    let mgr_addr = pick_addr();
    let en_addr = pick_addr();
    start_manager(mgr_addr);
    let dir = tempfile::tempdir().expect("tempdir");
    start_extent_node(en_addr, dir.path().to_path_buf(), 1);
    let (meta, merged_meta, rotted_meta, stopped_meta) = compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("mgr");
        let _ = register_node(&mgr, &en_addr.to_string(), "uuid-convert-kind").await;
        let mut metas = Vec::new();
        for (part, start, end) in
            [(PART, &b""[..], &b"m"[..]), (MERGED, b"m", b"r"), (ROTTED, b"r", b"s"), (CONTROL, b"s", b"sm"), (STOPPED, b"sm", b"t")]
        {
            let (log, row, meta) = (create_stream(&mgr, 1).await, create_stream(&mgr, 1).await, create_stream(&mgr, 1).await);
            upsert_partition(&mgr, part, log, row, meta, start, end).await;
            metas.push(meta);
        }
        (metas[0], metas[1], metas[2], metas[4])
    });

    let ps_addr = pick_addr();
    let stop = Arc::new(AtomicBool::new(false));
    let join = spawn_ps(mgr_addr, ps_addr, stop.clone());
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let router = PsRouter::new(mgr_addr, ps_addr);
        for i in 0..KEYS {
            psr_put(&router, PART, key(i).as_bytes(), b"flushed").await;
        }
        psr_flush(&router, PART).await;
        psr_put(&router, MERGED, b"merged", b"m").await;
        psr_flush(&router, MERGED).await;
        psr_put(&router, ROTTED, b"r-rotted", b"r").await;
        psr_flush(&router, ROTTED).await;
        psr_put(&router, CONTROL, b"s-control", b"c").await;
        psr_flush(&router, CONTROL).await;
        psr_put(&router, STOPPED, b"st-stopped", b"s").await;
        psr_flush(&router, STOPPED).await;
        // In the log only: the converted cursor must still replay it.
        for i in 0..KEYS / 2 {
            psr_put(&router, PART, key(i).as_bytes(), b"logged").await;
        }
    });
    stop_ps(&stop, join);

    // A partition no PS has opened yet (a stop writes a checkpoint): all its
    // meta stream will hold is the start of a 0.4.x record.
    let torn_meta = compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("mgr");
        let (log, row, meta) = (create_stream(&mgr, 1).await, create_stream(&mgr, 1).await, create_stream(&mgr, 1).await);
        upsert_partition(&mgr, TORN, log, row, meta, b"t", b"\xff").await;
        meta
    });

    let mgr_ep = mgr_addr.to_string();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let pool = Rc::new(ConnPool::new());
        assert_eq!(records(mgr_addr, meta).await, vec![CURRENT], "non-vacuity: this build wrote the current form");
        downgrade_partition_for_tests(&mgr_ep, pool.clone(), PART, meta, true, CHECKPOINT_KIND_NORMAL).await.expect("downgrade");
        assert_eq!(records(mgr_addr, meta).await, vec![OLD_NORMAL], "the 0.4.x shape");
        downgrade_partition_for_tests(&mgr_ep, pool.clone(), MERGED, merged_meta, true, CHECKPOINT_KIND_FREEZE).await.expect("downgrade");
        downgrade_partition_for_tests(&mgr_ep, pool.clone(), MERGED, merged_meta, false, CHECKPOINT_KIND_FREEZE).await.expect("downgrade");
        assert_eq!(records(mgr_addr, merged_meta).await, vec![OLD_FREEZE, OLD_FREEZE], "a merge's two sources");
        append_torn_old_record_for_tests(&mgr_ep, pool.clone(), TORN, torn_meta).await.expect("torn append");
        downgrade_partition_for_tests(&mgr_ep, pool.clone(), STOPPED, stopped_meta, true, CHECKPOINT_KIND_NORMAL).await.expect("downgrade");
        append_converted_for_tests(&mgr_ep, pool.clone(), STOPPED, stopped_meta).await.expect("half a conversion");
        assert_eq!(records(mgr_addr, stopped_meta).await, vec![OLD_NORMAL, CURRENT], "stopped before its cut");
    });
    // ROTTED: the extent's first four bytes and its last record's CRC, which
    // no later record supersedes.
    let (rotted_file, rotted_orig, rotted_bytes) = compio::runtime::Runtime::new().unwrap().block_on(async {
        assert_eq!(records(mgr_addr, rotted_meta).await, vec![CURRENT]);
        let eid = *meta_extents(mgr_addr, rotted_meta).await.last().expect("meta extent");
        let file = dat_file(dir.path(), eid);
        let orig = std::fs::read(&file).expect("read meta .dat");
        let mut bytes = orig.clone();
        let n = bytes.len();
        assert!(n > 16 && &bytes[..4] == b"ACK2", "non-vacuity: a current-form record");
        for b in &mut bytes[..4] {
            *b ^= 0x5A;
        }
        bytes[n - 1] ^= 0x01;
        std::fs::write(&file, &bytes).expect("damage meta .dat");
        (file, orig, bytes)
    });

    // This build does not open 0.4.x's record; a torn one is no record.
    let ps_addr = pick_addr();
    let stop = Arc::new(AtomicBool::new(false));
    let join = spawn_ps(mgr_addr, ps_addr, stop.clone());
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let router = PsRouter::new(mgr_addr, ps_addr);
        assert!(opens(&router, CONTROL, b"s-control", Duration::from_secs(30)).await, "control: this server opens a current-form partition");
        assert!(serves(&router, TORN, Duration::from_secs(30)).await, "a torn first append is no checkpoint");
        assert!(!opens(&router, PART, key(0).as_bytes(), Duration::from_secs(5)).await, "a 0.4.x record must not open");
        assert!(!opens(&router, STOPPED, b"st-stopped", Duration::from_secs(2)).await, "a 0.4.x record before the current one must not open");
        assert!(!serves(&router, ROTTED, Duration::from_secs(2)).await, "a damaged checkpoint must not open");
    });
    stop_ps(&stop, join);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let pool = Rc::new(ConnPool::new());
        let dry = convert_partition(&mgr_ep, pool.clone(), PART, meta, 16 << 30, true).await.expect("dry run");
        assert_eq!(dry, Outcome::Converted);
        assert_eq!(records(mgr_addr, meta).await, vec![OLD_NORMAL], "a dry run writes nothing");
        let r = convert_partition(&mgr_ep, pool.clone(), PART, meta, 16 << 30, false).await.expect("convert");
        assert_eq!(r, Outcome::Converted);
        assert_eq!(records(mgr_addr, meta).await, vec![CURRENT]);
        let r = convert_partition(&mgr_ep, pool.clone(), PART, meta, 16 << 30, false).await.expect("rerun");
        assert_eq!(r, Outcome::Already);
        assert_eq!(records(mgr_addr, meta).await, vec![CURRENT]);

        // Two freeze records cannot become one record.
        let e = convert_partition(&mgr_ep, pool.clone(), MERGED, merged_meta, 16 << 30, false)
            .await
            .expect_err("a merge's two sources must be refused");
        assert!(format!("{e:#}").contains("2 freeze records"), "{e:#}");
        assert_eq!(records(mgr_addr, merged_meta).await, vec![OLD_FREEZE, OLD_FREEZE], "a refusal writes nothing");

        assert_eq!(convert_partition(&mgr_ep, pool.clone(), TORN, torn_meta, 16 << 30, false).await.expect("torn"), Outcome::Empty);

        // A run stopped before its cut: the rerun only cuts.
        assert_eq!(convert_partition(&mgr_ep, pool.clone(), STOPPED, stopped_meta, 16 << 30, true).await.expect("dry"), Outcome::Cut);
        assert_eq!(records(mgr_addr, stopped_meta).await, vec![OLD_NORMAL, CURRENT], "a dry run cuts nothing");
        assert_eq!(convert_partition(&mgr_ep, pool.clone(), STOPPED, stopped_meta, 16 << 30, false).await.expect("cut"), Outcome::Cut);
        assert_eq!(records(mgr_addr, stopped_meta).await, vec![CURRENT]);

        // Bytes that are a record in neither form: refused and left as they
        // are. Cutting them would delete ROTTED's tables.
        let before = meta_extents(mgr_addr, rotted_meta).await;
        for dry_run in [true, false] {
            let e = convert_partition(&mgr_ep, pool.clone(), ROTTED, rotted_meta, 16 << 30, dry_run)
                .await
                .expect_err("bytes in neither form must be refused");
            assert!(format!("{e:#}").contains("neither form"), "{e:#}");
        }
        assert_eq!(meta_extents(mgr_addr, rotted_meta).await, before, "a refusal cuts nothing");
        assert!(std::fs::read(&rotted_file).expect("read meta .dat") == rotted_bytes, "ROTTED's extent is byte for byte as it was");
    });

    let ps_addr = pick_addr();
    let stop = Arc::new(AtomicBool::new(false));
    let join = spawn_ps(mgr_addr, ps_addr, stop.clone());
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let router = PsRouter::new(mgr_addr, ps_addr);
        assert!(opens(&router, PART, key(0).as_bytes(), Duration::from_secs(30)).await, "the converted partition never opened");
        for i in 0..KEYS {
            let r = psr_get(&router, PART, key(i).as_bytes()).await;
            let want: &[u8] = if i < KEYS / 2 { b"logged" } else { b"flushed" };
            assert_eq!((r.code, r.value.as_slice()), (CODE_OK, want), "{}", key(i));
        }
        assert!(opens(&router, CONTROL, b"s-control", Duration::from_secs(30)).await, "control");
        assert!(opens(&router, STOPPED, b"st-stopped", Duration::from_secs(30)).await, "the partition whose run stopped before its cut");
        // ROTTED lost nothing: with its bytes back, this server's next
        // attempt opens it with its table.
        assert!(!serves(&router, ROTTED, Duration::from_secs(1)).await, "still damaged");
        std::fs::write(&rotted_file, &rotted_orig).expect("restore meta .dat");
        assert!(opens(&router, ROTTED, b"r-rotted", Duration::from_secs(60)).await, "ROTTED never opened once its bytes were back");
    });
    stop_ps(&stop, join);
}
