//! `autumn-convert checkpoint`: a partition whose checkpoint was written
//! before 0.4.0 (no CRC; before 0.3.0 no kind either) does not open;
//! converted, it opens with every value, and a rerun changes nothing.

mod support;

use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use autumn_partition_server::checkpoint_convert::{
    append_torn_old_record_for_tests, convert_partition, downgrade_partition_for_tests, records_for_tests, Outcome,
};
use autumn_partition_server::PartitionServer;
use autumn_rpc::client::RpcClient;
use autumn_rpc::partition_rpc::{CHECKPOINT_KIND_NORMAL, CODE_NOT_FOUND, CODE_OK};
use autumn_stream::{ConnPool, StreamClient};
use support::*;

const PART: u64 = 1461;
/// Two kind-0 records of its own (a deferred cut).
const PAIRED: u64 = 1462;
/// A 0.3.x record: a kind, no CRC.
const KINDED: u64 = 1463;
/// Never checkpointed; its first old-form checkpoint append was torn.
const TORN: u64 = 1464;
/// Current form, the head of its only checkpoint damaged on its only copy.
const ROTTED: u64 = 1465;
/// Current form, untouched: it opens whenever the server runs.
const CONTROL: u64 = 1466;
const KEYS: usize = 30;
/// (in the old form, kind) of a record.
const OLD_NO_KIND: (bool, u32) = (true, 0);
const OLD_NORMAL: (bool, u32) = (true, CHECKPOINT_KIND_NORMAL);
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
fn an_old_form_checkpoint_is_refused_until_converted() {
    let mgr_addr = pick_addr();
    let en_addr = pick_addr();
    start_manager(mgr_addr);
    let dir = tempfile::tempdir().expect("tempdir");
    start_extent_node(en_addr, dir.path().to_path_buf(), 1);
    let (meta, paired_meta, kinded_meta, rotted_meta) = compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("mgr");
        let _ = register_node(&mgr, &en_addr.to_string(), "uuid-convert-kind").await;
        let (log, row, meta) = (create_stream(&mgr, 1).await, create_stream(&mgr, 1).await, create_stream(&mgr, 1).await);
        upsert_partition(&mgr, PART, log, row, meta, b"", b"m").await;
        let (log2, row2, meta2) = (create_stream(&mgr, 1).await, create_stream(&mgr, 1).await, create_stream(&mgr, 1).await);
        upsert_partition(&mgr, PAIRED, log2, row2, meta2, b"m", b"q").await;
        let (log3, row3, meta3) = (create_stream(&mgr, 1).await, create_stream(&mgr, 1).await, create_stream(&mgr, 1).await);
        upsert_partition(&mgr, KINDED, log3, row3, meta3, b"q", b"r").await;
        let (log4, row4, meta4) = (create_stream(&mgr, 1).await, create_stream(&mgr, 1).await, create_stream(&mgr, 1).await);
        upsert_partition(&mgr, ROTTED, log4, row4, meta4, b"r", b"s").await;
        let (log5, row5, meta5) = (create_stream(&mgr, 1).await, create_stream(&mgr, 1).await, create_stream(&mgr, 1).await);
        upsert_partition(&mgr, CONTROL, log5, row5, meta5, b"s", b"t").await;
        (meta, meta2, meta3, meta4)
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
        psr_put(&router, PAIRED, b"paired", b"p").await;
        psr_flush(&router, PAIRED).await;
        psr_put(&router, KINDED, b"q-kinded", b"k").await;
        psr_flush(&router, KINDED).await;
        psr_put(&router, ROTTED, b"r-rotted", b"r").await;
        psr_flush(&router, ROTTED).await;
        psr_put(&router, CONTROL, b"s-control", b"c").await;
        psr_flush(&router, CONTROL).await;
        // In the log only: the converted cursor must still replay it.
        for i in 0..KEYS / 2 {
            psr_put(&router, PART, key(i).as_bytes(), b"logged").await;
        }
    });
    stop_ps(&stop, join);

    // A partition no PS has opened yet (a stop writes a checkpoint): all its
    // meta stream will hold is the start of an old-form record.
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
        downgrade_partition_for_tests(&mgr_ep, pool.clone(), PART, meta, true, false).await.expect("downgrade");
        assert_eq!(records(mgr_addr, meta).await, vec![OLD_NO_KIND], "the pre-0.3.0 shape");
        downgrade_partition_for_tests(&mgr_ep, pool.clone(), PAIRED, paired_meta, true, false).await.expect("downgrade");
        downgrade_partition_for_tests(&mgr_ep, pool.clone(), PAIRED, paired_meta, false, false).await.expect("downgrade");
        assert_eq!(records(mgr_addr, paired_meta).await, vec![OLD_NO_KIND, OLD_NO_KIND], "a deferred cut's pair");
        downgrade_partition_for_tests(&mgr_ep, pool.clone(), KINDED, kinded_meta, true, true).await.expect("downgrade");
        assert_eq!(records(mgr_addr, kinded_meta).await, vec![OLD_NORMAL], "the 0.3.x shape");
        append_torn_old_record_for_tests(&mgr_ep, pool.clone(), TORN, torn_meta).await.expect("torn append");
    });
    // ROTTED: the extent's first four bytes and its last record's CRC, which
    // no later record supersedes. Read as the old form, those bytes are a
    // torn first append.
    let (rotted_file, rotted_orig, rotted_bytes) = compio::runtime::Runtime::new().unwrap().block_on(async {
        assert_eq!(records(mgr_addr, rotted_meta).await, vec![CURRENT]);
        let eid = *meta_extents(mgr_addr, rotted_meta).await.last().expect("meta extent");
        let file = dat_file(dir.path(), eid);
        let orig = std::fs::read(&file).expect("read meta .dat");
        let mut bytes = orig.clone();
        let n = bytes.len();
        assert!(n > 16 && &bytes[..4] == b"ACK1", "non-vacuity: a current-form record");
        for b in &mut bytes[..4] {
            *b ^= 0x5A;
        }
        bytes[n - 1] ^= 0x01;
        std::fs::write(&file, &bytes).expect("damage meta .dat");
        (file, orig, bytes)
    });

    // This build does not open it.
    let ps_addr = pick_addr();
    let stop = Arc::new(AtomicBool::new(false));
    let join = spawn_ps(mgr_addr, ps_addr, stop.clone());
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let router = PsRouter::new(mgr_addr, ps_addr);
        assert!(opens(&router, CONTROL, b"s-control", Duration::from_secs(30)).await, "control: this server opens a current-form partition");
        assert!(!opens(&router, PART, key(0).as_bytes(), Duration::from_secs(5)).await, "a record with no kind must not open");
        assert!(!serves(&router, ROTTED, Duration::from_secs(2)).await, "a damaged checkpoint must not open");
        assert!(!opens(&router, KINDED, b"q-kinded", Duration::from_secs(2)).await, "a record with no CRC must not open");
    });
    stop_ps(&stop, join);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let pool = Rc::new(ConnPool::new());
        let dry = convert_partition(&mgr_ep, pool.clone(), PART, meta, 16 << 30, true, false).await.expect("dry run");
        assert_eq!(dry, Outcome::Converted);
        assert_eq!(records(mgr_addr, meta).await, vec![OLD_NO_KIND], "a dry run writes nothing");
        let r = convert_partition(&mgr_ep, pool.clone(), PART, meta, 16 << 30, false, false).await.expect("convert");
        assert_eq!(r, Outcome::Converted);
        assert_eq!(records(mgr_addr, meta).await, vec![CURRENT]);
        let r = convert_partition(&mgr_ep, pool.clone(), PART, meta, 16 << 30, false, false).await.expect("rerun");
        assert_eq!(r, Outcome::Already);
        assert_eq!(records(mgr_addr, meta).await, vec![CURRENT]);

        // Two records: which supersedes which is the operator's word.
        let e = convert_partition(&mgr_ep, pool.clone(), PAIRED, paired_meta, 16 << 30, false, false)
            .await
            .expect_err("two kind-0 records must be refused");
        assert!(format!("{e:#}").contains("--keep-newest 1462"), "{e:#}");
        assert_eq!(records(mgr_addr, paired_meta).await, vec![OLD_NO_KIND, OLD_NO_KIND], "a refusal writes nothing");
        let r = convert_partition(&mgr_ep, pool.clone(), PAIRED, paired_meta, 16 << 30, false, true)
            .await
            .expect("keep newest");
        assert_eq!(r, Outcome::Converted);
        assert_eq!(records(mgr_addr, paired_meta).await, vec![CURRENT]);

        // A 0.3.x record already says what it is: only its form changes.
        let r = convert_partition(&mgr_ep, pool.clone(), KINDED, kinded_meta, 16 << 30, false, false).await.expect("convert");
        assert_eq!(r, Outcome::Converted);
        assert_eq!(records(mgr_addr, kinded_meta).await, vec![CURRENT]);
        let r = convert_partition(&mgr_ep, pool.clone(), KINDED, kinded_meta, 16 << 30, false, false).await.expect("rerun");
        assert_eq!(r, Outcome::Already);

        // Bytes that are a record in neither form: refused and left as they
        // are, whether the old release tore its first checkpoint (TORN) or
        // this release's only checkpoint is damaged (ROTTED). Cutting them
        // would delete ROTTED's tables.
        for (part, meta_stream) in [(TORN, torn_meta), (ROTTED, rotted_meta)] {
            let before = meta_extents(mgr_addr, meta_stream).await;
            for dry_run in [true, false] {
                let e = convert_partition(&mgr_ep, pool.clone(), part, meta_stream, 16 << 30, dry_run, false)
                    .await
                    .expect_err("bytes in neither form must be refused");
                assert!(format!("{e:#}").contains("neither form"), "partition {part}: {e:#}");
            }
            assert_eq!(meta_extents(mgr_addr, meta_stream).await, before, "partition {part}: a refusal cuts nothing");
        }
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
        let r = psr_get(&router, PAIRED, b"paired").await;
        assert_eq!((r.code, r.value.as_slice()), (CODE_OK, &b"p"[..]));
        assert!(opens(&router, KINDED, b"q-kinded", Duration::from_secs(30)).await, "the converted 0.3.x partition never opened");
        let r = psr_get(&router, KINDED, b"q-kinded").await;
        assert_eq!((r.code, r.value.as_slice()), (CODE_OK, &b"k"[..]));
        assert!(opens(&router, CONTROL, b"s-control", Duration::from_secs(30)).await, "control");
        // ROTTED lost nothing: with its bytes back, this server's next
        // attempt opens it with its table.
        assert!(!serves(&router, ROTTED, Duration::from_secs(1)).await, "still damaged");
        std::fs::write(&rotted_file, &rotted_orig).expect("restore meta .dat");
        assert!(opens(&router, ROTTED, b"r-rotted", Duration::from_secs(60)).await, "ROTTED never opened once its bytes were back");
    });
    stop_ps(&stop, join);
}

/// The old form has no CRC, so its copies are the only check on one another:
/// with a replica down the tool converts nothing, also though its own seal of
/// the tail then leaves that replica out of service.
#[test]
fn an_old_form_record_is_not_converted_with_a_replica_missing() {
    const P: u64 = 1471;
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let dirs: Vec<tempfile::TempDir> = (0..3).map(|_| tempfile::tempdir().expect("tempdir")).collect();
    let mut nodes = Vec::new();
    let meta = compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("mgr");
        for (i, d) in dirs.iter().enumerate() {
            let addr = pick_addr();
            nodes.push(start_extent_node_stoppable(addr, d.path().to_path_buf(), (i + 1) as u64));
            let _ = register_node(&mgr, &addr.to_string(), &format!("uuid-convert-missing-{i}")).await;
        }
        let (log, row, meta) = (create_stream(&mgr, 3).await, create_stream(&mgr, 3).await, create_stream(&mgr, 3).await);
        upsert_partition(&mgr, P, log, row, meta, b"", b"\xff").await;
        meta
    });
    let ps_addr = pick_addr();
    let stop = Arc::new(AtomicBool::new(false));
    let join = spawn_ps(mgr_addr, ps_addr, stop.clone());
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let router = PsRouter::new(mgr_addr, ps_addr);
        psr_put(&router, P, b"k", b"v").await;
        psr_flush(&router, P).await;
    });
    stop_ps(&stop, join);

    let mgr_ep = mgr_addr.to_string();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let pool = Rc::new(ConnPool::new());
        downgrade_partition_for_tests(&mgr_ep, pool.clone(), P, meta, true, true).await.expect("downgrade");
        assert_eq!(records(mgr_addr, meta).await, vec![OLD_NORMAL], "the 0.3.x shape, on three replicas");
        let before = meta_extents(mgr_addr, meta).await;

        let (down, thread) = nodes.pop().expect("a node");
        down.shutdown();
        thread.join().expect("join EN");
        for dry_run in [true, false, false] {
            let e = convert_partition(&mgr_ep, pool.clone(), P, meta, 16 << 30, dry_run, false)
                .await
                .expect_err("two of three replicas must not be enough");
            assert!(format!("{e:#}").contains("2 of its 3 replicas"), "{e:#}");
        }
        assert_eq!(meta_extents(mgr_addr, meta).await, before, "a refusal appends and cuts nothing");
    });
}
