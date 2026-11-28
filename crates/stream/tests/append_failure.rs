//! A failed append is not retried by the stream layer: the worker seals the
//! tail below it, moves to a fresh extent and answers "not applied". A roll
//! that does not help makes the next one wait, so a persistent fault costs a
//! few extents, not one per append.

use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use autumn_manager::AutumnManager;
use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;
use autumn_stream::extent_node::APPEND_REFUSE_TEST;
use autumn_stream::{is_append_outcome_unknown, AppendResult, ConnPool, ExtentNode, ExtentNodeConfig, StreamClient};

/// The failpoint is process-wide: one test at a time.
static FAILPOINT: std::sync::Mutex<()> = std::sync::Mutex::new(());

const PAYLOAD: usize = 256;

fn spawn_stack() -> (SocketAddr, SocketAddr) {
    let mgr_addr = autumn_test_ports::addr();
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let manager = AutumnManager::new();
            let _ = manager.serve(mgr_addr).await;
        });
    });
    std::thread::sleep(Duration::from_millis(150));

    let n_addr = autumn_test_ports::addr();
    let n_dir = {
        let td = tempfile::tempdir().expect("node tempdir");
        let p = td.path().to_path_buf();
        std::mem::forget(td);
        p
    };
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let n = ExtentNode::new(ExtentNodeConfig::new(n_dir, 1).with_manager_endpoint(mgr_addr.to_string()))
                .await
                .expect("node");
            let _ = n.serve(n_addr).await;
        });
    });
    std::thread::sleep(Duration::from_millis(150));
    (mgr_addr, n_addr)
}

async fn setup(mgr_addr: SocketAddr, n_addr: SocketAddr, owner: &str) -> (Rc<StreamClient>, u64) {
    let mgr = RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("connect mgr");
    let resp = mgr
        .call(
            MSG_REGISTER_NODE,
            rkyv_encode(&RegisterNodeReq {
                addr: n_addr.to_string(),
                disk_uuids: vec!["disk-failure".to_string()],
                shard_ports: vec![],
                control_address: String::new(),
                node_uuid: String::new(),
            }),
        )
        .await
        .expect("register node");
    let _: RegisterNodeResp = rkyv_decode(&resp).expect("decode RegisterNodeResp");
    let resp = mgr
        .call(
            MSG_CREATE_STREAM,
            rkyv_encode(&CreateStreamReq { replicates: 1, ec_data_shard: 1, ec_parity_shard: 0 }),
        )
        .await
        .expect("create stream");
    let created: CreateStreamResp = rkyv_decode(&resp).expect("decode");
    let stream_id = created.stream.expect("stream").stream_id;
    let client = StreamClient::connect(&mgr_addr.to_string(), owner.to_string(), 1 << 30, Rc::new(ConnPool::new()))
        .await
        .expect("stream client");
    (client, stream_id)
}

fn assert_not_applied(i: usize, e: &anyhow::Error) {
    let msg = format!("{e:#}");
    assert!(
        !is_append_outcome_unknown(e) && msg.contains("not applied"),
        "append {i}: a failure the worker sealed below must read as not applied, got: {msg}"
    );
}

/// One refused append among pipelined ones: it and the appends behind it on
/// that extent are answered "not applied", the tail is sealed at what was
/// acked and replaced once, and everything acked reads back in submission
/// order.
#[test]
fn a_failed_append_seals_its_extent_once_and_is_not_applied() {
    let _g = FAILPOINT.lock().unwrap_or_else(|e| e.into_inner());
    APPEND_REFUSE_TEST.store(0, Ordering::Relaxed);
    let (mgr_addr, n_addr) = spawn_stack();
    compio::runtime::Runtime::new().unwrap().block_on(async move {
        let (client, stream_id) = setup(mgr_addr, n_addr, "owner/append-failure/once").await;
        for i in 0..10u8 {
            client.append(stream_id, &[i; PAYLOAD]).await.expect("warm-up append");
        }
        let first = client.get_stream_info(stream_id).await.expect("stream info").extent_ids;
        assert_eq!(first.len(), 1);

        const N: usize = 40;
        APPEND_REFUSE_TEST.store(1, Ordering::Relaxed);
        let mut handles = Vec::with_capacity(N);
        for i in 0..N {
            let client = client.clone();
            handles.push(compio::runtime::spawn(async move {
                client.append(stream_id, &[100 + i as u8; PAYLOAD]).await
            }));
            if i % 4 == 3 {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        let mut results: Vec<Option<AppendResult>> = Vec::with_capacity(N);
        for (i, h) in handles.into_iter().enumerate() {
            let r = compio::time::timeout(Duration::from_secs(10), h)
                .await
                .unwrap_or_else(|_| panic!("append {i} did not return within 10 s"))
                .expect("append task panicked");
            match r {
                Ok(r) => results.push(Some(r)),
                Err(e) => {
                    assert_not_applied(i, &e);
                    results.push(None);
                }
            }
        }
        assert_eq!(APPEND_REFUSE_TEST.load(Ordering::Relaxed), 0, "the failpoint must have fired");
        let failed = results.iter().filter(|r| r.is_none()).count();
        assert!(failed >= 1, "the refused append must fail");

        let info = client.get_stream_info(stream_id).await.expect("stream info");
        assert_eq!(info.extent_ids.len(), 2, "one failure, one roll: {:?}", info.extent_ids);
        let (old, new) = (info.extent_ids[0], info.extent_ids[1]);
        let acked_on_old = results.iter().flatten().filter(|r| r.extent_id == old).count();
        let sealed = client.get_extent_info(old).await.expect("old tail");
        assert!(sealed.sealed, "the failed tail must be sealed");
        assert_eq!(
            sealed.sealed_length,
            ((10 + acked_on_old) * PAYLOAD) as u64,
            "the tail is sealed at what was acked on it, nothing more"
        );

        let pos = |r: &AppendResult| (r.extent_id == new, r.offset);
        let acked: Vec<(usize, &AppendResult)> =
            results.iter().enumerate().filter_map(|(i, r)| r.as_ref().map(|r| (i, r))).collect();
        for w in acked.windows(2) {
            assert!(pos(w[0].1) < pos(w[1].1), "acked appends {} and {} landed out of order", w[0].0, w[1].0);
        }
        for (i, r) in acked {
            let (b, _) = client.read_bytes_from_extent(r.extent_id, r.offset, PAYLOAD as u64).await.expect("read back");
            assert_eq!(b.as_ref(), &[100 + i as u8; PAYLOAD][..], "append {i} does not read back");
        }
    });
}

/// Every append refused: the worker rolls once for the extent that had
/// served, then each roll that does not help waits 100 ms, 200 ms … 2 s, and
/// appends arriving meanwhile fail at once without being sent. Every failure
/// reads as not applied. Once the fault clears, an append succeeds within one
/// backoff step.
#[test]
fn a_roll_that_does_not_help_backs_off() {
    let _g = FAILPOINT.lock().unwrap_or_else(|e| e.into_inner());
    APPEND_REFUSE_TEST.store(0, Ordering::Relaxed);
    let (mgr_addr, n_addr) = spawn_stack();
    compio::runtime::Runtime::new().unwrap().block_on(async move {
        let (client, stream_id) = setup(mgr_addr, n_addr, "owner/append-failure/backoff").await;
        for i in 0..3u8 {
            client.append(stream_id, &[i; PAYLOAD]).await.expect("warm-up append");
        }
        let tail_before = *client.get_stream_info(stream_id).await.expect("info").extent_ids.last().unwrap();

        APPEND_REFUSE_TEST.store(u64::MAX, Ordering::Relaxed);
        let started = Instant::now();
        let (mut attempts, mut waited) = (0, 0);
        while started.elapsed() < Duration::from_secs(3) {
            let e = client.append(stream_id, &[7; PAYLOAD]).await.expect_err("every append is refused");
            assert_not_applied(attempts, &e);
            if format!("{e:#}").contains("is waiting") {
                waited += 1;
            }
            attempts += 1;
            compio::time::sleep(Duration::from_millis(10)).await;
        }
        let tail_after = *client.get_stream_info(stream_id).await.expect("info").extent_ids.last().unwrap();
        // Extent ids are allocated monotonically and only this stream allocates.
        let rolls = tail_after - tail_before;
        assert!(
            (3..=8).contains(&rolls),
            "{attempts} refused appends over 3 s must cost a handful of rolls (100 ms doubling to 2 s), got {rolls}"
        );
        assert!(waited * 2 > attempts, "most appends must wait unsent: {waited} of {attempts}");
        let extents = client.get_stream_info(stream_id).await.expect("info").extent_ids.len();
        assert!(extents <= 3, "extents sealed empty are reclaimed, got {extents} in the stream");

        APPEND_REFUSE_TEST.store(0, Ordering::Relaxed);
        let cleared = Instant::now();
        loop {
            match client.append(stream_id, &[9; PAYLOAD]).await {
                Ok(_) => break,
                Err(e) => assert_not_applied(attempts, &e),
            }
            assert!(cleared.elapsed() < Duration::from_millis(2500), "no append succeeded within one backoff step");
            compio::time::sleep(Duration::from_millis(10)).await;
        }
    });
}
