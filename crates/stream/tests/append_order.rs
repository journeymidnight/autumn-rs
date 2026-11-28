//! Appends on one stream land in the order they were submitted: the partition
//! server relies on log position order == seq order.

use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use autumn_manager::AutumnManager;
use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;
use autumn_stream::{ConnPool, ExtentNode, ExtentNodeConfig, StreamClient};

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

async fn setup_stream(mgr_addr: SocketAddr, n_addr: SocketAddr) -> u64 {
    let mgr = RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("connect mgr");
    let resp = mgr
        .call(
            MSG_REGISTER_NODE,
            rkyv_encode(&RegisterNodeReq {
                addr: n_addr.to_string(),
                disk_uuids: vec!["disk-order".to_string()],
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
    created.stream.expect("stream").stream_id
}

/// Appends that fill an extent roll the tail while later ones are in flight
/// and still arriving. With no fault injected every append succeeds within a
/// bound, reads back, and lands in submission order across the rolls.
#[test]
fn appends_submitted_during_a_capacity_roll_keep_submission_order() {
    let (mgr_addr, n_addr) = spawn_stack();
    compio::runtime::Runtime::new().unwrap().block_on(async move {
        let stream_id = setup_stream(mgr_addr, n_addr).await;
        const PAYLOAD: usize = 256;
        const PER_EXTENT: u64 = 4;
        const N: usize = 400;
        let client = StreamClient::connect(
            &mgr_addr.to_string(),
            "owner/append-order/roll".to_string(),
            PAYLOAD as u64 * PER_EXTENT,
            Rc::new(ConnPool::new()),
        )
        .await
        .expect("stream client");

        // One submission every 1 ms: each task's first send reaches the
        // worker before the next task starts.
        let mut handles = Vec::with_capacity(N);
        for i in 0..N {
            let client = client.clone();
            handles.push(compio::runtime::spawn(async move {
                let payload = vec![i as u8; PAYLOAD];
                client.append(stream_id, &payload).await.expect("append")
            }));
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        // Bounded: an append parked forever is the failure this pins too.
        let mut results = Vec::with_capacity(N);
        for (i, h) in handles.into_iter().enumerate() {
            let r = compio::time::timeout(Duration::from_secs(10), h)
                .await
                .unwrap_or_else(|_| panic!("append {i} did not return within 10 s"));
            results.push(r.expect("append task panicked"));
        }
        let mut lost = Vec::new();
        for (i, r) in results.iter().enumerate() {
            match client.read_bytes_from_extent(r.extent_id, r.offset, PAYLOAD as u64).await {
                Ok((b, _)) if b.as_ref() == vec![i as u8; PAYLOAD].as_slice() => {}
                other => lost.push((i, r.extent_id, r.offset, other.map(|(b, _)| b.len()).map_err(|e| format!("{e:#}")))),
            }
        }
        assert!(lost.is_empty(), "acked appends not readable: {lost:?}");
        let info = client.get_stream_info(stream_id).await.expect("stream info");
        let pos = |r: &autumn_stream::AppendResult| {
            let idx = info.extent_ids.iter().position(|e| *e == r.extent_id).expect("extent in stream");
            (idx, r.offset)
        };
        let rolls = info.extent_ids.len();
        assert!(rolls > 2, "the test must cross several rolls, got {rolls} extents");
        let inverted: Vec<(usize, usize)> = (1..N)
            .filter(|&j| pos(&results[j - 1]) > pos(&results[j]))
            .map(|j| (j - 1, j))
            .collect();
        assert!(
            inverted.is_empty(),
            "appends landed out of submission order at {inverted:?}; positions: {:?}",
            results.iter().map(pos).collect::<Vec<_>>()
        );
    });
}
