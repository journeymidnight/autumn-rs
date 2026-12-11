//! A reader that takes none of its replies holds the extent node's reply
//! buffers only until the node gives up on them (`--reply-send-timeout-secs`).
//! Over UCX a reply's value is a frame value, and its buffer (registered
//! memory) stays with the send until the reader fetches it; over TCP the reply
//! waits in the connection's write. Past the timeout the node closes the
//! connection and the buffers come back. A 64 MiB cap gives `Reply` about
//! 25.6 MiB, 12.8 MiB per thread: three 4 MiB replies fill the node thread's
//! share.
//! AUTUMN_TEST_UCX_BIND=<RoCE-IP>:0 selects UCX; absent uses TCP loopback.
//! One test per binary: it sets the process-wide pool cap and the node's
//! reply send timeout, and leaves the timeout set.
use autumn_rpc::frame::PreparedPayload;
use autumn_rpc::version_hello::{self, Hello, Role, Service};
use autumn_stream::extent_rpc::*;
use autumn_stream::{ConnPool, ExtentNode, ExtentNodeConfig};
use autumn_transport::PoolUse;
use bytes::Bytes;
use std::time::{Duration, Instant};

const MIB: usize = 1 << 20;

/// An extent node on its own thread and UCX worker, so the connection crosses
/// the NIC rather than UCX's `self` transport.
fn node_on_its_own_thread(
    bind: std::net::SocketAddr,
    kind: autumn_transport::TransportKind,
    dir: std::path::PathBuf,
) -> (std::net::SocketAddr, std::sync::mpsc::Sender<()>) {
    let (addr_tx, addr_rx) = std::sync::mpsc::channel();
    let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async move {
            let transport = autumn_transport::init_with(kind);
            let mut listener = transport.bind(bind).await.unwrap();
            addr_tx.send(listener.local_addr().unwrap()).unwrap();
            let node = ExtentNode::new(ExtentNodeConfig::new(dir, 1)).await.unwrap();
            compio::runtime::spawn(async move {
                loop {
                    let (conn, _) = listener.accept().await.unwrap();
                    let node = node.clone();
                    compio::runtime::spawn(async move { ExtentNode::handle_connection(conn, node).await }).detach();
                }
            })
            .detach();
            while matches!(stop_rx.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty)) {
                compio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    });
    (addr_rx.recv().unwrap(), stop_tx)
}

fn is_unavailable(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        matches!(
            c.downcast_ref::<autumn_rpc::RpcError>(),
            Some(autumn_rpc::RpcError::Status { code: autumn_rpc::StatusCode::Unavailable, .. })
        )
    })
}

fn reply_in_use() -> u64 {
    autumn_transport::regpool_snapshot().uses[PoolUse::Reply as usize].in_use_bytes
}

#[compio::test]
async fn replies_a_reader_never_takes_are_let_go_after_the_timeout() {
    assert!(autumn_transport::set_regpool_cap_bytes(64 * MIB), "this process sets the cap first");
    let (kind, bind) = match std::env::var("AUTUMN_TEST_UCX_BIND") {
        Ok(bind) => (autumn_transport::TransportKind::Ucx, bind),
        Err(_) => (autumn_transport::TransportKind::Tcp, "127.0.0.1:0".to_string()),
    };
    autumn_transport::init_with(kind);
    const TIMEOUT: Duration = Duration::from_secs(6);
    autumn_stream::en_params().reply_send_timeout_secs.set(TIMEOUT.as_secs());
    let dir = tempfile::tempdir().unwrap();
    let (addr, stop) = node_on_its_own_thread(bind.parse().unwrap(), kind, dir.path().to_path_buf());
    let member = ConnPool::new();
    let r = member.call(&addr.to_string(), MSG_ALLOC_EXTENT, rkyv_encode(&AllocExtentReq { extent_id: 915, owner_epoch: 0 })).await.unwrap();
    assert_eq!(rkyv_decode::<AllocExtentResp>(&r).unwrap().code, CODE_OK);
    let value: Vec<u8> = (0..4 * MIB).map(|i| (i as u8).wrapping_mul(17)).collect();
    let header = AppendHeader { extent_id: 915, eversion: 1, commit: 0, owner_epoch: 1, payload_crc: 0 };
    let payload: PreparedPayload = header.prepared(vec![Bytes::from(value.clone())], None);
    let appended = member.call_prepared(&addr.to_string(), MSG_APPEND, &payload).await.unwrap();
    assert_eq!(AppendResp::decode(appended).unwrap().code, CODE_OK);

    // A Client connection that sends reads and takes nothing: no stream read,
    // no frame value fetched.
    let conn = autumn_transport::current().connect(addr).await.unwrap();
    let (mut rd, mut wr) = conn.into_split();
    let negotiated = version_hello::initiate(&mut rd, &mut wr, Hello::current(Role::Client), Some(Service::ExtentNode))
        .await
        .unwrap();
    autumn_rpc::peer_auth::initiate(&mut rd, &mut wr, &negotiated, autumn_rpc::peer_auth::installed())
        .await
        .unwrap();
    let mut burst = Vec::new();
    for req_id in 1..=8u32 {
        let req = ReadReq::new(915, 1, 0, value.len() as u64, READ_EXACT, PayloadRef::in_dat());
        burst.extend_from_slice(&autumn_rpc::Frame::request(req_id, MSG_READ, rkyv_encode(&req)).encode());
    }
    use compio::io::AsyncWriteExt;
    wr.write_all(burst).await.0.unwrap();
    let sent = Instant::now();
    compio::time::sleep(Duration::from_millis(1500)).await;
    let held = reply_in_use();
    assert!(held >= 4 * MIB as u64, "the unread replies hold {held} bytes of Reply");

    let other = ConnPool::with_role(Role::Client);
    let read = || async {
        let req = ReadReq::new(915, 1, 0, value.len() as u64, READ_EXACT, PayloadRef::in_dat());
        other.call_frame_timeout(&addr.to_string(), MSG_READ, rkyv_encode(&req), Duration::from_secs(10)).await
    };
    let refused = read().await;
    assert!(refused.as_ref().is_err_and(is_unavailable), "the unread replies hold the share: {:?}", refused.map(|f| f.payload[0]));
    assert!(sent.elapsed() < TIMEOUT, "the refusal came after the timeout; nothing was shown held");
    loop {
        match read().await {
            Ok(frame) => {
                assert_eq!(frame.payload[0], CODE_OK);
                assert!(frame.value.bytes() == &value[..]);
                break;
            }
            Err(e) if is_unavailable(&e) => {
                let waited = sent.elapsed();
                assert!(waited < TIMEOUT + Duration::from_secs(3), "replies nobody takes still held after {waited:?}");
            }
            Err(e) => panic!("{e:#}"),
        }
    }
    let freed_by = Instant::now() + Duration::from_secs(3);
    while reply_in_use() >= 4 * MIB as u64 {
        assert!(Instant::now() < freed_by, "Reply still holds {} bytes", reply_in_use());
        compio::time::sleep(Duration::from_millis(50)).await;
    }
    drop((rd, wr));
    stop.send(()).unwrap();
}
