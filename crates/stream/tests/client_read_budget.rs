//! A Client connection (a direct reader) is served only from the extent node's
//! `Reply` budget. A member's background read (block crcs) and a member's read
//! over a thread's share take a buffer outside it; the same requests from a
//! client are answered `Unavailable` when the budget has no room for them. A
//! 64 MiB cap gives `Reply` about 25.6 MiB, 12.8 MiB per thread.
mod test_helpers;

use autumn_rpc::version_hello::{self, Hello, Role, Service};
use autumn_stream::conn_pool::ConnPool;
use autumn_stream::extent_rpc::*;
use autumn_stream::ExtentNode;
use autumn_transport::PoolUse;
use std::time::{Duration, Instant};
use test_helpers::*;

const MIB: usize = 1 << 20;

/// One test at a time, on one 64 MiB pool: one holds the process's `Reply`
/// budget, another counts the process's pool bytes.
fn serial() -> std::sync::MutexGuard<'static, ()> {
    static ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let guard = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    static CAP: std::sync::Once = std::sync::Once::new();
    CAP.call_once(|| assert!(autumn_transport::set_regpool_cap_bytes(64 * MIB), "set before any pool use"));
    let _ = autumn_transport::current_or_init();
    guard
}

/// A node holding `len` bytes in extent `extent_id`, written by a member.
async fn node_with(extent_id: u64, len: usize) -> (tempfile::TempDir, String, ExtentNode, TestConn, Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let addr = pick_addr();
    let node = start_node(dir.path(), addr).await;
    let peer = TestConn::new(addr);
    assert_eq!(peer.alloc_extent(extent_id).await.code, CODE_OK);
    let value: Vec<u8> = (0..len).map(|i| (i as u8).wrapping_mul(11)).collect();
    assert_eq!(peer.append(extent_id, 1, 0, 1, value.clone()).await.code, CODE_OK);
    (dir, addr.to_string(), node, peer, value)
}

/// Hold this thread's whole share of `Reply`.
fn hold_share() -> Vec<autumn_transport::PooledBuf> {
    let mut held = Vec::new();
    for size in [MIB, 64 << 10, 4 << 10] {
        while let Ok(pb) = autumn_transport::regpool_try_acquire_for(PoolUse::Reply, size) {
            held.push(pb);
        }
    }
    held
}

/// An exact read of the first `len` bytes on a Client connection.
async fn client_read(pool: &ConnPool, addr: &str, extent_id: u64, len: usize, with_crcs: bool) -> anyhow::Result<(u8, Vec<u8>)> {
    let mut req = ReadReq::new(extent_id, 1, 0, len as u64, READ_EXACT, PayloadRef::in_dat());
    if with_crcs {
        req = req.with_crcs();
    }
    let frame = pool.call_frame_timeout(addr, MSG_READ, rkyv_encode(&req), Duration::from_secs(10)).await?;
    Ok((frame.payload[0], frame.value.bytes().to_vec()))
}

fn is_unavailable(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        matches!(
            c.downcast_ref::<autumn_rpc::RpcError>(),
            Some(autumn_rpc::RpcError::Status { code: autumn_rpc::StatusCode::Unavailable, .. })
        )
    })
}

/// A Client connection as the SDK opens one, without an rpc client reading it.
async fn open_client(addr: &str) -> (autumn_transport::ReadHalf, autumn_transport::WriteHalf) {
    let socket = compio::net::TcpStream::connect(addr).await.unwrap();
    let (mut rd, mut wr) = autumn_transport::Conn::Tcp(socket).into_split();
    let negotiated = version_hello::initiate(&mut rd, &mut wr, Hello::current(Role::Client), Some(Service::ExtentNode))
        .await
        .unwrap();
    autumn_rpc::peer_auth::initiate(&mut rd, &mut wr, &negotiated, autumn_rpc::peer_auth::installed())
        .await
        .unwrap();
    (rd, wr)
}

/// Read `n` replies: how many were served and how many refused `Unavailable`.
async fn read_replies(rd: &mut autumn_transport::ReadHalf, n: u32) -> (u32, u32) {
    use compio::io::AsyncRead;
    let mut decoder = autumn_rpc::FrameDecoder::new();
    let (mut ok, mut unavailable) = (0, 0);
    while ok + unavailable < n {
        let compio::BufResult(r, buf) = compio::time::timeout(Duration::from_secs(10), rd.read(Vec::with_capacity(4 * MIB)))
            .await
            .expect("every read is answered");
        assert!(r.unwrap() > 0, "connection closed");
        decoder.feed(&buf);
        while let Some(frame) = decoder.try_decode().unwrap() {
            if frame.flags & autumn_rpc::frame::FLAG_ERROR != 0 {
                let (code, message) = autumn_rpc::RpcError::decode_status(&frame.payload);
                assert_eq!(code, autumn_rpc::StatusCode::Unavailable, "{message}");
                unavailable += 1;
            } else {
                assert_eq!(frame.payload[0], CODE_OK);
                ok += 1;
            }
        }
    }
    (ok, unavailable)
}

/// A client that sends block-crc reads and reads none of the replies holds no
/// more of the node's pool than the `Reply` budget: each read takes its buffer
/// there, and those past it are refused.
#[compio::test]
async fn a_client_that_reads_no_replies_holds_at_most_the_reply_budget() {
    let _serial = serial();
    let (_dir, addr, _node, _peer, _value) = node_with(911, 4 * MIB).await;
    let (mut rd, mut wr) = open_client(&addr).await;
    const READS: u32 = 32;
    let mut burst = Vec::new();
    for req_id in 1..=READS {
        // Up to far past the extent's end: a read as long as the extent
        // without asking for READ_TO_END.
        let req = ReadReq::new(911, 1, 0, u64::MAX, READ_UP_TO, PayloadRef::in_dat()).with_crcs();
        burst.extend_from_slice(&autumn_rpc::Frame::request(req_id, MSG_READ, rkyv_encode(&req)).encode());
    }
    let before = autumn_transport::regpool_snapshot().in_use_bytes;
    use compio::io::AsyncWriteExt;
    wr.write_all(burst).await.0.unwrap();
    let mut held = 0;
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(2) {
        compio::time::sleep(Duration::from_millis(20)).await;
        held = held.max(autumn_transport::regpool_snapshot().in_use_bytes.saturating_sub(before));
    }
    let quota = autumn_transport::regpool_snapshot().uses[PoolUse::Reply as usize].quota_bytes;
    assert!(held <= quota, "the node held {} MiB for one client's unread replies; Reply is {} MiB", held >> 20, quota >> 20);

    let (ok, unavailable) = read_replies(&mut rd, READS).await;
    assert!(ok >= 1 && unavailable >= 1, "{ok} served, {unavailable} refused");
}

/// With the `Reply` budget full, a block-crc read on a Client connection is
/// refused `Unavailable`; the same read on a member's connection is a
/// background read and is served.
#[compio::test]
async fn a_client_s_block_crc_read_is_refused_with_the_reply_budget_full() {
    let _serial = serial();
    let (_dir, addr, _node, peer, value) = node_with(912, 4 * MIB).await;
    let client = ConnPool::with_role(Role::Client);
    let (code, got) = client_read(&client, &addr, 912, value.len(), true).await.unwrap();
    assert_eq!(code, CODE_OK, "with room, a client's block-crc read is served");
    assert!(got == value);

    let held: Vec<_> = (0..2).flat_map(|_| std::thread::spawn(hold_share).join().unwrap()).collect();
    let refused = client_read(&client, &addr, 912, value.len(), true).await;
    assert!(
        refused.as_ref().is_err_and(is_unavailable),
        "a client's block-crc read with Reply full: {:?}",
        refused.map(|(code, _)| code)
    );
    let served = peer.read_bytes_result(912, 1, 0, value.len() as u64).await.unwrap();
    assert_eq!(served.code, CODE_OK, "a member's background read is served outside the budget");
    assert!(served.payload == value);
    drop(held);
}

/// A read longer than a thread may hold of `Reply` (12.8 MiB here) is served
/// to a member outside the budget and refused to a client.
#[compio::test]
async fn a_client_s_read_over_a_thread_s_share_is_refused() {
    let _serial = serial();
    let (_dir, addr, _node, peer, value) = node_with(913, 16 * MIB).await;
    let client = ConnPool::with_role(Role::Client);
    let refused = client_read(&client, &addr, 913, value.len(), false).await;
    assert!(
        refused.as_ref().is_err_and(is_unavailable),
        "a client's 16 MiB read: {:?}",
        refused.map(|(code, _)| code)
    );
    let (code, got) = peer.read_exact(913, 1, 0, value.len() as u64).await;
    assert_eq!(code, CODE_OK, "a member's read over the share is served");
    assert!(got == value);
}

/// The node's reply send timeout set to `secs` until dropped.
struct ReplySendTimeout(u64);

impl ReplySendTimeout {
    fn set(secs: u64) -> Self {
        let old = autumn_stream::en_params().reply_send_timeout_secs.get();
        autumn_stream::en_params().reply_send_timeout_secs.set(secs);
        Self(old)
    }
}

impl Drop for ReplySendTimeout {
    fn drop(&mut self) {
        autumn_stream::en_params().reply_send_timeout_secs.set(self.0);
    }
}

/// A client that stops reading its replies holds the node's reply buffers
/// only until the node gives up on the write: the node closes the
/// connection, and another client's read, refused while the buffers were
/// held, is served again.
#[compio::test]
async fn a_client_that_stops_reading_is_cut_off_and_its_reply_buffers_freed() {
    let _serial = serial();
    const TIMEOUT: Duration = Duration::from_secs(6);
    let _timeout = ReplySendTimeout::set(TIMEOUT.as_secs());
    let (_dir, addr, _node, _peer, value) = node_with(914, 4 * MIB).await;
    let (mut rd, mut wr) = open_client(&addr).await;
    let mut burst = Vec::new();
    for req_id in 1..=32u32 {
        let req = ReadReq::new(914, 1, 0, value.len() as u64, READ_EXACT, PayloadRef::in_dat());
        burst.extend_from_slice(&autumn_rpc::Frame::request(req_id, MSG_READ, rkyv_encode(&req)).encode());
    }
    use compio::io::AsyncWriteExt;
    wr.write_all(burst).await.0.unwrap();
    let sent = Instant::now();
    compio::time::sleep(Duration::from_millis(1500)).await;

    let other = ConnPool::with_role(Role::Client);
    let refused = client_read(&other, &addr, 914, value.len(), false).await;
    assert!(refused.as_ref().is_err_and(is_unavailable), "the stuck client holds the share: {:?}", refused.map(|(c, _)| c));
    assert!(sent.elapsed() < TIMEOUT, "the refusal came after the timeout; nothing was shown held");
    loop {
        match client_read(&other, &addr, 914, value.len(), false).await {
            Ok((code, got)) => {
                assert_eq!(code, CODE_OK);
                assert!(got == value);
                break;
            }
            Err(e) if is_unavailable(&e) => {
                let waited = sent.elapsed();
                assert!(waited < TIMEOUT + Duration::from_secs(3), "a client that reads nothing still holds the reply buffers after {waited:?}");
            }
            Err(e) => panic!("{e:#}"),
        }
    }

    // The stuck connection was closed: what the node wrote before the
    // timeout, then the end of the stream.
    use compio::io::AsyncRead;
    loop {
        let compio::BufResult(r, _) = compio::time::timeout(Duration::from_secs(10), rd.read(Vec::with_capacity(4 * MIB)))
            .await
            .expect("the node closed the stuck connection");
        match r {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
    }
}
