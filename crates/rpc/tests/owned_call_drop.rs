//! A caller of `call_into_owned` that gives up must not free the memory the
//! read loop is still writing into.
//!
//! The hazard is the one `RecvDest` exists for: the receive runs in the
//! long-lived read loop, so memory held in the CALLER's future is gone the
//! moment that future is dropped — which happens in ordinary operation (a
//! partition server drops the in-flight GETs of a connection that resets).
//! `RecvDest::owning` puts the allocation in the loan itself. The test watches
//! allocations of one distinctive size: the buffer must still be live after
//! the caller's future is dropped, and freed once the receive ends.

#[path = "support/protocol.rs"]
mod protocol;

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{Read, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;

/// The value's length, and so the exact allocation size to watch. A prime, so
/// nothing else in the test binary asks for precisely this many bytes; the
/// test itself never allocates it (the server writes in small chunks).
const WATCHED: usize = 196_613;

static LIVE: AtomicUsize = AtomicUsize::new(0);

struct Watching;

unsafe impl GlobalAlloc for Watching {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if l.size() == WATCHED {
            LIVE.fetch_add(1, Ordering::SeqCst);
        }
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        if l.size() == WATCHED {
            LIVE.fetch_sub(1, Ordering::SeqCst);
        }
        unsafe { System.dealloc(p, l) }
    }
}

#[global_allocator]
static ALLOC: Watching = Watching;

#[compio::test]
async fn the_memory_outlives_a_caller_that_gives_up() {
    let _ = autumn_transport::current_or_init(); // TCP

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    // Sends the prologue and half the value, then the rest after a pause, so
    // the read loop is mid-value while the caller gives up.
    let srv = std::thread::spawn(move || {
        let (mut sock, _) = listener.accept().expect("accept");
        protocol::accept_std(&mut sock, autumn_rpc::WIRE_VERSION, 1);
        let mut hdr = [0u8; 10];
        sock.read_exact(&mut hdr).expect("read req hdr");
        let req_id = u32::from_le_bytes(hdr[0..4].try_into().unwrap());
        let plen = u32::from_le_bytes(hdr[6..10].try_into().unwrap()) as usize;
        let mut req_payload = vec![0u8; plen];
        sock.read_exact(&mut req_payload).expect("read req payload");
        let head = autumn_rpc::frame::encode_bulk_response_head(req_id, 15, 0, "", WATCHED);
        sock.write_all(&head).expect("write head");
        let chunk = vec![0xA5u8; 4096];
        let mut sent = 0usize;
        while sent < WATCHED / 2 {
            let n = chunk.len().min(WATCHED / 2 - sent);
            sock.write_all(&chunk[..n]).expect("write value prefix");
            sent += n;
        }
        std::thread::sleep(Duration::from_millis(600));
        while sent < WATCHED {
            let n = chunk.len().min(WATCHED - sent);
            sock.write_all(&chunk[..n]).expect("write value rest");
            sent += n;
        }
        std::thread::sleep(Duration::from_millis(400));
    });

    let client = autumn_rpc::client::RpcClient::connect(addr).await.expect("connect");
    let before = LIVE.load(Ordering::SeqCst);
    let fut = client.call_into_owned(15, Bytes::from_static(b"req"), WATCHED, None);
    let mut fut = Box::pin(fut);
    // Poll once to submit the request, then let the read loop take the dest
    // and start receiving the value.
    let _ = futures::poll!(fut.as_mut());
    compio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        LIVE.load(Ordering::SeqCst),
        before + 1,
        "the receive holds its buffer while the value arrives"
    );

    drop(fut); // the caller gives up, mid-value
    assert_eq!(
        LIVE.load(Ordering::SeqCst),
        before + 1,
        "the buffer the read loop is writing into must outlive the caller"
    );

    // The rest of the value lands in it, and only then is it freed.
    compio::time::sleep(Duration::from_millis(900)).await;
    assert_eq!(
        LIVE.load(Ordering::SeqCst),
        before,
        "the buffer goes back once the receive has ended"
    );
    srv.join().expect("server thread");
}
