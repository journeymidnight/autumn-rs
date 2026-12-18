//! A read into the caller's memory must FAIL on a refused connect, not hang.
//!
//! `ConnPool::call_into_dest` lends the caller's memory to one receive, and the
//! paired `Released` resolves only when that loan is DROPPED. The connect runs
//! before the dest is handed to the client, so a failed connect must drop the
//! dest before awaiting the release — awaiting it while this frame still owns
//! the dest can never resolve. A refused connect is ordinary on this path (a
//! dead extent node, a refused `CLIENT_AUTH`), and the direct read's whole
//! replica walk is built on getting that error back fast.
//!
//! Ablation: remove the `drop(dest)` from `ConnPool::call_into_dest`'s
//! connect-error arm and this test fails with `a refused connect must not hang`.

use std::time::Duration;

use autumn_stream::ConnPool;

#[compio::test]
async fn a_refused_connect_fails_the_read_instead_of_hanging() {
    let _ = autumn_transport::current_or_init();

    // A port nobody listens on: take one, read its number, give it back.
    let addr = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        l.local_addr().expect("local_addr").to_string()
    };
    let pool = ConnPool::new();
    let mut buf = vec![0u8; 64 << 10];
    let len = buf.len() as u64;
    // SAFETY: `buf` outlives the call, which is awaited to completion.
    let read = unsafe { autumn_stream::read_extent_value_into(&pool, &addr, 1, 1, 0, len, buf.as_mut_ptr()) };
    let r = compio::time::timeout(Duration::from_secs(10), read).await.expect("a refused connect must not hang");
    assert!(r.is_err(), "a refused connect is an error: {r:?}");
}
