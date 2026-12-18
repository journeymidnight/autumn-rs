//! `ConnPool::call_into_owned` — the receive the SST block cache reads with on
//! TCP: the value lands in memory the caller keeps, so nothing is copied out of
//! a pool buffer afterwards. What this pins is the contract the cache depends
//! on: the exact bytes for a value that fits, the spill buffer's bytes for one
//! that does not, and a refusal's code instead of bytes.

mod test_helpers;

use std::time::Duration;

use autumn_stream::conn_pool::ConnPool;
use autumn_stream::extent_rpc::*;
use test_helpers::{pick_addr, start_node, TestConn};

/// One block-sized value, read into the caller's own memory.
#[compio::test]
async fn an_owned_read_lands_the_exact_value() {
    let dir = tempfile::tempdir().expect("tempdir");
    let addr = pick_addr();
    let node = start_node(dir.path(), addr).await;
    let conn = TestConn::new(addr);
    let extent_id: u64 = 4242;
    assert_eq!(conn.alloc_extent(extent_id).await.code, CODE_OK);

    // ~62 KiB: an SST block of 4 KiB values, the size this path exists for,
    // and under TCP's receive-into-pool threshold.
    let len = 62 * 1024usize;
    let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    assert_eq!(conn.append(extent_id, 1, 0, 0, payload.clone()).await.code, CODE_OK);
    node.test_seal_local(extent_id, len as u64, 1).await.expect("seal");

    let pool = ConnPool::new();
    let req = rkyv_encode(&ReadReq::new(extent_id, 1, 0, len as u64, READ_EXACT, PayloadRef::in_dat()));
    let got = pool
        .call_into_owned(&addr.to_string(), MSG_READ, req, len, Duration::from_secs(10))
        .await
        .expect("owned read");
    assert_eq!(got.code, CODE_OK, "{}", String::from_utf8_lossy(&got.ctrl));
    assert_eq!(got.value.len(), len);
    assert_eq!(&got.value[..], &payload[..]);
}

/// A value longer than the memory lent comes back whole, from the spill
/// buffer — the caller never gets a silently truncated value.
#[compio::test]
async fn a_value_past_the_lent_memory_comes_back_whole() {
    let dir = tempfile::tempdir().expect("tempdir");
    let addr = pick_addr();
    let node = start_node(dir.path(), addr).await;
    let conn = TestConn::new(addr);
    let extent_id: u64 = 4243;
    assert_eq!(conn.alloc_extent(extent_id).await.code, CODE_OK);

    let len = 8 * 1024usize;
    let payload: Vec<u8> = (0..len).map(|i| (i % 97) as u8).collect();
    assert_eq!(conn.append(extent_id, 1, 0, 0, payload.clone()).await.code, CODE_OK);
    node.test_seal_local(extent_id, len as u64, 1).await.expect("seal");

    // Ask the node for every byte (to-end) while lending room for half of it.
    let pool = ConnPool::new();
    let req = rkyv_encode(&ReadReq::new(extent_id, 1, 0, 0, READ_TO_END, PayloadRef::in_dat()));
    let got = pool
        .call_into_owned(&addr.to_string(), MSG_READ, req, len / 2, Duration::from_secs(10))
        .await
        .expect("owned read");
    assert_eq!(got.code, CODE_OK, "{}", String::from_utf8_lossy(&got.ctrl));
    assert_eq!(&got.value[..], &payload[..], "the whole value, not the lent prefix");
}

/// A refused read answers with its code and no bytes, so the caller falls back
/// to the copy path instead of caching a short block.
#[compio::test]
async fn a_refused_owned_read_carries_its_code() {
    let dir = tempfile::tempdir().expect("tempdir");
    let addr = pick_addr();
    let node = start_node(dir.path(), addr).await;
    let conn = TestConn::new(addr);
    let extent_id: u64 = 4244;
    assert_eq!(conn.alloc_extent(extent_id).await.code, CODE_OK);

    let len = 4096usize;
    assert_eq!(conn.append(extent_id, 1, 0, 0, vec![7u8; len]).await.code, CODE_OK);
    // Sealed at eversion 5: a read at the stale eversion must be refused.
    node.test_seal_local(extent_id, len as u64, 5).await.expect("seal");

    let pool = ConnPool::new();
    let req = rkyv_encode(&ReadReq::new(extent_id, 1, 0, len as u64, READ_EXACT, PayloadRef::in_dat()));
    let got = pool
        .call_into_owned(&addr.to_string(), MSG_READ, req, len, Duration::from_secs(10))
        .await
        .expect("owned read");
    assert_eq!(got.code, CODE_EVERSION_MISMATCH);
    assert!(got.value.is_empty(), "a refusal carries no value");
}
