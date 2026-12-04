//! A writer slot nobody renews is dropped by the partition's expiry scan
//! (a record, then an event to its readers); a renewed one stays. Its own
//! binary: the TTL is a process-wide parameter, and a short one would expire
//! the other lease tests' holders.

mod support;

use std::time::{Duration, Instant};

use autumn_rpc::client::RpcClient;
use autumn_rpc::lease_rpc::*;
use support::leases::*;
use support::*;

const PART: u64 = 1611;
const TTL_SECS: u64 = 2;

#[test]
fn an_unrenewed_writer_is_dropped_and_a_renewed_one_kept() {
    autumn_partition_server::params().lease_ttl_secs.set(TTL_SECS);
    let mgr_addr = pick_addr();
    let en_addr = pick_addr();
    start_manager(mgr_addr);
    let dir = tempfile::tempdir().expect("tempdir");
    start_extent_node(en_addr, dir.path().to_path_buf(), 1);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.expect("mgr");
        register_node(&mgr, &en_addr.to_string(), "uuid-lease-expiry").await;
        let (l, r, m) = (create_stream(&mgr, 1).await, create_stream(&mgr, 1).await, create_stream(&mgr, 1).await);
        upsert_partition(&mgr, PART, l, r, m, b"a", b"z").await;
    });
    let ps_addr = pick_addr();
    start_partition_server(91, mgr_addr, ps_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = PsRouter::new(mgr_addr, ps_addr).client_for(PART).await;
        let quiet = acquire(&c, PART, 1, item(b"f-quiet", MODE_WRITE)).await;
        let renewed = acquire(&c, PART, 2, item(b"f-renewed", MODE_WRITE)).await;
        let reader = acquire(&c, PART, 3, item(b"f-quiet", MODE_READ)).await;
        assert_eq!((quiet.code, renewed.code, reader.code), (LEASE_OK, LEASE_OK, LEASE_OK));
        assert_eq!(quiet.ttl_ms as u64, TTL_SECS * 1000);

        // Client 2 and the reader renew; client 1 does not.
        let mut events = Vec::new();
        let end = Instant::now() + Duration::from_secs(2 * TTL_SECS + 2);
        while Instant::now() < end {
            assert!(heartbeat(&c, PART, 2, &[b"f-renewed"]).await[0].held, "a renewed writer was dropped");
            heartbeat(&c, PART, 3, &[b"f-quiet"]).await;
            events.extend(poll(&c, PART, 3, 400).await);
        }
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!((events[0].name.as_slice(), events[0].kind), (&b"f-quiet"[..], EVENT_LEASE_REVOKED));
        assert!(events[0].version > quiet.version);
        assert!(!heartbeat(&c, PART, 1, &[b"f-quiet"]).await[0].held);
        let next = acquire(&c, PART, 4, item(b"f-quiet", MODE_WRITE)).await;
        assert_eq!(next.code, LEASE_OK);
        assert!(next.version > events[0].version);
    });
}
