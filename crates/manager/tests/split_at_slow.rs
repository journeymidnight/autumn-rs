//! `ClusterClient::split_at` (namespace-create's cut) is not idempotent: a
//! second send of a split that committed is refused at its own boundary, or
//! meets the first still running. So a split is sent once, waits the full
//! RPC timeout rather than the first-attempt one, and a send with no answer
//! is `OutcomeUnknown`. The PS's split-commit pause holds the split past the
//! client's timeouts.

mod support;

use std::sync::Mutex;
use std::time::Duration;

use autumn_client::{AutumnError, ClusterClient};
use autumn_rpc::client::RpcClient;

use support::*;

/// The split commit pause is process-global.
static SERIAL: Mutex<()> = Mutex::new(());

const PART: u64 = 41;

async fn cluster() -> (ClusterClient, [tempfile::TempDir; 2]) {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let (n1, n2) = (pick_addr(), pick_addr());
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    start_extent_node(n1, d1.path().to_path_buf(), 1);
    start_extent_node(n2, d2.path().to_path_buf(), 2);
    let mgr = RpcClient::connect(mgr_addr).await.unwrap();
    register_two_nodes(&mgr, n1, n2, 40).await;
    let (log, row, meta) = create_three_streams(&mgr).await;
    upsert_partition(&mgr, PART, log, row, meta, b"a", b"z").await;
    let ps_addr = pick_addr();
    start_partition_server(41, mgr_addr, ps_addr);
    let ps = RpcClient::connect(ps_addr).await.unwrap();
    ps_put(&ps, PART, b"b", b"v").await;
    let client = ClusterClient::connect_admin(&mgr_addr.to_string()).await.unwrap();
    (client, [d1, d2])
}

/// Holds the next split at its commit for `hold`, running `split_at` meanwhile.
async fn held_split(client: &ClusterClient, hold: Duration) -> Result<(), AutumnError> {
    let parked0 = autumn_partition_server::split_commit_parked_count();
    autumn_partition_server::set_split_commit_pause(true);
    let release = async {
        poll_until(Duration::from_secs(20), Duration::from_millis(5), || {
            autumn_partition_server::split_commit_parked_count() > parked0
        })
        .await;
        compio::time::sleep(hold).await;
        autumn_partition_server::set_split_commit_pause(false);
    };
    let (r, ()) = futures::join!(client.split_at(PART, Some(b"m".to_vec())), release);
    r
}

async fn m_is_a_boundary(client: &ClusterClient) -> bool {
    for _ in 0..100 {
        client.refresh_regions().await.unwrap();
        let parts = client.all_partitions_with_range().await.unwrap();
        if parts.iter().any(|(_, _, start, _)| start.as_slice() == b"m") {
            return true;
        }
        compio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// Slower than the first-attempt timeout, well inside the RPC timeout: the
/// caller gets the split's own answer. Resent at the first-attempt timeout, the
/// second send met the first still running ("split already in progress").
#[test]
fn a_split_slower_than_the_first_attempt_timeout_gets_its_answer() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (client, _dirs) = cluster().await;
        client.set_first_attempt_timeout(Some(Duration::from_millis(100)));
        client.set_rpc_timeout(Duration::from_secs(10));
        let r = held_split(&client, Duration::from_millis(800)).await;
        assert!(r.is_ok(), "{r:?}");
        assert!(m_is_a_boundary(&client).await);
    });
}

/// No answer within the RPC timeout: `OutcomeUnknown`, and the split is not
/// sent again — the one sent lands once released.
#[test]
fn a_split_with_no_answer_is_an_unknown_outcome() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (client, _dirs) = cluster().await;
        client.set_rpc_timeout(Duration::from_millis(300));
        let r = held_split(&client, Duration::from_millis(1500)).await;
        assert!(matches!(r, Err(AutumnError::OutcomeUnknown(_))), "{r:?}");
        client.set_rpc_timeout(Duration::from_secs(10));
        assert!(m_is_a_boundary(&client).await);
    });
}
