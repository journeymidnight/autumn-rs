//! Raw lease requests to one partition (`lease_rpc.rs`), for system tests.

use std::time::Duration;

use autumn_rpc::client::RpcClient;
use autumn_rpc::lease_rpc::*;
use autumn_rpc::partition_rpc::{rkyv_decode, rkyv_encode};

const CALL: Duration = Duration::from_secs(20);

pub fn client(n: u8) -> ClientId {
    ClientId { kind: 1, uuid: [n; 16], host: format!("client-{n}") }
}

fn head(part: u64, who: u8) -> LeaseHead {
    LeaseHead { part_id: part, region_epoch: 0, client: client(who) }
}

pub fn item(name: &[u8], mode: u8) -> AcquireItem {
    AcquireItem { name: name.to_vec(), mode, force: false, with_value: false, pending_suffix: Vec::new() }
}

pub async fn try_acquire(c: &RpcClient, part: u64, who: u8, items: Vec<AcquireItem>) -> Result<Vec<AcquireResult>, String> {
    let req = LeaseAcquireReq { head: head(part, who), items };
    let bytes = c.call_timeout(MSG_LEASE_ACQUIRE, rkyv_encode(&req), CALL).await.map_err(|e| e.to_string())?;
    Ok(rkyv_decode::<LeaseAcquireResp>(&bytes).expect("decode LeaseAcquireResp").items)
}

pub async fn acquire(c: &RpcClient, part: u64, who: u8, it: AcquireItem) -> AcquireResult {
    try_acquire(c, part, who, vec![it]).await.expect("acquire").remove(0)
}

pub async fn release(c: &RpcClient, part: u64, who: u8, name: &[u8]) -> ReleaseResult {
    let req = LeaseReleaseReq { head: head(part, who), names: vec![name.to_vec()] };
    let bytes = c.call_timeout(MSG_LEASE_RELEASE, rkyv_encode(&req), CALL).await.expect("release");
    rkyv_decode::<LeaseReleaseResp>(&bytes).expect("decode LeaseReleaseResp").items.remove(0)
}

pub async fn try_heartbeat(c: &RpcClient, part: u64, who: u8, names: &[&[u8]]) -> Result<Vec<HeartbeatResult>, String> {
    let req = LeaseHeartbeatReq { head: head(part, who), names: names.iter().map(|n| n.to_vec()).collect(), flushing: Vec::new() };
    let bytes = c.call_timeout(MSG_LEASE_HEARTBEAT, rkyv_encode(&req), CALL).await.map_err(|e| e.to_string())?;
    Ok(rkyv_decode::<LeaseHeartbeatResp>(&bytes).expect("decode LeaseHeartbeatResp").items)
}

pub async fn heartbeat(c: &RpcClient, part: u64, who: u8, names: &[&[u8]]) -> Vec<HeartbeatResult> {
    try_heartbeat(c, part, who, names).await.expect("heartbeat")
}

pub async fn poll(c: &RpcClient, part: u64, who: u8, wait_ms: u32) -> Vec<LeaseEvent> {
    let req = LeasePollReq { head: head(part, who), wait_ms };
    let bytes = c.call_timeout(MSG_LEASE_POLL, rkyv_encode(&req), CALL).await.expect("poll");
    rkyv_decode::<LeasePollResp>(&bytes).expect("decode LeasePollResp").events
}

/// `MSG_LEASE_VALIDATE` to partition `part` as if from partition instance
/// `(from_part, from_owner_epoch)`.
pub async fn try_validate(
    c: &RpcClient,
    part: u64,
    from: (u64, i64),
    items: &[(&[u8], u64)],
) -> Result<LeaseValidateResp, String> {
    let req = LeaseValidateReq {
        head: PeerHead { part_id: part, from_part: from.0, from_owner_epoch: from.1 },
        items: items.iter().map(|(n, e)| ValidateItem { name: n.to_vec(), epoch: *e }).collect(),
    };
    let bytes = c.call_timeout(MSG_LEASE_VALIDATE, rkyv_encode(&req), CALL).await.map_err(|e| e.to_string())?;
    Ok(rkyv_decode::<LeaseValidateResp>(&bytes).expect("decode LeaseValidateResp"))
}

/// Acquire until it is granted (or refused for good), retrying
/// `LEASE_REVOKE_PENDING` after its eta; the grant and how many answers
/// asked to wait.
pub async fn acquire_waiting(c: &RpcClient, part: u64, who: u8, it: AcquireItem, budget: Duration) -> (AcquireResult, u32) {
    let deadline = std::time::Instant::now() + budget;
    let mut waits = 0;
    loop {
        let r = acquire(c, part, who, it.clone()).await;
        if r.code != LEASE_REVOKE_PENDING || std::time::Instant::now() >= deadline {
            return (r, waits);
        }
        waits += 1;
        compio::time::sleep(Duration::from_millis(r.eta_ms as u64)).await;
    }
}
