//! The four client lease requests, served on the connection task (like a
//! read): a decision is made in memory under one borrow, and a writer-slot
//! change waits for its record to commit. Each item of a request is served on
//! its own and they run together, so the records one request needs are
//! queued together and ride one group commit.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::{Duration, Instant};

use autumn_rpc::lease_rpc::*;
use autumn_rpc::partition_rpc::{self, CODE_OK};
use autumn_rpc::StatusCode;
use bytes::Bytes;
use futures::channel::oneshot;
use futures::future::{join_all, select, Either};

use super::registry::{Acquired, ClientKey, Released};
use super::{queue, Committed};
use autumn_rpc::HandlerResult;

use crate::rpc_handlers::{check_region_epoch, get_value, lookup_live, GetOutcome, KeyRead};
use crate::{in_range, PartitionData};

/// A writer-slot condition that clears within this is waited for rather
/// than answered `LEASE_REVOKE_PENDING`.
const HOLD_UP: Duration = Duration::from_millis(100);

/// The longest long poll.
const MAX_POLL_MS: u32 = 10_000;

fn client_key(c: &ClientId) -> ClientKey {
    ClientKey { kind: c.kind, uuid: c.uuid }
}

/// The whole request is refused when the client's routing is stale: the
/// epoch moved or a name is not this partition's.
fn check_head<'a>(
    part: &Rc<RefCell<PartitionData>>,
    head: &LeaseHead,
    mut names: impl Iterator<Item = &'a [u8]>,
) -> Result<(), (StatusCode, String)> {
    let p = part.borrow();
    check_region_epoch(p.part_id, p.region_epoch, head.region_epoch)?;
    match names.find(|n| !in_range(&p.rg, n)) {
        Some(n) => Err((
            StatusCode::FailedPrecondition,
            format!("lease name {:?} is not in partition {}", String::from_utf8_lossy(&n[..n.len().min(64)]), p.part_id),
        )),
        None => Ok(()),
    }
}

/// Checked under the borrow that decides, every time, so a request that
/// waited is checked again: nothing is decided for a name a split moved away
/// since the request was admitted. The client asks again and is routed anew.
fn still_ours(p: &PartitionData, name: &[u8]) -> Result<(), String> {
    match in_range(&p.rg, name) {
        true => Ok(()),
        false => Err(format!("lease name is no longer in partition {}; refresh routing", p.part_id)),
    }
}

/// While the partition is frozen for a split or merge no grant is made (a
/// record could not be written, and the names may be about to move) and no
/// writer slot released; giving a reader back changes memory alone and is
/// done.
const FROZEN: &str = "partition frozen for split/merge; ask again";

pub(crate) async fn serve(msg_type: u8, payload: Bytes, part: &Rc<RefCell<PartitionData>>) -> HandlerResult {
    match msg_type {
        MSG_LEASE_ACQUIRE => acquire(payload, part).await,
        MSG_LEASE_RELEASE => release(payload, part).await,
        MSG_LEASE_HEARTBEAT => heartbeat(payload, part),
        MSG_LEASE_POLL => poll(payload, part).await,
        MSG_LEASE_VALIDATE => super::peer::validate(payload, part).await,
        MSG_LEASE_INVALIDATE => super::validate::invalidate(payload, part).await,
        MSG_LEASE_INVALIDATE_RANGE => super::validate::invalidate_range(payload, part).await,
        _ => Err((StatusCode::InvalidArgument, format!("not a lease request: {msg_type:#04x}"))),
    }
}

async fn acquire(payload: Bytes, part: &Rc<RefCell<PartitionData>>) -> HandlerResult {
    let req: LeaseAcquireReq = partition_rpc::rkyv_decode(&payload).map_err(|e| (StatusCode::InvalidArgument, e))?;
    check_head(part, &req.head, req.items.iter().map(|i| i.name.as_slice()))?;
    let client = client_key(&req.head.client);
    let items = join_all(req.items.iter().map(|i| acquire_one(part, client, i))).await;
    Ok(partition_rpc::rkyv_encode(&LeaseAcquireResp { code: CODE_OK, message: String::new(), items }))
}

fn answer(code: u8, message: String) -> AcquireResult {
    AcquireResult { code, message, version: 0, writer_present: false, ttl_ms: 0, eta_ms: 0, value: None }
}

enum Next {
    Granted { version: u64, writer_present: bool },
    Answer(AcquireResult),
    /// A record of this name is in flight: ask again once it ends.
    WaitTurn(Option<oneshot::Receiver<()>>),
    /// Granted once this record commits.
    Commit(Committed),
    /// A writer whose forced grace passed is being deposed: ask again once
    /// that commits.
    Depose(Committed),
    Sleep(Duration),
    /// A gate before a new writer: held once, until it may have opened.
    Gate(oneshot::Receiver<()>),
}

fn revoke_pending(eta: Duration) -> AcquireResult {
    AcquireResult { eta_ms: eta.as_millis().clamp(1, u32::MAX as u128) as u32, ..answer(LEASE_REVOKE_PENDING, String::new()) }
}

async fn acquire_one(part: &Rc<RefCell<PartitionData>>, client: ClientKey, item: &AcquireItem) -> AcquireResult {
    let mut gate_held = false;
    let (version, writer_present) = loop {
        // The grace after an open guards existing keys only.
        let in_grace = matches!(item.mode, MODE_WRITE | MODE_EXCLUSIVE) && Instant::now() < part.borrow().leases.grace_until;
        let key_exists = match in_grace {
            true => match lookup_live(part, &item.name).await {
                Ok(found) => found.is_some(),
                Err((_, m)) => return answer(LEASE_UNAVAILABLE, m),
            },
            false => false,
        };
        let next = {
            let p = &mut *part.borrow_mut();
            if super::frozen(p) {
                return answer(LEASE_UNAVAILABLE, FROZEN.to_string());
            }
            if let Err(m) = still_ours(p, &item.name) {
                return answer(LEASE_UNAVAILABLE, m);
            }
            match p.leases.acquire(&item.name, client, item.mode, item.force, key_exists, Instant::now()) {
                Acquired::Granted(g) => Next::Granted { version: g.version, writer_present: g.writer_present },
                Acquired::Record(r) => Next::Commit(queue(p, r)),
                Acquired::Depose(r) => Next::Depose(queue(p, r)),
                Acquired::Busy => Next::WaitTurn(p.leases.wait(&item.name)),
                Acquired::RevokePending { eta } if eta <= HOLD_UP => Next::Sleep(eta),
                Acquired::RevokePending { eta } => Next::Answer(revoke_pending(eta)),
                // Acks usually come within a millisecond: wait for one once.
                Acquired::AwaitGate { .. } if !gate_held => {
                    gate_held = true;
                    Next::Gate(p.leases.gate_wait())
                }
                Acquired::AwaitGate { eta } => Next::Answer(revoke_pending(eta)),
                Acquired::Conflict(what) => Next::Answer(answer(LEASE_CONFLICT, format!("refused: {what}"))),
                Acquired::InvalidMode => Next::Answer(answer(LEASE_INVALID, format!("no lease mode {}", item.mode))),
            }
        };
        match next {
            Next::Granted { version, writer_present } => break (version, writer_present),
            Next::Answer(a) => return a,
            Next::WaitTurn(turn) => {
                if let Some(turn) = turn {
                    // Ends with the record, whichever way: applied, failed or dropped.
                    turn.await.ok();
                }
            }
            Next::Commit(rx) => match rx.await {
                Ok(Ok(version)) => break (version, true),
                Ok(Err(m)) => return answer(LEASE_UNAVAILABLE, m),
                Err(_) => return answer(LEASE_UNAVAILABLE, "the partition closed before the grant committed".to_string()),
            },
            Next::Depose(rx) => match rx.await {
                Ok(Ok(_)) => {}
                Ok(Err(m)) => return answer(LEASE_UNAVAILABLE, m),
                Err(_) => return answer(LEASE_UNAVAILABLE, "the partition closed before the deposition committed".to_string()),
            },
            Next::Sleep(d) => compio::time::sleep(d).await,
            Next::Gate(opened) => {
                let _ = select(opened, Box::pin(compio::time::sleep(HOLD_UP))).await;
            }
        }
    };
    let ttl_ms = part.borrow().leases.ttl.as_millis().min(u32::MAX as u128) as u32;
    let granted = AcquireResult { version, writer_present, ttl_ms, ..answer(LEASE_OK, String::new()) };
    if !item.with_value {
        return granted;
    }
    // Read after the grant: a change committed after it reaches this holder
    // as an event, one before it is in the value.
    let read = KeyRead { key: item.name.clone(), offset: 0, length: 0, region_epoch: 0, direct: false, resolve_large: true };
    match get_value(read, part).await {
        Ok(GetOutcome::Value(v)) => AcquireResult { value: Some(v.to_vec()), ..granted },
        Ok(GetOutcome::NotFound) => {
            give_up(part, client, &item.name).await;
            answer(LEASE_NOT_FOUND, "key not found".to_string())
        }
        Ok(GetOutcome::Position(_) | GetOutcome::Declined) => unreachable!("not a direct read"),
        // Granted all the same; the holder asks again.
        Err((_, m)) => answer(LEASE_UNAVAILABLE, m),
    }
}

/// Release everything `client` holds on `name`; the version after it.
async fn release_name(part: &Rc<RefCell<PartitionData>>, client: ClientKey, name: &[u8]) -> Result<u64, String> {
    loop {
        let next = {
            let p = &mut *part.borrow_mut();
            still_ours(p, name)?;
            match p.leases.release(name, client) {
                Released::Done(version) => return Ok(version),
                // Dropped unqueued: the name's turn ends, the slot stays.
                Released::Record(_) if super::frozen(p) => return Err(FROZEN.to_string()),
                Released::Record(r) => Ok(queue(p, r)),
                Released::Busy => Err(p.leases.wait(name)),
            }
        };
        match next {
            Ok(rx) => return rx.await.unwrap_or_else(|_| Err("the partition closed before the release committed".to_string())),
            Err(Some(turn)) => {
                turn.await.ok();
            }
            Err(None) => {}
        }
    }
}

/// `with_value` found no key: the grant is taken back.
async fn give_up(part: &Rc<RefCell<PartitionData>>, client: ClientKey, name: &[u8]) {
    if let Err(e) = release_name(part, client, name).await {
        // The slot then ends with its TTL: nobody renews it.
        tracing::warn!(error = %e, "lease: a grant for a missing key could not be released");
    }
}

async fn release(payload: Bytes, part: &Rc<RefCell<PartitionData>>) -> HandlerResult {
    let req: LeaseReleaseReq = partition_rpc::rkyv_decode(&payload).map_err(|e| (StatusCode::InvalidArgument, e))?;
    check_head(part, &req.head, req.names.iter().map(Vec::as_slice))?;
    let client = client_key(&req.head.client);
    let items = join_all(req.names.iter().map(|n| async move {
        match release_name(part, client, n).await {
            Ok(version) => ReleaseResult { code: LEASE_OK, message: String::new(), version },
            Err(message) => ReleaseResult { code: LEASE_UNAVAILABLE, message, version: 0 },
        }
    }))
    .await;
    Ok(partition_rpc::rkyv_encode(&LeaseReleaseResp { code: CODE_OK, message: String::new(), items }))
}

fn heartbeat(payload: Bytes, part: &Rc<RefCell<PartitionData>>) -> HandlerResult {
    let req: LeaseHeartbeatReq = partition_rpc::rkyv_decode(&payload).map_err(|e| (StatusCode::InvalidArgument, e))?;
    check_head(part, &req.head, req.names.iter().map(Vec::as_slice))?;
    let names: Vec<&[u8]> = req.names.iter().map(Vec::as_slice).collect();
    let mut p = part.borrow_mut();
    let items = p
        .leases
        .heartbeat(client_key(&req.head.client), &names, Instant::now())
        .into_iter()
        .map(|(held, version)| HeartbeatResult { held, version })
        .collect();
    let ttl_ms = p.leases.ttl.as_millis().min(u32::MAX as u128) as u32;
    Ok(partition_rpc::rkyv_encode(&LeaseHeartbeatResp { code: CODE_OK, message: String::new(), ttl_ms, items }))
}

async fn poll(payload: Bytes, part: &Rc<RefCell<PartitionData>>) -> HandlerResult {
    let req: LeasePollReq = partition_rpc::rkyv_decode(&payload).map_err(|e| (StatusCode::InvalidArgument, e))?;
    check_head(part, &req.head, std::iter::empty())?;
    let client = client_key(&req.head.client);
    let parked = part.borrow_mut().leases.poll(client, Instant::now());
    let events = match parked {
        Ok(events) => events,
        Err(woken) => {
            let wait = Duration::from_millis(req.wait_ms.min(MAX_POLL_MS) as u64);
            match select(woken, Box::pin(compio::time::sleep(wait))).await {
                Either::Left((Ok(true), _)) => part.borrow_mut().leases.drain(client),
                // Replaced by the client's next poll, or out of time.
                _ => Vec::new(),
            }
        }
    };
    let events = events.into_iter().map(|e| LeaseEvent { name: e.name, version: e.version, kind: e.kind }).collect();
    Ok(partition_rpc::rkyv_encode(&LeasePollResp { code: CODE_OK, message: String::new(), events }))
}
