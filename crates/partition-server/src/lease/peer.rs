//! Leases between partitions. M issues a lease; P holds data written under
//! it. Before answering P that a writer's epoch is valid, M proves it is still
//! the partition's owner (`confirm_owner`); it records which P instances it
//! told (`Registry::validate`), and before a new writer is granted they must
//! forget (`send_invalidation`) or their word must have lapsed. When M opens it
//! tells every partition of its namespace to forget what earlier instances of
//! M told them (`broadcast_open`).
//!
//! P does not cache confirmations yet (writes are not checked against these
//! leases): its handlers here only judge the instance and ack.

use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;
use std::time::{Duration, Instant};

use autumn_rpc::lease_rpc::*;
use autumn_rpc::manager_rpc::MgrRegionInfo;
use autumn_rpc::partition_rpc::{self, CODE_OK};
use autumn_rpc::{HandlerResult, StatusCode};
use autumn_stream::{ConnPool, TailOwner};
use bytes::Bytes;
use futures::channel::oneshot;

use super::registry::Invalidation;
use crate::{in_range, PartitionData};

/// What a validator's word may outlast P's own count of it (clock rates).
pub(crate) const VALIDATE_MARGIN: Duration = Duration::from_millis(500);

/// One owner probe's bound, all of it. A request that arrives while a probe
/// runs also waits for that probe and the roll a refusal starts.
const PROBE_WITHIN: Duration = Duration::from_secs(2);

/// What one owner probe found.
enum Probe {
    Confirmed,
    /// A replica of the tail refused this epoch or could not be reached.
    Refused(String),
    /// Could not probe (no tail, the base record not committed, out of time):
    /// says nothing about the replicas.
    Failed(String),
}

/// Between attempts to reach a peer.
const PEER_RETRY: Duration = Duration::from_millis(100);

/// One attempt's bound.
const PEER_CALL: Duration = Duration::from_secs(1);

// ── routes ──────────────────────────────────────────────────────────────────

struct PeerRoute {
    part_id: u64,
    start: Vec<u8>,
    end: Vec<u8>,
    addr: Option<String>,
}

/// Every partition's range and listener, from the PS's region sync (the
/// manager's table): how one partition finds another.
#[derive(Default)]
pub struct PeerRoutes {
    table: parking_lot::RwLock<Option<Table>>,
}

struct Table {
    routes: Vec<PeerRoute>,
    /// When the fetch that brought it was sent.
    fetched_at: Instant,
}

pub(crate) enum Route {
    /// Not in a table fetched after the time asked about: perhaps too new to
    /// be in it.
    Unknown,
    /// Absent from a table fetched after that time: merged away, it holds
    /// nothing.
    Gone,
    NoAddress,
    At(String),
}

fn intersects(start: &[u8], end: &[u8], other_start: &[u8], other_end: &[u8]) -> bool {
    (end.is_empty() || other_start < end) && (other_end.is_empty() || start < other_end)
}

impl PeerRoutes {
    /// The table a fetch sent at `fetched_at` brought.
    pub(crate) fn set(&self, regions: &[(u64, MgrRegionInfo)], addrs: &[(u64, String)], fetched_at: Instant) {
        let addrs: std::collections::HashMap<u64, &String> = addrs.iter().map(|(p, a)| (*p, a)).collect();
        let routes = regions
            .iter()
            .map(|(part_id, r)| {
                let (start, end) = r.rg.as_ref().map(|g| (g.start_key.clone(), g.end_key.clone())).unwrap_or_default();
                PeerRoute { part_id: *part_id, start, end, addr: addrs.get(part_id).map(|a| (*a).clone()) }
            })
            .collect();
        *self.table.write() = Some(Table { routes, fetched_at });
    }

    /// Where partition `part` is; `since`: when it was last known to exist.
    pub(crate) fn addr(&self, part: u64, since: Instant) -> Route {
        match &*self.table.read() {
            None => Route::Unknown,
            Some(t) => match t.routes.iter().find(|r| r.part_id == part) {
                None if t.fetched_at > since => Route::Gone,
                None => Route::Unknown,
                Some(PeerRoute { addr: None, .. }) => Route::NoAddress,
                Some(PeerRoute { addr: Some(a), .. }) => Route::At(a.clone()),
            },
        }
    }

    /// The partitions whose range meets `[start, end)` (empty end = no end);
    /// None before the first sync.
    pub(crate) fn meeting(&self, start: &[u8], end: &[u8]) -> Option<Vec<u64>> {
        let table = self.table.read();
        let t = table.as_ref()?;
        Some(t.routes.iter().filter(|r| intersects(start, end, &r.start, &r.end)).map(|r| r.part_id).collect())
    }
}

/// The key range of the namespace `[start, end)` lies in (`{ns}/`), or the
/// whole key space when it is not inside one.
fn namespace_of(start: &[u8], end: &[u8]) -> (Vec<u8>, Vec<u8>) {
    if let Some(slash) = start.iter().position(|&b| b == b'/') {
        let ns = start[..=slash].to_vec();
        let mut past = ns.clone();
        *past.last_mut().expect("ends in a slash") += 1;
        if !end.is_empty() && end <= past.as_slice() {
            return (ns, past);
        }
    }
    (Vec::new(), Vec::new())
}

// ── the owner probe (M) ─────────────────────────────────────────────────────

/// One probe runs at a time; requests that arrive meanwhile wait for the next
/// one: an answer covers only requests that arrived before it was sent.
#[derive(Default)]
pub(crate) struct ProberState {
    waiting: Vec<oneshot::Sender<Result<(), String>>>,
    running: bool,
}

pub(crate) type Prober = Rc<RefCell<ProberState>>;

/// Join the next probe: run by `probe` (its answer, and what to do after
/// every waiter has it), started if none runs.
async fn join_probe<F, Fut>(prober: &Prober, label: String, probe: F) -> Result<(), String>
where
    F: FnMut() -> Fut + 'static,
    Fut: std::future::Future<Output = (Result<(), String>, Option<futures::future::LocalBoxFuture<'static, ()>>)> + 'static,
{
    let rx = {
        let mut s = prober.borrow_mut();
        let (tx, rx) = oneshot::channel();
        s.waiting.push(tx);
        if !s.running {
            s.running = true;
            crate::spawn_failstop(label, run_probes(prober.clone(), probe));
        }
        rx
    };
    rx.await.unwrap_or_else(|_| Err("the partition closed".to_string()))
}

async fn run_probes<F, Fut>(prober: Prober, mut probe: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = (Result<(), String>, Option<futures::future::LocalBoxFuture<'static, ()>>)>,
{
    loop {
        let waiting = {
            let mut s = prober.borrow_mut();
            let w = std::mem::take(&mut s.waiting);
            if w.is_empty() {
                s.running = false;
                return;
            }
            w
        };
        let (answer, then) = probe().await;
        for w in waiting {
            let _ = w.send(answer.clone());
        }
        if let Some(then) = then {
            then.await;
        }
    }
}

/// Whether this partition instance is still the owner of its log: Ok, or why
/// it cannot say.
pub(crate) async fn confirm_owner(part: &Rc<RefCell<PartitionData>>) -> Result<(), String> {
    let (prober, part_id) = {
        let p = part.borrow();
        (p.prober.clone(), p.part_id)
    };
    let part = part.clone();
    join_probe(&prober, format!("lease-owner-probe[part {part_id}]"), move || {
        let part = part.clone();
        async move {
            let outcome = match compio::time::timeout(PROBE_WITHIN, probe_once(&part)).await {
                Ok(outcome) => outcome,
                Err(_) => Probe::Failed("owner probe timed out".to_string()),
            };
            match outcome {
                Probe::Confirmed => (Ok(()), None),
                Probe::Failed(m) => (Err(m), None),
                // A refusal is not proof of a newer owner (a replica with a
                // damaged `.meta` answers the same): once the waiters have
                // their answer, move the log to a fresh tail. The rightful
                // owner then answers again; a deposed one is refused the roll
                // by the manager and its partition reopens. Not while frozen:
                // a split or merge has captured where the log ends.
                Probe::Refused(m) => {
                    tracing::warn!(part_id, "lease owner probe refused ({m}); rolling the log tail");
                    let part = part.clone();
                    let roll = async move {
                        let (sc, log, frozen) = {
                            let p = part.borrow();
                            (p.stream_client.clone(), p.log_stream_id, super::frozen(&p))
                        };
                        if frozen {
                            return;
                        }
                        if let Err(e) = sc.seal_and_roll_tail(log).await {
                            tracing::warn!(part_id, error = %e, "lease owner probe: rolling the log tail failed");
                        }
                    };
                    (Err(format!("owner probe refused: {m}")), Some(Box::pin(roll) as futures::future::LocalBoxFuture<'static, ()>))
                }
            }
        }
    })
    .await
}

async fn probe_once(part: &Rc<RefCell<PartitionData>>) -> Probe {
    let (sc, log) = {
        let p = part.borrow();
        (p.stream_client.clone(), p.log_stream_id)
    };
    let mut tail = sc.worker_tail(log).await;
    if tail.is_none() {
        // No open tail of this instance's: a record makes the log worker
        // take one (a fresh extent, allocated at this epoch, when the tail
        // is sealed). Nothing is written for leases until someone asks.
        let committed = super::queue_base(&mut part.borrow_mut());
        match committed.await {
            Ok(Ok(_)) => {}
            Ok(Err(m)) => return Probe::Failed(format!("log record: {m}")),
            Err(_) => return Probe::Failed("the partition closed".to_string()),
        }
        tail = sc.worker_tail(log).await;
    }
    let Some((extent, replicas)) = tail else { return Probe::Failed("no open log tail".to_string()) };
    match sc.probe_tail_owner(extent, &replicas, PROBE_WITHIN).await {
        TailOwner::Confirmed => Probe::Confirmed,
        TailOwner::Refused(m) => Probe::Refused(m),
        TailOwner::TimedOut => Probe::Failed("owner probe timed out".to_string()),
    }
}

// ── requests ────────────────────────────────────────────────────────────────

fn out_of_range(p: &PartitionData, name: &[u8]) -> (StatusCode, String) {
    (
        StatusCode::FailedPrecondition,
        format!("lease name {:?} is not in partition {}", String::from_utf8_lossy(&name[..name.len().min(64)]), p.part_id),
    )
}

/// `MSG_LEASE_VALIDATE` (M): the owner probe first, then the verdict under
/// one borrow, so a writer revoked during the probe is never answered valid.
pub(crate) async fn validate(payload: Bytes, part: &Rc<RefCell<PartitionData>>) -> HandlerResult {
    let req: LeaseValidateReq = partition_rpc::rkyv_decode(&payload).map_err(|e| (StatusCode::InvalidArgument, e))?;
    {
        // Nothing is probed, written or rolled while a split or merge holds
        // the partition.
        let p = part.borrow();
        if super::frozen(&p) {
            return Err((StatusCode::Unavailable, "partition frozen for split/merge".to_string()));
        }
        if let Some(i) = req.items.iter().find(|i| !in_range(&p.rg, &i.name)) {
            return Err(out_of_range(&p, &i.name));
        }
    }
    confirm_owner(part).await.map_err(|m| (StatusCode::Unavailable, m))?;
    let p = &mut *part.borrow_mut();
    // Checked again: the probe awaited. A split that moved a name away is
    // FailedPrecondition, never "invalid": P asks the new owner.
    if super::frozen(p) {
        return Err((StatusCode::Unavailable, "partition frozen for split/merge".to_string()));
    }
    if let Some(i) = req.items.iter().find(|i| !in_range(&p.rg, &i.name)) {
        return Err(out_of_range(p, &i.name));
    }
    let now = Instant::now();
    let until = now + validate_ttl() + VALIDATE_MARGIN;
    let from = (req.head.from_part, req.head.from_owner_epoch);
    let items = req
        .items
        .iter()
        .map(|i| {
            let (valid, version) = p.leases.validate(&i.name, i.epoch, from, now, until);
            ValidateResult { valid, version }
        })
        .collect();
    Ok(partition_rpc::rkyv_encode(&LeaseValidateResp {
        code: CODE_OK,
        message: String::new(),
        m_owner_epoch: p.stream_client.owner_epoch(),
        items,
    }))
}

/// `MSG_LEASE_INVALIDATE` (P): an instance older than the one that was given
/// the confirmations is not it.
pub(crate) fn invalidate(payload: Bytes, part: &Rc<RefCell<PartitionData>>) -> HandlerResult {
    let req: LeaseInvalidateReq = partition_rpc::rkyv_decode(&payload).map_err(|e| (StatusCode::InvalidArgument, e))?;
    let p = part.borrow();
    let mine = p.stream_client.owner_epoch();
    if mine < req.target_owner_epoch {
        return Err((
            StatusCode::FailedPrecondition,
            format!(
                "partition {} here is an older instance (owner epoch {mine} < {})",
                p.part_id, req.target_owner_epoch
            ),
        ));
    }
    Ok(ack())
}

/// `MSG_LEASE_INVALIDATE_RANGE` (P).
pub(crate) fn invalidate_range(payload: Bytes) -> HandlerResult {
    let _req: LeaseInvalidateRangeReq =
        partition_rpc::rkyv_decode(&payload).map_err(|e| (StatusCode::InvalidArgument, e))?;
    Ok(ack())
}

fn ack() -> Bytes {
    partition_rpc::rkyv_encode(&LeaseInvalidateResp { code: CODE_OK, message: String::new() })
}

fn validate_ttl() -> Duration {
    Duration::from_millis(crate::params().lease_validate_ttl_ms.get())
}

// ── sending (M) ─────────────────────────────────────────────────────────────

/// Send one peer request until it is acked or `until` passes. True on an ack;
/// a partition that no longer exists counts as one (it holds nothing).
async fn send_until(
    pool: &ConnPool,
    routes: &PeerRoutes,
    to_part: u64,
    since: Instant,
    msg_type: u8,
    payload: Bytes,
    until: Instant,
) -> bool {
    loop {
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return false;
        }
        match routes.addr(to_part, since) {
            Route::Gone => return true,
            Route::At(addr) => {
                let answer = pool.call_timeout(&addr, msg_type, payload.clone(), left.min(PEER_CALL)).await;
                if let Ok(bytes) = answer {
                    if partition_rpc::rkyv_decode::<LeaseInvalidateResp>(&bytes).is_ok_and(|r| r.code == CODE_OK) {
                        return true;
                    }
                }
            }
            Route::Unknown | Route::NoAddress => {}
        }
        // Refused (an older instance, the partition not open yet) or not
        // reached: the routes refresh with every region sync.
        compio::time::sleep(PEER_RETRY.min(until.saturating_duration_since(Instant::now()))).await;
    }
}

/// Tell the P instances of committed drops to forget, each in the
/// background, until it acks or its word lapses; either way the new writer
/// may then be granted.
pub(crate) fn send_invalidations(part: &Rc<RefCell<PartitionData>>, invalidations: Vec<Invalidation>) {
    for inv in invalidations {
        let part = part.clone();
        let (me, my_epoch, part_id) = {
            let p = part.borrow();
            (p.part_id, p.stream_client.owner_epoch(), p.part_id)
        };
        crate::spawn_failstop(format!("lease-invalidate[part {part_id} -> {}]", inv.to.0), async move {
            let (pool, routes) = {
                let p = part.borrow();
                (p.peer_pool.clone(), p.peer_routes.clone())
            };
            let req = LeaseInvalidateReq {
                head: PeerHead { part_id: inv.to.0, from_part: me, from_owner_epoch: my_epoch },
                target_owner_epoch: inv.to.1,
                items: vec![InvalidateItem { name: inv.name.clone(), version: inv.version }],
            };
            let payload = partition_rpc::rkyv_encode(&req);
            send_until(&pool, &routes, inv.to.0, inv.since, MSG_LEASE_INVALIDATE, payload, inv.until).await;
            part.borrow_mut().leases.invalidated(&inv);
        });
    }
}

/// After an open with writer slots granted before: every partition of this
/// one's namespace forgets what earlier instances confirmed; no writer is
/// granted until all acked or a validation's lifetime passed.
pub(crate) fn broadcast_open(part: &Rc<RefCell<PartitionData>>, now: Instant) {
    let (me, my_epoch, start, end, routes) = {
        let p = part.borrow();
        (p.part_id, p.stream_client.owner_epoch(), p.rg.start_key.clone(), p.rg.end_key.clone(), p.peer_routes.clone())
    };
    let until = now + validate_ttl() + VALIDATE_MARGIN;
    let (ns_start, ns_end) = namespace_of(&start, &end);
    let targets: HashSet<u64> = match routes.meeting(&ns_start, &ns_end) {
        Some(parts) => parts.into_iter().filter(|p| *p != me).collect(),
        // No table yet: nobody can ack, so the grants wait out `until`.
        None => [u64::MAX].into(),
    };
    if targets.is_empty() {
        return;
    }
    part.borrow_mut().leases.broadcast_started(targets.clone(), until);
    let part = part.clone();
    crate::spawn_failstop(format!("lease-broadcast[part {me}]"), async move {
        // Connections of its own, closed with it.
        let pool = ConnPool::new();
        let sends = targets.into_iter().filter(|t| *t != u64::MAX).map(|to| {
            let req = LeaseInvalidateRangeReq {
                head: PeerHead { part_id: to, from_part: me, from_owner_epoch: my_epoch },
                start: start.clone(),
                end: end.clone(),
            };
            let (pool, routes, part) = (&pool, &routes, &part);
            async move {
                let payload = partition_rpc::rkyv_encode(&req);
                // Known to exist: it is in the table the targets came from.
                if send_until(pool, routes, to, now, MSG_LEASE_INVALIDATE_RANGE, payload, until).await {
                    part.borrow_mut().leases.broadcast_acked(to);
                }
            }
        });
        futures::future::join_all(sends).await;
        BROADCASTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    });
}

/// Broadcasts sent since process start (tests).
static BROADCASTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn lease_broadcasts_sent() -> u64 {
    BROADCASTS.load(std::sync::atomic::Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    /// A request that arrives while a probe is in flight is answered by the
    /// next probe, never by the one already sent; requests waiting together
    /// share one probe.
    #[test]
    fn a_probe_answers_only_what_arrived_before_it() {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let prober: Prober = Default::default();
            let started = Rc::new(Cell::new(0u32));
            let gates: Rc<RefCell<Vec<oneshot::Sender<()>>>> = Default::default();
            let probe = {
                let (started, gates) = (started.clone(), gates.clone());
                move || {
                    let n = started.get() + 1;
                    started.set(n);
                    let (tx, rx) = oneshot::channel::<()>();
                    gates.borrow_mut().push(tx);
                    async move {
                        let _ = rx.await;
                        (Ok(()), None)
                    }
                }
            };
            let first = compio::runtime::spawn({
                let (p, f) = (prober.clone(), probe.clone());
                async move { join_probe(&p, "t".into(), f).await }
            });
            compio::time::sleep(Duration::from_millis(20)).await;
            assert_eq!(started.get(), 1);
            let later: Vec<_> = (0..2)
                .map(|_| {
                    let (p, f) = (prober.clone(), probe.clone());
                    compio::runtime::spawn(async move { join_probe(&p, "t".into(), f).await })
                })
                .collect();
            compio::time::sleep(Duration::from_millis(20)).await;
            assert_eq!(started.get(), 1, "a second probe while one is in flight");
            gates.borrow_mut().remove(0).send(()).unwrap();
            first.await.unwrap().unwrap();
            compio::time::sleep(Duration::from_millis(20)).await;
            assert_eq!(started.get(), 2, "the later requests were answered by the probe already sent");
            gates.borrow_mut().remove(0).send(()).unwrap();
            for l in later {
                l.await.unwrap().unwrap();
            }
            assert_eq!(started.get(), 2, "requests that waited together share a probe");
        });
    }

    /// A partition missing from the table is gone only when the table was
    /// fetched after it was last known to exist; it may be too new for an
    /// older one.
    #[test]
    fn a_partition_missing_from_an_older_table_is_not_gone() {
        let routes = PeerRoutes::default();
        let t0 = Instant::now();
        let seen = t0 + Duration::from_millis(1);
        routes.set(&[], &[], t0);
        assert!(matches!(routes.addr(9, seen), Route::Unknown));
        routes.set(&[], &[], seen + Duration::from_millis(1));
        assert!(matches!(routes.addr(9, seen), Route::Gone));
    }

    #[test]
    fn a_range_inside_a_namespace_reaches_that_namespace_only() {
        assert_eq!(namespace_of(b"fs/\x06a", b"fs/\x06z"), (b"fs/".to_vec(), b"fs0".to_vec()));
        assert_eq!(namespace_of(b"fs/", b"fs0"), (b"fs/".to_vec(), b"fs0".to_vec()));
        // Across namespaces, unbounded, or not inside one: everything.
        assert_eq!(namespace_of(b"fs/a", b"kvc/"), (vec![], vec![]));
        assert_eq!(namespace_of(b"fs/a", b""), (vec![], vec![]));
        assert_eq!(namespace_of(b"", b"fs/"), (vec![], vec![]));
        assert!(intersects(b"fs/", b"fs0", b"fs/m", b"kvc/"));
        assert!(!intersects(b"fs/", b"fs0", b"fs0", b"kvc/"));
        assert!(intersects(b"", b"", b"a", b"b"));
    }
}
