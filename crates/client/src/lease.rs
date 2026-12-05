//! Leases issued by partition servers (`autumn_rpc::lease_rpc`).
//!
//! A lease is named like a key (the fs names a file's lease by its inode key)
//! and issued by the partition the name falls in. The names go through the
//! client's namespace binding like keys, are grouped by partition, and each
//! partition gets one request; every item is answered on its own. A group
//! whose routing was stale (a split, a move) or whose reply was lost is
//! grouped and sent again: every request is idempotent for one holder (asking
//! for a mode held renews it at the same version, releasing what is not held
//! does nothing). Otherwise only an answer that says "ask again" is asked
//! again.
//!
//! Heartbeats renew; a long poll per partition brings events (a writer closed,
//! a lease revoked or about to be). An inbox lives in the partition's memory:
//! a reopen (restart, move, merge; a split's new right half starts empty)
//! loses it with the reader registrations, and the next poll answers as
//! usual. The holder's next heartbeat tells it (`held` false for what it
//! read); until then a writer closing elsewhere is not pushed, the window the
//! design accepts. A caller should group its holdings by partition anew for
//! each round, so names a split moved are polled where they are now.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::{Duration, Instant};

use autumn_rpc::client::Lane;
use autumn_rpc::lease_rpc::*;
use autumn_rpc::partition_rpc::{rkyv_decode, rkyv_encode};
use bytes::Bytes;

use crate::{may_have_applied, AutumnError, ClusterClient};

/// This process as a lease holder. One per client process (a mount, a
/// gateway, a Python handle): the partition keys holdings and inboxes by its
/// kind and uuid; `host` is diagnostic.
#[derive(Clone, Debug)]
pub struct LeaseHolder {
    id: ClientId,
}

impl LeaseHolder {
    pub fn new(kind: u8, host: impl Into<String>) -> Self {
        LeaseHolder { id: ClientId { kind, uuid: *uuid::Uuid::new_v4().as_bytes(), host: host.into() } }
    }

    pub fn id(&self) -> &ClientId {
        &self.id
    }
}

/// One name to acquire. `name` is relative to the client's binding.
#[derive(Clone, Debug)]
pub struct Want {
    pub name: Vec<u8>,
    pub mode: u8,
    /// Depose another client's WRITE after its grace (WRITE only).
    pub force: bool,
    /// Also return the value of the key `name`; nothing is granted when it
    /// does not exist.
    pub with_value: bool,
    /// Non-empty: after the grant, the partition reads the keys under
    /// `name ++ pending_suffix`; any found take a grant other than
    /// `MODE_EXCLUSIVE` back (`Grant::SettleFirst`).
    pub pending_suffix: Vec<u8>,
}

impl Want {
    pub fn new(name: impl Into<Vec<u8>>, mode: u8) -> Self {
        Want { name: name.into(), mode, force: false, with_value: false, pending_suffix: Vec::new() }
    }
}

/// Keys found under a `pending_suffix`, relative to the binding.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Pending {
    pub keys: Vec<(Vec<u8>, Vec<u8>)>,
    /// The range is not all in the answering partition: read it across
    /// partitions, `keys` may miss some.
    pub partial: bool,
}

/// What a partition answered for one name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Grant {
    Granted {
        /// A writer's lease epoch (what its writes carry); for a reader a hint.
        version: u64,
        writer_present: bool,
        ttl: Duration,
        /// With `with_value`: the key's value.
        value: Option<Vec<u8>>,
        /// With `pending_suffix` (an EXCLUSIVE grant): the keys found.
        pending: Pending,
    },
    /// With `pending_suffix`: keys were found (or the range is split), and
    /// nothing is granted. Settle them under `MODE_EXCLUSIVE`, then ask again.
    SettleFirst(Pending),
    /// Another client's holding refuses it.
    Conflict(String),
    /// Ask again after this.
    RevokePending(Duration),
    /// `with_value` and the key does not exist.
    NotFound,
    /// Not settled; ask again (asking for what is held renews it).
    Unavailable(String),
    /// The request itself is wrong (or carries a code this client does not
    /// know).
    Invalid(String),
}

/// An event from a partition's inbox. `name` is relative to the binding;
/// `version` is the name's version, or for `EVENT_WILL_REVOKE_IN` the grace
/// in milliseconds. `EVENT_META_CHANGED` (events were lost: everything held
/// in that partition must be read again) has an empty name; tell it apart by
/// `kind`, since a lease named by the binding's root is empty too.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub name: Vec<u8>,
    pub version: u64,
    pub kind: u8,
}

/// The longest a long poll waits.
pub const MAX_POLL: Duration = Duration::from_millis(10_000);

/// How long to wait before asking again for an item answered "unavailable".
const UNAVAILABLE_AGAIN: Duration = Duration::from_millis(100);

/// A frame-level failure that a refreshed routing can cure: a stale region
/// epoch or a name outside the partition (`PreconditionFailed`), a partition
/// not on that server (`NotFound`), an unreachable or overloaded server.
/// Anything else is each item's answer.
fn reroute(e: &AutumnError) -> bool {
    matches!(
        e,
        AutumnError::PreconditionFailed(_)
            | AutumnError::NotFound
            | AutumnError::ConnectionError(_)
            | AutumnError::RoutingError(_)
    )
}

/// One error per item from a group's error: permission, namespace, invalid
/// argument, server error and wire refusal keep their class, the rest are
/// connection errors.
fn each_item(e: AutumnError) -> impl Fn() -> AutumnError {
    let (class, msg): (fn(String) -> AutumnError, String) = match e {
        AutumnError::PermissionDenied(m) => (AutumnError::PermissionDenied, m),
        AutumnError::NamespaceUnknown(m) => (AutumnError::NamespaceUnknown, m),
        AutumnError::InvalidArgument(m) => (AutumnError::InvalidArgument, m),
        AutumnError::ServerError(m) => (AutumnError::ServerError, m),
        AutumnError::WireVersionRefused(m) => (AutumnError::WireVersionRefused, m),
        other => (AutumnError::ConnectionError, other.to_string()),
    };
    move || class(msg.clone())
}

fn to_autumn(e: anyhow::Error) -> AutumnError {
    e.downcast::<AutumnError>().unwrap_or_else(|e| AutumnError::ConnectionError(e.to_string()))
}

/// How long to sleep before the next item is due, with `left` of the
/// budget: never past the budget. `None`: nothing due, or no budget left.
fn next_ask(due: &[Option<Instant>], now: Instant, left: Duration) -> Option<Duration> {
    let soonest = due.iter().flatten().min()?;
    (!left.is_zero()).then(|| soonest.saturating_duration_since(now).min(left))
}

/// Asks `ask` again for each item `again` picks out of `out`, when its own
/// wait is due, until `budget` from `start` runs out; then the last answers
/// stand. The budget bounds when an item is asked again, not how long a call
/// takes.
async fn ask_until<T, Fut>(
    mut out: Vec<Result<T, AutumnError>>,
    start: Instant,
    budget: Duration,
    again: fn(&Result<T, AutumnError>) -> Option<Duration>,
    ask: impl Fn(Vec<usize>) -> Fut,
) -> Vec<Result<T, AutumnError>>
where
    Fut: Future<Output = Vec<Result<T, AutumnError>>>,
{
    let now = Instant::now();
    let mut due: Vec<Option<Instant>> = out.iter().map(|r| again(r).map(|w| now + w)).collect();
    while let Some(wait) = next_ask(&due, Instant::now(), budget.saturating_sub(start.elapsed())) {
        compio::time::sleep(wait).await;
        let now = Instant::now();
        let subset: Vec<usize> = (0..due.len()).filter(|&i| due[i].is_some_and(|d| d <= now)).collect();
        if subset.is_empty() {
            // The budget cut the sleep short.
            continue;
        }
        let answers = ask(subset.clone()).await;
        let now = Instant::now();
        for (i, r) in subset.into_iter().zip(answers) {
            due[i] = again(&r).map(|w| now + w);
            out[i] = r;
        }
    }
    out
}

fn acquire_again(r: &Result<Grant, AutumnError>) -> Option<Duration> {
    match r {
        Ok(Grant::RevokePending(eta)) => Some(*eta),
        Ok(Grant::Unavailable(_)) => Some(UNAVAILABLE_AGAIN),
        _ => None,
    }
}

/// A release item's answer: "unavailable" (frozen for a split or merge, the
/// name moved meanwhile, or the record not committed) is asked again; any
/// other code is the item's error.
enum Released {
    Done(u64),
    Again(String),
    Refused(String),
}

fn release_again(r: &Result<Released, AutumnError>) -> Option<Duration> {
    matches!(r, Ok(Released::Again(_))).then_some(UNAVAILABLE_AGAIN)
}

impl ClusterClient {
    /// The partition a (relative) lease name is in, from the routing cache.
    pub async fn lease_partition(&self, name: &[u8]) -> Result<u64, AutumnError> {
        let bound = self.binding().bind_key(name)?;
        self.resolve_key(&bound).await.map(|(p, _)| p).map_err(|e| AutumnError::RoutingError(e.to_string()))
    }

    /// Send `bound` names grouped by partition: `build` makes a group's
    /// request (part, region epoch, the group's indices), `decode` its answer
    /// (one result per index, in order). A group whose routing was stale is
    /// grouped again after a refresh.
    async fn lease_grouped<T>(
        &self,
        msg_type: u8,
        bound: &[Vec<u8>],
        build: impl Fn(u64, u64, &[usize]) -> Bytes,
        decode: impl Fn(&[u8], usize) -> Result<Vec<T>, AutumnError>,
    ) -> Vec<Result<T, AutumnError>> {
        let mut out: Vec<Option<Result<T, AutumnError>>> = (0..bound.len()).map(|_| None).collect();
        let mut pending: Vec<usize> = (0..bound.len()).collect();
        let mut attempt = 0u32;
        let mut last_err = None;
        loop {
            let mut groups: BTreeMap<u64, (String, Vec<usize>)> = BTreeMap::new();
            let mut again = Vec::new();
            let mut refreshed = false;
            for &i in &pending {
                let mut route = self.lookup_key(&bound[i]);
                if route.is_none() && !refreshed && attempt == 0 {
                    // Once, on the first round (later rounds follow a refresh):
                    // the names after it find the cache filled.
                    refreshed = true;
                    if let Err(e) = self.refresh_regions().await {
                        last_err = Some(e.to_string());
                    }
                    route = self.lookup_key(&bound[i]);
                }
                match route {
                    Some((part, addr)) => groups.entry(part).or_insert_with(|| (addr, Vec::new())).1.push(i),
                    None => {
                        last_err.get_or_insert_with(|| "no partition holds the lease name".to_string());
                        again.push(i);
                    }
                }
            }
            let timeout = self.first_attempt_effective_timeout(attempt);
            let sends = groups.into_iter().map(|(part, (addr, idx))| {
                let payload = build(part, self.lookup_epoch_for_part(part), &idx);
                let decode = &decode;
                async move {
                    let answer = match self.ps_call_on(Lane::Urgent, &addr, msg_type, payload, timeout).await {
                        Ok(bytes) => decode(&bytes, idx.len()),
                        Err(e) => Err(to_autumn(e)),
                    };
                    (idx, answer)
                }
            });
            for (idx, answer) in futures::future::join_all(sends).await {
                match answer {
                    Ok(items) => {
                        for (i, item) in idx.into_iter().zip(items) {
                            out[i] = Some(Ok(item));
                        }
                    }
                    Err(e) if reroute(&e) => {
                        last_err = Some(e.to_string());
                        again.extend(idx);
                    }
                    Err(e) => {
                        let each = each_item(e);
                        for i in idx {
                            out[i] = Some(Err(each()));
                        }
                    }
                }
            }
            pending = again;
            if pending.is_empty() || !self.refresh_and_backoff(&mut attempt).await {
                break;
            }
        }
        out.into_iter()
            .map(|r| r.unwrap_or_else(|| Err(self.routing_exhausted("lease request", attempt, last_err.clone()))))
            .collect()
    }

    fn bind_all(&self, names: impl Iterator<Item = impl AsRef<[u8]>>) -> Result<Vec<Vec<u8>>, AutumnError> {
        names.map(|n| self.binding().bind_key(n.as_ref())).collect()
    }

    /// Ask for every `want`; one answer each, in order. An error, or
    /// `Unavailable` (a `with_value` read can fail after the grant), leaves a
    /// name's state unknown: release it (releasing what is not held does
    /// nothing) or let it lapse.
    pub async fn lease_acquire(&self, holder: &LeaseHolder, wants: &[Want]) -> Vec<Result<Grant, AutumnError>> {
        let bound = match self.bind_all(wants.iter().map(|w| &w.name)) {
            Ok(b) => b,
            Err(e) => {
                let each = each_item(e);
                return wants.iter().map(|_| Err(each())).collect();
            }
        };
        let build = |part: u64, region_epoch: u64, idx: &[usize]| {
            rkyv_encode(&LeaseAcquireReq {
                head: LeaseHead { part_id: part, region_epoch, client: holder.id.clone() },
                items: idx
                    .iter()
                    .map(|&i| AcquireItem {
                        name: bound[i].clone(),
                        mode: wants[i].mode,
                        force: wants[i].force,
                        with_value: wants[i].with_value,
                        pending_suffix: wants[i].pending_suffix.clone(),
                    })
                    .collect(),
            })
        };
        let decode = |bytes: &[u8], n: usize| {
            let resp: LeaseAcquireResp = rkyv_decode(bytes).map_err(AutumnError::ServerError)?;
            answer_count(resp.items.len(), n)?;
            Ok(resp.items.into_iter().map(|r| grant_of(r, |k| self.binding().strip(k))).collect())
        };
        self.lease_grouped(MSG_LEASE_ACQUIRE, &bound, build, decode).await
    }

    /// `lease_acquire`, asking again for each name answered `RevokePending`
    /// (after its eta) or `Unavailable` (after 100 ms) until `budget` runs
    /// out; then its last answer stands.
    pub async fn lease_acquire_waiting(
        &self,
        holder: &LeaseHolder,
        wants: &[Want],
        budget: Duration,
    ) -> Vec<Result<Grant, AutumnError>> {
        let start = Instant::now();
        let first = self.lease_acquire(holder, wants).await;
        let ask = |subset: Vec<usize>| {
            let wants: Vec<Want> = subset.iter().map(|&i| wants[i].clone()).collect();
            async move { self.lease_acquire(holder, &wants).await }
        };
        ask_until(first, start, budget, acquire_again, ask).await
    }

    /// Give up everything held on each name; the name's version after it. A
    /// name answered "unavailable" (its partition frozen for a split or
    /// merge, the name moved meanwhile, or the record not committed) is asked
    /// again every 100 ms until `budget` runs out.
    pub async fn lease_release(
        &self,
        holder: &LeaseHolder,
        names: &[impl AsRef<[u8]>],
        budget: Duration,
    ) -> Vec<Result<u64, AutumnError>> {
        let bound = match self.bind_all(names.iter()) {
            Ok(b) => b,
            Err(e) => {
                let each = each_item(e);
                return names.iter().map(|_| Err(each())).collect();
            }
        };
        let decode = |bytes: &[u8], n: usize| {
            let resp: LeaseReleaseResp = rkyv_decode(bytes).map_err(AutumnError::ServerError)?;
            answer_count(resp.items.len(), n)?;
            Ok(resp
                .items
                .into_iter()
                .map(|r| match r.code {
                    LEASE_OK => Released::Done(r.version),
                    LEASE_UNAVAILABLE => Released::Again(r.message),
                    code => Released::Refused(format!("lease code {code}: {}", r.message)),
                })
                .collect())
        };
        let (bound, decode) = (&bound, &decode);
        let release = |subset: Vec<usize>| async move {
            let names: Vec<Vec<u8>> = subset.iter().map(|&i| bound[i].clone()).collect();
            let build = |part: u64, region_epoch: u64, idx: &[usize]| {
                rkyv_encode(&LeaseReleaseReq {
                    head: LeaseHead { part_id: part, region_epoch, client: holder.id.clone() },
                    names: idx.iter().map(|&i| names[i].clone()).collect(),
                })
            };
            self.lease_grouped(MSG_LEASE_RELEASE, &names, build, decode).await
        };
        let start = Instant::now();
        let first = release((0..bound.len()).collect()).await;
        ask_until(first, start, budget, release_again, &release)
            .await
            .into_iter()
            .map(|r| match r {
                Ok(Released::Done(version)) => Ok(version),
                Ok(Released::Again(why)) => Err(AutumnError::ConnectionError(why)),
                Ok(Released::Refused(why)) => Err(AutumnError::ServerError(why)),
                Err(e) => Err(e),
            })
            .collect()
    }

    /// Renew what this holder holds on each name: (still held, version).
    pub async fn lease_heartbeat(&self, holder: &LeaseHolder, names: &[impl AsRef<[u8]>]) -> Vec<Result<(bool, u64), AutumnError>> {
        self.lease_heartbeat_flushing(holder, names, &[]).await
    }

    /// `lease_heartbeat`, saying for `flushing[i]` whether this holder is
    /// being recalled from `names[i]` and still commits to it (a directory
    /// delegation): that moves the recall's deadline on.
    pub async fn lease_heartbeat_flushing(
        &self,
        holder: &LeaseHolder,
        names: &[impl AsRef<[u8]>],
        flushing: &[bool],
    ) -> Vec<Result<(bool, u64), AutumnError>> {
        let bound = match self.bind_all(names.iter()) {
            Ok(b) => b,
            Err(e) => {
                let each = each_item(e);
                return names.iter().map(|_| Err(each())).collect();
            }
        };
        let build = |part: u64, region_epoch: u64, idx: &[usize]| {
            rkyv_encode(&LeaseHeartbeatReq {
                head: LeaseHead { part_id: part, region_epoch, client: holder.id.clone() },
                names: idx.iter().map(|&i| bound[i].clone()).collect(),
                flushing: idx.iter().filter(|&&i| flushing.get(i).copied().unwrap_or(false)).map(|&i| bound[i].clone()).collect(),
            })
        };
        let decode = |bytes: &[u8], n: usize| {
            let resp: LeaseHeartbeatResp = rkyv_decode(bytes).map_err(AutumnError::ServerError)?;
            answer_count(resp.items.len(), n)?;
            Ok(resp.items.into_iter().map(|h| (h.held, h.version)).collect())
        };
        self.lease_grouped(MSG_LEASE_HEARTBEAT, &bound, build, decode).await
    }

    /// Long poll of this holder's inbox in partition `part`, waiting up to
    /// `wait` (at most `MAX_POLL`) for an event. A refusal a routing refresh
    /// can cure (stale epoch, partition moved, nothing sent) drained nothing
    /// and is sent again after one; an error means events may have been lost
    /// (the reply of a poll that drained them never came, or the partition is
    /// gone): treat everything held in it as stale.
    pub async fn lease_poll(&self, holder: &LeaseHolder, part: u64, wait: Duration) -> Result<Vec<Event>, AutumnError> {
        let wait = wait.min(MAX_POLL);
        // The answer may take the whole wait.
        let timeout = Some(wait + Duration::from_secs(5));
        let mut attempt = 0u32;
        let bytes = loop {
            let addr = self.resolve_part_id(part).await.map_err(|e| AutumnError::RoutingError(e.to_string()))?;
            let req = LeasePollReq {
                head: LeaseHead { part_id: part, region_epoch: self.lookup_epoch_for_part(part), client: holder.id.clone() },
                wait_ms: wait.as_millis() as u32,
            };
            let e = match self.ps_call_on(Lane::Urgent, &addr, MSG_LEASE_POLL, rkyv_encode(&req), timeout).await {
                Ok(bytes) => break bytes,
                Err(e) => e,
            };
            let lost = may_have_applied(&e);
            let e = to_autumn(e);
            if lost || !reroute(&e) || !self.refresh_and_backoff(&mut attempt).await {
                return Err(e);
            }
        };
        let resp: LeasePollResp = rkyv_decode(&bytes).map_err(AutumnError::ServerError)?;
        if resp.code != autumn_rpc::partition_rpc::CODE_OK {
            return Err(AutumnError::ServerError(resp.message));
        }
        Ok(resp
            .events
            .into_iter()
            .map(|e| Event { name: if e.name.is_empty() { e.name } else { self.binding().strip(e.name) }, version: e.version, kind: e.kind })
            .collect())
    }
}

fn answer_count(got: usize, want: usize) -> Result<(), AutumnError> {
    match got == want {
        true => Ok(()),
        false => Err(AutumnError::ServerError(format!("lease answer has {got} items for {want} names"))),
    }
}

fn grant_of(r: AcquireResult, strip: impl Fn(Vec<u8>) -> Vec<u8>) -> Grant {
    let pending = Pending { keys: r.pending.into_iter().map(|(k, v)| (strip(k), v)).collect(), partial: r.pending_partial };
    match r.code {
        LEASE_OK => Grant::Granted {
            version: r.version,
            writer_present: r.writer_present,
            ttl: Duration::from_millis(r.ttl_ms as u64),
            value: r.value,
            pending,
        },
        LEASE_SETTLE_FIRST => Grant::SettleFirst(pending),
        LEASE_CONFLICT => Grant::Conflict(r.message),
        LEASE_REVOKE_PENDING => Grant::RevokePending(Duration::from_millis(r.eta_ms.max(1) as u64)),
        LEASE_NOT_FOUND => Grant::NotFound,
        LEASE_UNAVAILABLE => Grant::Unavailable(r.message),
        LEASE_INVALID => Grant::Invalid(r.message),
        code => Grant::Invalid(format!("unknown lease code {code}: {}", r.message)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_next_ask_never_waits_past_the_budget() {
        let now = Instant::now();
        let due = [Some(now + Duration::from_millis(5)), None, Some(now + Duration::from_millis(9))];
        // Less than a millisecond left: wait what is left.
        assert_eq!(next_ask(&due, now, Duration::from_micros(400)), Some(Duration::from_micros(400)));
        assert_eq!(next_ask(&due, now, Duration::from_secs(1)), Some(Duration::from_millis(5)));
        assert_eq!(next_ask(&due, now + Duration::from_millis(7), Duration::from_secs(1)), Some(Duration::ZERO));
        assert_eq!(next_ask(&due, now, Duration::ZERO), None);
        assert_eq!(next_ask(&due[1..2], now, Duration::from_secs(1)), None);
    }

    /// An item waiting out a long eta is not asked again each time another
    /// item's short wait comes due, and each answer lands at its own index.
    #[compio::test]
    async fn each_item_is_asked_again_when_its_own_wait_is_due() {
        use std::cell::RefCell;
        let start = Instant::now();
        let first = vec![Ok(Grant::RevokePending(Duration::from_millis(300))), Ok(Grant::Unavailable(String::new()))];
        let asked: RefCell<Vec<(Duration, Vec<usize>)>> = RefCell::new(Vec::new());
        let ask = |subset: Vec<usize>| {
            asked.borrow_mut().push((start.elapsed(), subset.clone()));
            let rounds = asked.borrow().len();
            let answers: Vec<Result<Grant, AutumnError>> = subset
                .iter()
                .map(|&i| match (i, rounds) {
                    (1, r) if r < 3 => Ok(Grant::Unavailable(String::new())),
                    (i, _) => Ok(Grant::Granted { version: i as u64 + 10, writer_present: false, ttl: Duration::ZERO, value: None, pending: Pending::default() }),
                })
                .collect();
            async move { answers }
        };
        let out = ask_until(first, start, Duration::from_secs(5), acquire_again, ask).await;
        assert!(matches!(out[0], Ok(Grant::Granted { version: 10, .. })), "{:?}", out[0]);
        assert!(matches!(out[1], Ok(Grant::Granted { version: 11, .. })), "{:?}", out[1]);
        let asked = asked.into_inner();
        let item0: Vec<Duration> = asked.iter().filter(|(_, s)| s.contains(&0)).map(|(t, _)| *t).collect();
        assert_eq!(item0.len(), 1, "{asked:?}");
        assert!(item0[0] >= Duration::from_millis(300), "{asked:?}");
    }

    /// Items still waiting when the budget ends keep their last answer, and
    /// the budget includes the first call.
    #[compio::test]
    async fn the_budget_ends_the_asking() {
        let start = Instant::now();
        compio::time::sleep(Duration::from_millis(200)).await;
        let first = vec![Ok(Grant::Unavailable("frozen".to_string()))];
        let asks = std::cell::Cell::new(0);
        let ask = |subset: Vec<usize>| {
            asks.set(asks.get() + 1);
            let answers: Vec<Result<Grant, AutumnError>> =
                subset.iter().map(|_| Ok(Grant::Unavailable("frozen".to_string()))).collect();
            async move { answers }
        };
        let out = ask_until(first, start, Duration::from_millis(450), acquire_again, ask).await;
        assert!(matches!(out[0], Ok(Grant::Unavailable(_))), "{:?}", out[0]);
        let took = start.elapsed();
        // From entry instead of `start`: 650 ms and four asks.
        assert!(took >= Duration::from_millis(450) && took < Duration::from_millis(600), "{took:?}");
        assert!((1..=3).contains(&asks.get()), "asked {} times", asks.get());
    }

    #[test]
    fn an_unknown_code_is_not_asked_again() {
        let r = AcquireResult {
            code: 99,
            message: "new".to_string(),
            version: 0,
            writer_present: false,
            ttl_ms: 0,
            eta_ms: 0,
            value: None,
            pending: Vec::new(),
            pending_partial: false,
        };
        let g = grant_of(r, |k| k);
        assert!(matches!(&g, Grant::Invalid(m) if m.contains("99")), "{g:?}");
        assert_eq!(acquire_again(&Ok(g)), None);
    }
}
