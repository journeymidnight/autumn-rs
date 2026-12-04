//! A data partition's side of leases. A write under a lease another
//! partition (M) issues is accepted only on M's word that its epoch is the
//! name's writer slot. The word is asked for (`MSG_LEASE_VALIDATE`), kept for
//! `--lease-validate-ttl-ms` counted from when it was asked, and taken back
//! by M (`invalidate`, `invalidate_range`), which waits for the writes it
//! already let in. A write with no word for its epoch is held until one
//! comes; later writes of its keys are held behind it, so they keep their
//! order.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::rc::Rc;
use std::time::{Duration, Instant};

use autumn_rpc::lease_rpc::*;
use autumn_rpc::partition_rpc::{self, CODE_FENCED, CODE_INVALID_ARGUMENT, CODE_OK};
use autumn_rpc::{HandlerResult, StatusCode};
use bytes::Bytes;
use futures::channel::oneshot;

use crate::{in_range, PartitionData, PartitionRequest};

/// Between attempts to reach M.
const RETRY: Duration = Duration::from_millis(100);

/// How long an invalidation waits for the writes admitted on the word it
/// takes back; M asks again after it.
const SETTLE_WITHIN: Duration = Duration::from_secs(1);

/// M's word on one epoch.
struct Confirmed {
    epoch: u64,
    until: Instant,
    m_owner: i64,
}

/// The one question in flight for a name. An answer below these is stale:
/// M took the word back meanwhile (`min_epoch`), or a newer instance of M
/// opened (`min_m_owner`).
struct Asking {
    min_epoch: u64,
    min_m_owner: i64,
}

/// The writes admitted on M's word for one name that have not committed or
/// failed yet.
#[derive(Default)]
struct Admitted {
    count: Cell<u32>,
    waiters: RefCell<Vec<oneshot::Sender<()>>>,
}

/// One admitted write, carried by its responder until it is answered.
pub(crate) struct AdmitGuard(Rc<Admitted>);

impl Drop for AdmitGuard {
    fn drop(&mut self) {
        let left = self.0.count.get() - 1;
        self.0.count.set(left);
        if left == 0 {
            // A waiter that gave up has dropped its receiver: nothing to tell.
            for w in self.0.waiters.take() {
                let _ = w.send(());
            }
        }
    }
}

impl std::fmt::Debug for AdmitGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AdmitGuard")
    }
}

/// A request held for M's word, or behind a held request on one of its keys.
struct Held {
    req: PartitionRequest,
    keys: Vec<Vec<u8>>,
    waiting: HashSet<Vec<u8>>,
    fenced: Vec<(Vec<u8>, u64)>,
}

/// A held request released to be admitted again from the top.
pub(crate) struct Readmit {
    seq: u64,
    keys: Vec<Vec<u8>>,
    /// (name, epoch) M said is not the writer slot.
    fenced: Vec<(Vec<u8>, u64)>,
}

#[derive(Default)]
pub(crate) struct Validations {
    cache: HashMap<Vec<u8>, Confirmed>,
    asking: HashMap<Vec<u8>, Asking>,
    admitted: HashMap<Vec<u8>, Rc<Admitted>>,
    /// In arrival order.
    held: BTreeMap<u64, Held>,
    /// The keys of held requests, and of released ones until taken to be
    /// admitted again.
    held_keys: HashMap<Vec<u8>, u32>,
    /// Released requests by arrival: one released later can be older than
    /// one already here (held again on its second admission).
    ready: BTreeMap<u64, (PartitionRequest, Readmit)>,
    next_seq: u64,
}

/// One write of a request: its key and the lease it is made under.
pub(crate) struct Op<'a> {
    pub(crate) key: &'a [u8],
    pub(crate) name: &'a [u8],
    pub(crate) epoch: u64,
}

pub(crate) enum Verdict {
    Admit(Option<AdmitGuard>),
    Refuse(u8, String),
}

impl Validations {
    /// No request is held: a write with no lease name needs no `admit`.
    pub(crate) fn idle(&self) -> bool {
        self.held_keys.is_empty()
    }

    pub(crate) fn holds_key(&self, key: &[u8]) -> bool {
        self.held_keys.contains_key(key)
    }

    pub(crate) fn has_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    /// The oldest released request, its keys no longer held: whatever its
    /// admission answers, nothing is left behind.
    pub(crate) fn next_ready(&mut self) -> Option<(PartitionRequest, Readmit)> {
        let (_, (req, r)) = self.ready.pop_first()?;
        self.unhold_keys(&r.keys);
        Some((req, r))
    }

    /// The write loop stopped: every held or released request is answered
    /// as not applied (dropped, its client would read an unknown outcome).
    pub(crate) fn abandon(&mut self, why: &str) {
        let held = std::mem::take(&mut self.held).into_values().map(|h| h.req);
        let ready = std::mem::take(&mut self.ready).into_values().map(|(req, _)| req);
        for req in held.chain(ready) {
            let _ = req.resp_tx.send(Err((StatusCode::Unavailable, why.to_string())));
        }
        self.held_keys.clear();
    }

    /// A request held before `seq` writes one of `ops`' keys.
    fn held_before(&self, seq: u64, ops: &[Op]) -> bool {
        self.held.first_key_value().is_some_and(|(s, _)| *s < seq)
            && ops.iter().any(|o| self.holds_key(o.key))
            && self.held.range(..seq).any(|(_, h)| h.keys.iter().any(|k| ops.iter().any(|o| o.key == k.as_slice())))
    }

    fn guard(&mut self, name: &[u8]) -> AdmitGuard {
        let a = match self.admitted.get(name) {
            Some(a) => a.clone(),
            None => self.admitted.entry(name.to_vec()).or_default().clone(),
        };
        a.count.set(a.count.get() + 1);
        AdmitGuard(a)
    }

    fn hold_keys(&mut self, keys: &[Vec<u8>]) {
        for k in keys {
            *self.held_keys.entry(k.clone()).or_default() += 1;
        }
    }

    fn unhold_keys(&mut self, keys: &[Vec<u8>]) {
        for k in keys {
            if let Some(n) = self.held_keys.get_mut(k) {
                *n -= 1;
                if *n == 0 {
                    self.held_keys.remove(k);
                }
            }
        }
    }

    /// Release, in order, every held request that waits for no word and
    /// shares no key with an earlier one still held. True if any moved.
    pub(crate) fn release(&mut self) -> bool {
        let mut blocked: HashSet<&[u8]> = HashSet::new();
        let mut free = Vec::new();
        for (seq, h) in &self.held {
            if h.waiting.is_empty() && h.keys.iter().all(|k| !blocked.contains(k.as_slice())) {
                free.push(*seq);
            } else {
                blocked.extend(h.keys.iter().map(Vec::as_slice));
            }
        }
        for seq in &free {
            let h = self.held.remove(seq).expect("listed above");
            self.ready.insert(*seq, (h.req, Readmit { seq: *seq, keys: h.keys, fenced: h.fenced }));
        }
        !free.is_empty()
    }

    /// Words that lapsed, and counts nothing waits on.
    pub(crate) fn tick(&mut self, now: Instant) {
        self.cache.retain(|_, c| c.until > now);
        self.admitted.retain(|_, a| a.count.get() > 0);
    }

    /// M took back its word on `name` below `version`: the next write asks
    /// again, and an answer in flight is stale. A receiver if writes admitted
    /// on the name are still to be answered.
    fn forget(&mut self, name: &[u8], version: u64) -> Option<oneshot::Receiver<()>> {
        if self.cache.get(name).is_some_and(|c| c.epoch < version) {
            self.cache.remove(name);
        }
        if let Some(a) = self.asking.get_mut(name) {
            a.min_epoch = a.min_epoch.max(version);
        }
        self.settled(name)
    }

    /// An instance of M at `m_owner` opened for `[start, end)`: every word an
    /// older instance gave on a name there is void.
    fn forget_range(&mut self, start: &[u8], end: &[u8], m_owner: i64) -> Vec<oneshot::Receiver<()>> {
        let inside = |n: &[u8]| n >= start && (end.is_empty() || n < end);
        self.cache.retain(|n, c| !(inside(n) && c.m_owner < m_owner));
        for (_, a) in self.asking.iter_mut().filter(|(n, _)| inside(n)) {
            a.min_m_owner = a.min_m_owner.max(m_owner);
        }
        let names: Vec<Vec<u8>> = self.admitted.keys().filter(|n| inside(n)).cloned().collect();
        names.iter().filter_map(|n| self.settled(n)).collect()
    }

    fn settled(&mut self, name: &[u8]) -> Option<oneshot::Receiver<()>> {
        let a = self.admitted.get(name).filter(|a| a.count.get() > 0)?;
        let (tx, rx) = oneshot::channel();
        a.waiters.borrow_mut().push(tx);
        Some(rx)
    }
}

/// `{ns}/`, or empty for a key in no namespace.
fn namespace(key: &[u8]) -> &[u8] {
    match key.iter().position(|&b| b == b'/') {
        Some(i) => &key[..=i],
        None => &[],
    }
}

fn not_the_writer(op: &Op) -> String {
    format!("lease epoch {} is not the writer slot of its name", op.epoch)
}

/// Decide the writes `ops` of `req`: `Some` with one verdict per op, or
/// `None` when the request is held: it comes back through `next_ready`, or
/// is answered Unavailable (M could not answer, or the partition closed).
/// `readmit`: it was held before, so it waits only behind requests held
/// before it.
pub(crate) fn admit(
    part: &Rc<RefCell<PartitionData>>,
    req: PartitionRequest,
    ops: &[Op],
    readmit: Option<Readmit>,
) -> Option<(PartitionRequest, Vec<Verdict>)> {
    let now = Instant::now();
    let mut asks = Vec::new();
    {
        let p = &mut *part.borrow_mut();
        let blocked = match &readmit {
            None => ops.iter().any(|o| p.validations.holds_key(o.key)),
            Some(r) => p.validations.held_before(r.seq, ops),
        };
        let fenced: &[(Vec<u8>, u64)] = readmit.as_ref().map_or(&[], |r| &r.fenced);
        let mut verdicts = Vec::with_capacity(ops.len());
        let mut need: Vec<(&[u8], u64)> = Vec::new();
        for op in ops {
            let verdict = if op.name.is_empty() {
                Verdict::Admit(None)
            } else if namespace(op.name) != namespace(op.key) {
                // M's open broadcast reaches only its own namespace.
                Verdict::Refuse(CODE_INVALID_ARGUMENT, "the lease name is in another namespace than the key".to_string())
            } else if fenced.iter().any(|(n, e)| n == op.name && *e == op.epoch) {
                Verdict::Refuse(CODE_FENCED, not_the_writer(op))
            } else if in_range(&p.rg, op.name) {
                match p.leases.writer_is(op.name, op.epoch) {
                    true => Verdict::Admit(None),
                    false => Verdict::Refuse(CODE_FENCED, not_the_writer(op)),
                }
            } else if p.validations.cache.get(op.name).is_some_and(|c| c.epoch == op.epoch && now < c.until) {
                Verdict::Admit(Some(p.validations.guard(op.name)))
            } else {
                need.push((op.name, op.epoch));
                Verdict::Admit(None)
            };
            verdicts.push(verdict);
        }
        if need.is_empty() && !blocked {
            return Some((req, verdicts));
        }
        drop(verdicts);
        let v = &mut p.validations;
        let (seq, fenced) = match readmit {
            Some(r) => (r.seq, r.fenced),
            None => {
                v.next_seq += 1;
                (v.next_seq, Vec::new())
            }
        };
        let keys: Vec<Vec<u8>> = ops.iter().map(|o| o.key.to_vec()).collect();
        v.hold_keys(&keys);
        let mut waiting = HashSet::new();
        for (name, epoch) in need {
            waiting.insert(name.to_vec());
            if !v.asking.contains_key(name) {
                v.asking.insert(name.to_vec(), Asking { min_epoch: 0, min_m_owner: i64::MIN });
                asks.push((name.to_vec(), epoch));
            }
        }
        v.held.insert(seq, Held { req, keys, waiting, fenced });
    }
    for (name, epoch) in asks {
        ASKED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let part = part.clone();
        let part_id = part.borrow().part_id;
        crate::spawn_failstop(format!("lease-validate[part {part_id}]"), async move {
            let answer = ask(&part, &name, epoch).await;
            resolve(&part, &name, epoch, answer);
        });
    }
    None
}

/// Questions asked of issuing partitions since process start (tests).
static ASKED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn lease_validations_asked() -> u64 {
    ASKED.load(std::sync::atomic::Ordering::Relaxed)
}

enum Answer {
    Word { valid: bool, m_owner: i64, asked_at: Instant },
    Failed(String),
}

fn validate_ttl() -> Duration {
    Duration::from_millis(crate::params().lease_validate_ttl_ms.get())
}

/// Ask M about `(name, epoch)` until it answers or the timeout passes. A
/// refusal (the name moved, M frozen or not sure it is the owner) and an
/// unreachable M are asked again with the routes as they are then.
async fn ask(part: &Rc<RefCell<PartitionData>>, name: &[u8], epoch: u64) -> Answer {
    let (me, my_owner, pool, routes) = {
        let p = part.borrow();
        (p.part_id, p.stream_client.owner_epoch(), p.peer_pool.clone(), p.peer_routes.clone())
    };
    let deadline = Instant::now() + Duration::from_millis(crate::params().lease_validate_timeout_ms.get());
    let mut last = "no route to the partition issuing the lease".to_string();
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Answer::Failed(last);
        }
        match routes.holding(name) {
            Some((m_part, Some(addr))) => {
                let req = LeaseValidateReq {
                    head: PeerHead { part_id: m_part, from_part: me, from_owner_epoch: my_owner },
                    items: vec![ValidateItem { name: name.to_vec(), epoch }],
                };
                let asked_at = Instant::now();
                match pool.call_timeout(&addr, MSG_LEASE_VALIDATE, partition_rpc::rkyv_encode(&req), left).await {
                    Ok(bytes) => match partition_rpc::rkyv_decode::<LeaseValidateResp>(&bytes) {
                        Ok(r) if r.code == CODE_OK && r.items.len() == 1 => {
                            return Answer::Word { valid: r.items[0].valid, m_owner: r.m_owner_epoch, asked_at };
                        }
                        Ok(r) => last = format!("partition {m_part} answered code {}: {}", r.code, r.message),
                        Err(e) => last = format!("partition {m_part}: undecodable answer: {e}"),
                    },
                    Err(e) => last = format!("asking partition {m_part} at {addr}: {e}"),
                }
            }
            Some((m_part, None)) => last = format!("partition {m_part} has no address"),
            None => {}
        }
        compio::time::sleep(RETRY.min(deadline.saturating_duration_since(Instant::now()))).await;
    }
}

fn resolve(part: &Rc<RefCell<PartitionData>>, name: &[u8], epoch: u64, answer: Answer) {
    let p = &mut *part.borrow_mut();
    let wake = p.split_wake_tx.clone();
    let v = &mut p.validations;
    let asking = v.asking.remove(name);
    match answer {
        Answer::Word { valid, m_owner, asked_at } => {
            let stale = asking.is_none_or(|a| epoch < a.min_epoch || m_owner < a.min_m_owner);
            if !stale {
                if valid {
                    let until = asked_at + validate_ttl();
                    if Instant::now() < until {
                        v.cache.insert(name.to_vec(), Confirmed { epoch, until, m_owner });
                    }
                } else {
                    for h in v.held.values_mut().filter(|h| h.waiting.contains(name)) {
                        h.fenced.push((name.to_vec(), epoch));
                    }
                }
            }
            // Admitted again from the top; a stale answer asks again.
            for h in v.held.values_mut() {
                h.waiting.remove(name);
            }
        }
        Answer::Failed(why) => {
            let failed: Vec<u64> = v.held.iter().filter(|(_, h)| h.waiting.contains(name)).map(|(s, _)| *s).collect();
            for seq in failed {
                let h = v.held.remove(&seq).expect("listed above");
                v.unhold_keys(&h.keys);
                let _ = h.req.resp_tx.send(Err((
                    StatusCode::Unavailable,
                    format!("the write's lease could not be confirmed: {why}"),
                )));
            }
        }
    }
    if v.release() {
        // The loop admits released requests at its top.
        let _ = wake.unbounded_send(());
    }
}

/// Wait for the writes admitted on the words taken back, then ack.
async fn settle(waits: Vec<oneshot::Receiver<()>>) -> HandlerResult {
    if !waits.is_empty() {
        let all = futures::future::join_all(waits);
        let timer = compio::time::sleep(SETTLE_WITHIN);
        futures::pin_mut!(all, timer);
        if let futures::future::Either::Right(_) = futures::future::select(all, timer).await {
            return Err((StatusCode::Unavailable, "writes admitted under the lease are still in flight".to_string()));
        }
    }
    Ok(partition_rpc::rkyv_encode(&LeaseInvalidateResp { code: CODE_OK, message: String::new() }))
}

/// `MSG_LEASE_INVALIDATE`: M changed the name's writer slot. An instance
/// older than the one given the word is not it; a frozen partition answers
/// later.
pub(crate) async fn invalidate(payload: Bytes, part: &Rc<RefCell<PartitionData>>) -> HandlerResult {
    let req: LeaseInvalidateReq = partition_rpc::rkyv_decode(&payload).map_err(|e| (StatusCode::InvalidArgument, e))?;
    let waits = {
        let p = &mut *part.borrow_mut();
        let mine = p.stream_client.owner_epoch();
        if mine < req.target_owner_epoch {
            return Err((
                StatusCode::FailedPrecondition,
                format!("partition {} here is an older instance (owner epoch {mine} < {})", p.part_id, req.target_owner_epoch),
            ));
        }
        if super::frozen(p) {
            return Err((StatusCode::Unavailable, "partition frozen for split/merge".to_string()));
        }
        req.items.iter().filter_map(|i| p.validations.forget(&i.name, i.version)).collect()
    };
    settle(waits).await
}

/// `MSG_LEASE_INVALIDATE_RANGE`: an instance of M opened; what older ones
/// said about names in its range is void.
pub(crate) async fn invalidate_range(payload: Bytes, part: &Rc<RefCell<PartitionData>>) -> HandlerResult {
    let req: LeaseInvalidateRangeReq =
        partition_rpc::rkyv_decode(&payload).map_err(|e| (StatusCode::InvalidArgument, e))?;
    let waits = {
        let p = &mut *part.borrow_mut();
        if super::frozen(p) {
            return Err((StatusCode::Unavailable, "partition frozen for split/merge".to_string()));
        }
        p.validations.forget_range(&req.start, &req.end, req.head.from_owner_epoch)
    };
    settle(waits).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> PartitionRequest {
        let (resp_tx, _) = oneshot::channel();
        PartitionRequest { msg_type: 0, payload: Bytes::new(), resp_tx, bulk_value: None }
    }

    /// Hold a request numbered `seq` writing `keys`, waiting for `names`.
    fn hold(v: &mut Validations, seq: u64, keys: &[&[u8]], names: &[&[u8]]) {
        let keys: Vec<Vec<u8>> = keys.iter().map(|k| k.to_vec()).collect();
        v.hold_keys(&keys);
        let waiting = names.iter().map(|n| n.to_vec()).collect();
        v.held.insert(seq, Held { req: request(), keys, waiting, fenced: Vec::new() });
    }

    fn answered(v: &mut Validations, name: &[u8]) {
        for h in v.held.values_mut() {
            h.waiting.remove(name);
        }
        v.release();
    }

    /// A request held again on its second admission and released after a
    /// younger one is admitted before it.
    #[test]
    fn released_requests_are_admitted_oldest_first() {
        let mut v = Validations::default();
        hold(&mut v, 1, &[b"x"], &[b"f"]);
        hold(&mut v, 2, &[b"y"], &[b"g"]);
        answered(&mut v, b"g");
        answered(&mut v, b"f");
        let order: Vec<u64> = std::iter::from_fn(|| v.next_ready().map(|(_, r)| r.seq)).collect();
        assert_eq!(order, [1, 2]);
        assert!(v.idle(), "keys left held: {:?}", v.held_keys);
    }

    /// A closing partition answers every held and released request as not
    /// applied, and holds no key after.
    #[test]
    fn a_closing_partition_answers_what_it_holds_as_not_applied() {
        let mut v = Validations::default();
        let mut answers = Vec::new();
        for (seq, key) in [(1, &b"x"[..]), (2, b"y")] {
            let (resp_tx, rx) = oneshot::channel();
            let keys = vec![key.to_vec()];
            v.hold_keys(&keys);
            let waiting = [b"f".to_vec()].into_iter().collect();
            v.held.insert(seq, Held { req: PartitionRequest { msg_type: 0, payload: Bytes::new(), resp_tx, bulk_value: None }, keys, waiting, fenced: Vec::new() });
            answers.push(rx);
        }
        v.held.get_mut(&2).unwrap().waiting.clear();
        v.release();
        assert!(v.has_ready());
        v.abandon("closing");
        assert!(v.idle() && !v.has_ready() && v.held.is_empty());
        for mut rx in answers {
            match rx.try_recv() {
                Ok(Some(Err((StatusCode::Unavailable, _)))) => {}
                other => panic!("answered {other:?}"),
            }
        }
    }

    /// Admitted again, a request waits behind an older one still held on one
    /// of its keys, and only that.
    #[test]
    fn a_readmitted_request_waits_only_behind_older_holders_of_its_keys() {
        let mut v = Validations::default();
        hold(&mut v, 1, &[b"x"], &[b"f"]);
        hold(&mut v, 3, &[b"y"], &[b"g"]);
        let op = |key: &'static [u8]| Op { key, name: b"", epoch: 0 };
        assert!(v.held_before(2, &[op(b"x")]));
        assert!(!v.held_before(2, &[op(b"y")]), "a younger holder does not hold it back");
        assert!(!v.held_before(2, &[op(b"z")]));
        assert!(!v.held_before(1, &[op(b"x")]), "nor does the request itself");
    }
}
