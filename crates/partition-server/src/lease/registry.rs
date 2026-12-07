//! A partition's lease table: who holds which name in which mode, and the
//! version rules. Pure: no I/O and no clock of its own. A writer-slot change
//! is decided here as a `Pending` record; the caller commits it to the log and
//! only then calls `apply` (grants and releases are durable before anyone
//! hears of them). Readers live in memory only.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::rc::Rc;
use std::time::{Duration, Instant};

use autumn_rpc::lease_rpc::{
    LeaseCheckpoint, LeaseRecord, EVENT_LEASE_REVOKED, EVENT_META_CHANGED, EVENT_WILL_REVOKE_IN, EVENT_WRITER_CLOSED,
    MODE_DIR_DELEG, MODE_DIR_MUTATE, MODE_EXCLUSIVE, MODE_READ, MODE_REPLACE, MODE_STABLE, MODE_WRITE,
};
use futures::channel::oneshot;

/// Events buffered per client before the inbox keeps only an overflow mark.
pub(crate) const MAX_INBOX_EVENTS: usize = 1024;

/// What another client's holding does to a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Clash {
    Compatible,
    /// The request is refused.
    Deny,
    /// The holder is told to give it back (`EVENT_WILL_REVOKE_IN`) and is
    /// deposed after the grace. Only for what a holder can give back without
    /// its application seeing it: a delegated directory.
    Recall,
    /// Refused, unless the request forces: then recalled (WRITE against WRITE).
    RecallIfForced,
}

const MODES: usize = MODE_DIR_DELEG as usize + 1;

/// `CLASHES[requested][held]`, indexed by mode (0 unused). A client never
/// clashes with itself.
pub(crate) const CLASHES: [[Clash; MODES]; MODES] = {
    use Clash::{Compatible as C, Deny as N, Recall as R};
    let mut t = [[C; MODES]; MODES];
    let (r, w, s, p, x) = (MODE_READ as usize, MODE_WRITE as usize, MODE_STABLE as usize, MODE_REPLACE as usize, MODE_EXCLUSIVE as usize);
    let (m, d) = (MODE_DIR_MUTATE as usize, MODE_DIR_DELEG as usize);
    t[r][x] = N;
    t[s][w] = N;
    t[s][x] = N;
    t[w][s] = N;
    t[w][w] = Clash::RecallIfForced;
    t[w][p] = N;
    t[w][x] = N;
    t[p][w] = N;
    t[p][p] = N;
    t[p][x] = N;
    t[x] = [C, N, N, N, N, N, N, R];
    t[m][x] = N;
    t[m][d] = R;
    t[d][x] = N;
    t[d][m] = N;
    t[d][d] = N;
    t
};

fn clash(requested: u8, held: u8, force: bool) -> Clash {
    match CLASHES[requested as usize][held as usize] {
        Clash::RecallIfForced if force => Clash::Recall,
        Clash::RecallIfForced => Clash::Deny,
        c => c,
    }
}

fn valid_mode(mode: u8) -> bool {
    (MODE_READ..=MODE_DIR_DELEG).contains(&mode)
}

fn writer_mode(mode: u8) -> bool {
    matches!(mode, MODE_WRITE | MODE_REPLACE | MODE_EXCLUSIVE | MODE_DIR_DELEG)
}

/// Names with a record in flight, and who waits for each. Shared with the
/// records' responders (`TurnGuard`): a name is free again however its record
/// ends, applied, failed or dropped unanswered, and its waiters are woken.
#[derive(Default, Debug)]
pub(crate) struct Turns {
    held: HashMap<Vec<u8>, Vec<oneshot::Sender<()>>>,
    /// Names whose record in flight changes the version (a drop, a new
    /// holder): no write under the name is admitted until it lands, so every
    /// write admitted before it was decided lands before it.
    fencing: HashSet<Vec<u8>>,
}

pub(crate) type SharedTurns = Rc<RefCell<Turns>>;

/// Holds `name`'s turn while its record is in flight.
#[derive(Debug)]
pub(crate) struct TurnGuard {
    turns: SharedTurns,
    name: Vec<u8>,
}

impl Drop for TurnGuard {
    fn drop(&mut self) {
        let mut turns = self.turns.borrow_mut();
        turns.fencing.remove(&self.name);
        let waiters = turns.held.remove(&self.name);
        drop(turns);
        for w in waiters.into_iter().flatten() {
            let _ = w.send(());
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct ClientKey {
    pub kind: u8,
    pub uuid: [u8; 16],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Writer {
    pub client: ClientKey,
    pub mode: u8,
    pub deadline: Instant,
    /// A recall told this writer it will be deposed at this time.
    pub pending_revoke_at: Option<Instant>,
    /// When the recall began; a flushing holder's deadline moves on, up to
    /// this plus the recall cap.
    pub recall_since: Option<Instant>,
}

/// A data partition's instance: its partition and the owner epoch it opened
/// with.
pub(crate) type PeerInstance = (u64, i64);

/// A confirmation this partition gave a data partition instance: the writer
/// version it confirmed, and when that instance's cache of it has certainly
/// lapsed (by this partition's clock).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Validated {
    pub version: u64,
    pub until: Instant,
    /// When it was last confirmed: the instance existed then.
    pub at: Instant,
}

#[derive(Debug)]
pub(crate) struct Entry {
    pub version: u64,
    pub writer: Option<Writer>,
    pub readers: HashMap<ClientKey, Instant>,
    pub stable: HashMap<ClientKey, Instant>,
    /// DIR_MUTATE holders.
    pub mutators: HashMap<ClientKey, Instant>,
    /// Data partition instances that may still accept the writer's writes on
    /// this partition's word. A new writer waits until each acked an
    /// invalidation or its `until` passed.
    pub validators: HashMap<PeerInstance, Validated>,
}

impl Entry {
    fn new(version: u64) -> Self {
        Entry {
            version,
            writer: None,
            readers: HashMap::new(),
            stable: HashMap::new(),
            mutators: HashMap::new(),
            validators: HashMap::new(),
        }
    }

    fn idle(&self) -> bool {
        self.writer.is_none()
            && self.readers.is_empty()
            && self.stable.is_empty()
            && self.mutators.is_empty()
            && self.validators.is_empty()
    }

    fn holds(&self, me: ClientKey) -> bool {
        self.writer.as_ref().is_some_and(|w| w.client == me)
            || self.readers.contains_key(&me)
            || self.stable.contains_key(&me)
            || self.mutators.contains_key(&me)
    }

    /// The in-memory holders, each with its mode.
    fn holder_maps(&mut self) -> [(u8, &mut HashMap<ClientKey, Instant>); 3] {
        [(MODE_READ, &mut self.readers), (MODE_STABLE, &mut self.stable), (MODE_DIR_MUTATE, &mut self.mutators)]
    }
}

const DEPOSING: &str = "a forced acquire deposing this writer";

/// Who refuses a request, for its answer.
fn held_by(mode: u8) -> &'static str {
    match mode {
        MODE_READ => "another client's reader",
        MODE_WRITE => "another client's writer",
        MODE_STABLE => "another client's stable reader",
        MODE_REPLACE => "another client's replacing writer",
        MODE_EXCLUSIVE => "another client's exclusive holder",
        MODE_DIR_MUTATE => "another client changing the directory",
        MODE_DIR_DELEG => "another client's directory delegation",
        _ => "another client",
    }
}

/// Why a writer slot is dropped; decides what the readers are told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DropWhy {
    /// The holder released it.
    Closed,
    /// Its TTL passed, or a forced acquire deposed it.
    Revoked,
}

/// A writer-slot change waiting for its log record to commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Pending {
    /// Grant (or change the mode of) the slot: `LEASE_HOLD`.
    Hold { rec: u64, record: LeaseRecord },
    /// Drop it: `LEASE_DROP`; the name's new version is `rec`.
    Drop { rec: u64, name: Vec<u8>, why: DropWhy },
}

impl Pending {
    pub(crate) fn name(&self) -> &[u8] {
        match self {
            Pending::Hold { record, .. } => &record.name,
            Pending::Drop { name, .. } => name,
        }
    }
    pub(crate) fn rec(&self) -> u64 {
        match self {
            Pending::Hold { rec, .. } | Pending::Drop { rec, .. } => *rec,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Grant {
    pub version: u64,
    pub writer_present: bool,
    /// The client already held this mode: a renewal.
    pub renewed: bool,
}

/// A record to commit, and the name's turn until it ends.
#[derive(Debug)]
pub(crate) struct Record {
    pub pending: Pending,
    pub turn: TurnGuard,
}

#[derive(Debug)]
pub(crate) enum Acquired {
    /// Granted in memory: a reader, or a writer renewing its slot unchanged.
    Granted(Grant),
    /// Granted once this record commits (`apply`).
    Record(Record),
    /// Another client's holding refuses it.
    Conflict(&'static str),
    /// Ask again after `eta`.
    RevokePending { eta: Duration },
    /// The holder in the way is being recalled: ask again when `gate_wait`
    /// fires (its drop applied) or after `eta`, when it may be deposed.
    Recalling { eta: Duration },
    /// A new writer must wait for data partitions to forget the previous
    /// writer, or for the broadcast after an open: ask again when `gate_wait`
    /// fires, or answer `eta`.
    AwaitGate { eta: Duration },
    /// A record for this name is in flight: wait for its turn (`wait`) and ask
    /// again.
    Busy,
    /// The writer's forced grace passed: commit its deposition, then ask again.
    Depose(Record),
    InvalidMode,
}

/// What a client heard about.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Event {
    pub name: Vec<u8>,
    pub version: u64,
    pub kind: u8,
}

#[derive(Debug)]
pub(crate) struct Inbox {
    pub events: VecDeque<Event>,
    pub overflowed: bool,
    /// A parked long poll: sent `true` by the next event, `false` when the
    /// client's next poll replaces it.
    pub waker: Option<oneshot::Sender<bool>>,
    /// Its creation, then the client's last poll or heartbeat here.
    pub last_seen: Instant,
}

impl Inbox {
    fn new(now: Instant) -> Self {
        Inbox { events: VecDeque::new(), overflowed: false, waker: None, last_seen: now }
    }
}

impl Inbox {
    fn push(&mut self, ev: Event) {
        if self.overflowed {
            return;
        }
        if self.events.len() >= MAX_INBOX_EVENTS {
            self.events.clear();
            self.overflowed = true;
        } else {
            self.events.push_back(ev);
        }
        if let Some(w) = self.waker.take() {
            let _ = w.send(true);
        }
    }

    fn drain(&mut self) -> Vec<Event> {
        let mut out: Vec<Event> = self.events.drain(..).collect();
        if std::mem::take(&mut self.overflowed) {
            out.push(Event { name: Vec::new(), version: 0, kind: EVENT_META_CHANGED });
        }
        out
    }
}

/// To send: data partition instance `to` must forget confirmations of
/// `name` below `version` (until `until`, after which it has anyway).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Invalidation {
    pub name: Vec<u8>,
    pub version: u64,
    pub to: PeerInstance,
    pub until: Instant,
    /// When `to` was last known to exist.
    pub since: Instant,
}

/// The broadcast after an open: the partitions that have not acked yet.
#[derive(Debug)]
pub(crate) struct Reopen {
    pub pending: HashSet<u64>,
    pub until: Instant,
}

/// The longest a new writer is told to wait before asking again.
const GATE_ETA_MAX: Duration = Duration::from_millis(200);

pub(crate) struct Registry {
    pub entries: HashMap<Vec<u8>, Entry>,
    /// Versions and record numbers come from it.
    pub seq: u64,
    /// The highest record number applied (records apply in order).
    pub applied_rec: u64,
    /// Replay applies only records above this: the restored checkpoint's
    /// `applied_rec`.
    replay_from: u64,
    pub turns: SharedTurns,
    pub inboxes: HashMap<ClientKey, Inbox>,
    pub ttl: Duration,
    pub revoke_grace: Duration,
    /// How long a recalled DIR_DELEG holder that keeps flushing may hold its
    /// deposition off, from the recall.
    pub recall_cap: Duration,
    /// How long a directory whose delegation was recalled is delegated to
    /// no one (`contended`).
    pub deleg_contended: Duration,
    /// Directories whose delegation was recalled, until when no DIR_DELEG
    /// is granted on them. Memory only: an open forgets them (one more
    /// hand-over at most).
    contended: HashMap<Vec<u8>, Instant>,
    /// After an open: no WRITE / EXCLUSIVE on an existing key before this,
    /// so readers that held the name before can register again.
    pub grace_until: Instant,
    /// Invalidations a committed drop needs sent (`take_invalidations`).
    invalidations: Vec<Invalidation>,
    pub reopen: Option<Reopen>,
    /// Requests waiting for a gate to open; woken whenever one may have.
    gate_waiters: Vec<oneshot::Sender<()>>,
}

impl Registry {
    pub(crate) fn new(ttl: Duration, revoke_grace: Duration, recall_cap: Duration, deleg_contended: Duration, now: Instant) -> Self {
        Registry {
            entries: HashMap::new(),
            seq: 0,
            applied_rec: 0,
            replay_from: 0,
            turns: SharedTurns::default(),
            inboxes: HashMap::new(),
            ttl,
            revoke_grace,
            recall_cap,
            deleg_contended,
            contended: HashMap::new(),
            grace_until: now,
            invalidations: Vec::new(),
            reopen: None,
            gate_waiters: Vec::new(),
        }
    }

    fn next_rec(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    /// `client`'s inbox, made if it has none. Made where a client starts to
    /// hold something (and at the open, for restored writers), never by
    /// installing a record: the replay would fill it with old events.
    fn inbox(&mut self, client: ClientKey, now: Instant) -> &mut Inbox {
        self.inboxes.entry(client).or_insert_with(|| Inbox::new(now))
    }

    fn busy(&self, name: &[u8]) -> bool {
        self.turns.borrow().held.contains_key(name)
    }

    /// Take `name`'s turn for `pending`. `fences`: it changes the version,
    /// so writes under the name wait for it (`admits`).
    fn record(&mut self, pending: Pending, fences: bool) -> Record {
        let name = pending.name().to_vec();
        let mut turns = self.turns.borrow_mut();
        turns.held.insert(name.clone(), Vec::new());
        if fences {
            turns.fencing.insert(name.clone());
        }
        drop(turns);
        Record { pending, turn: TurnGuard { turns: self.turns.clone(), name } }
    }

    /// Resolves when `name`'s record in flight ends; `None` when there is none.
    pub(crate) fn wait(&self, name: &[u8]) -> Option<oneshot::Receiver<()>> {
        let mut turns = self.turns.borrow_mut();
        let waiters = turns.held.get_mut(name)?;
        let (tx, rx) = oneshot::channel();
        waiters.push(tx);
        Some(rx)
    }

    /// Decide `client`'s request for `mode` on `name`. `key_exists`: the
    /// name's key is in the partition (the grace period only guards existing
    /// keys: a new one has no reader to wait for).
    pub(crate) fn acquire(&mut self, name: &[u8], client: ClientKey, mode: u8, force: bool, key_exists: bool, now: Instant) -> Acquired {
        if !valid_mode(mode) {
            return Acquired::InvalidMode;
        }
        if self.busy(name) {
            return Acquired::Busy;
        }
        // A directory recalled lately is changed by several clients in turn.
        // Asked of this name alone, and only for a delegation: `acquire` is
        // the partition thread's, every CREATE and OPEN goes through it.
        if mode == MODE_DIR_DELEG && self.contended.get(name).is_some_and(|until| *until > now) {
            // Its holder's renewal is not a new delegation.
            let renewing = self.entries.get(name).and_then(|e| e.writer.as_ref()).is_some_and(|w| w.client == client && w.mode == MODE_DIR_DELEG);
            if !renewing {
                return Acquired::Conflict("a directory another client changed lately");
            }
        }
        let in_grace = now < self.grace_until && key_exists;
        let grace_left = self.grace_until.saturating_duration_since(now);
        let ttl = self.ttl;
        let applied = self.applied_rec;
        let entry = self.entries.entry(name.to_vec()).or_insert_with(|| Entry::new(applied));
        let mine = entry.writer.as_ref().filter(|w| w.client == client).map(|w| w.mode);
        let deposing = entry.writer.as_ref().is_some_and(|w| w.pending_revoke_at.is_some());
        // Readers from before the open may not have registered again yet;
        // the holder still renews what it holds.
        if in_grace && (mode == MODE_EXCLUSIVE || mode == MODE_WRITE) && mine != Some(mode) {
            return Acquired::RevokePending { eta: grace_left };
        }
        if let Some(w) = entry.writer.clone().filter(|w| w.client != client) {
            match clash(mode, w.mode, force) {
                Clash::Deny => return Acquired::Conflict(held_by(w.mode)),
                Clash::Recall => {
                    // Whether a forced WRITE's writer has stable readers
                    // cannot be told yet.
                    if w.mode == MODE_WRITE && now < self.grace_until {
                        return Acquired::RevokePending { eta: grace_left };
                    }
                    if let Some(what) = entry.conflict_without_writer(client, mode) {
                        return Acquired::Conflict(what);
                    }
                    return self.recall(name, &w, now);
                }
                // There is one writer slot.
                _ if writer_mode(mode) => return Acquired::Conflict(held_by(w.mode)),
                _ => {}
            }
        }
        if let Some(what) = entry.conflict_without_writer(client, mode) {
            return Acquired::Conflict(what);
        }
        if !writer_mode(mode) {
            // Its own STABLE would refuse the forced acquire deposing it.
            if mode == MODE_STABLE && mine.is_some() && deposing {
                return Acquired::Conflict(DEPOSING);
            }
            if mode == MODE_DIR_MUTATE {
                // Its own delegation already admits its writes; a DIR_MUTATE
                // beside it would refuse the EXCLUSIVE that recalls it.
                // It holds more than it asks for: a renewal.
                if mine == Some(MODE_DIR_DELEG) {
                    return Acquired::Granted(Grant { version: entry.version, writer_present: true, renewed: true });
                }
                // A new holder only once no data partition can still accept
                // writes on a word given for an earlier version: by this
                // instance (its validators), or by an earlier one (the
                // broadcast after an open).
                if !entry.mutators.contains_key(&client) {
                    entry.validators.retain(|_, v| v.until > now);
                    let version = entry.version;
                    if let Some(last) = entry.validators.values().filter(|v| v.version < version).map(|v| v.until).max() {
                        return Acquired::AwaitGate { eta: (last - now).min(GATE_ETA_MAX) };
                    }
                    if let Some(r) = self.reopen.as_ref().filter(|r| r.until > now && !r.pending.is_empty()) {
                        return Acquired::AwaitGate { eta: (r.until - now).min(GATE_ETA_MAX) };
                    }
                }
            }
            let holders = match mode {
                MODE_STABLE => &mut entry.stable,
                MODE_DIR_MUTATE => &mut entry.mutators,
                _ => &mut entry.readers,
            };
            let renewed = holders.insert(client, now + ttl).is_some();
            let grant = Grant { version: entry.version, writer_present: entry.writer.is_some(), renewed };
            self.inbox(client, now);
            return Acquired::Granted(grant);
        }
        // The writer slot. Renewing it leaves a recall pending: only a
        // release or the grace ends it.
        if mine == Some(mode) {
            entry.writer.as_mut().expect("held").deadline = now + ttl;
            return Acquired::Granted(Grant { version: entry.version, writer_present: true, renewed: true });
        }
        if mine.is_some() && deposing {
            // Another mode would put the slot out of the recall's reach.
            return Acquired::Conflict(DEPOSING);
        }
        // A new writer only once no data partition can still accept the
        // previous one's writes on an earlier word of this partition's.
        if mine.is_none() {
            entry.validators.retain(|_, v| v.until > now);
            if let Some(last) = entry.validators.values().map(|v| v.until).max() {
                return Acquired::AwaitGate { eta: (last - now).min(GATE_ETA_MAX) };
            }
        }
        if let Some(r) = self.reopen.as_ref().filter(|r| r.until > now && !r.pending.is_empty()) {
            return Acquired::AwaitGate { eta: (r.until - now).min(GATE_ETA_MAX) };
        }
        // Granted at a new version, or (the same holder changing its mode)
        // at the version it holds.
        let version = match mine {
            Some(_) => entry.version,
            None => self.seq + 1,
        };
        let rec = self.next_rec();
        let record = LeaseRecord { name: name.to_vec(), version, holder: (client.kind, client.uuid), mode };
        Acquired::Record(self.record(Pending::Hold { rec, record }, mine.is_none()))
    }

    /// `w`, another client's writer on `name`, is in the way of a request
    /// that recalls it: tell it once, then depose it once its time is up.
    fn recall(&mut self, name: &[u8], w: &Writer, now: Instant) -> Acquired {
        match w.pending_revoke_at {
            None => {
                let grace = self.revoke_grace;
                let held = self.entries.get_mut(name).and_then(|e| e.writer.as_mut()).expect("the writer recalled");
                held.pending_revoke_at = Some(now + grace);
                held.recall_since = Some(now);
                if held.mode == MODE_DIR_DELEG {
                    self.contended.insert(name.to_vec(), now + self.deleg_contended);
                    // `tick` prunes, but it does not run while the partition
                    // is frozen for a split or a merge.
                    if self.contended.len() > 4096 {
                        self.contended.retain(|_, until| *until > now);
                    }
                }
                let ev = Event { name: name.to_vec(), version: grace.as_millis() as u64, kind: EVENT_WILL_REVOKE_IN };
                self.inbox(w.client, now).push(ev);
                Acquired::Recalling { eta: grace }
            }
            Some(at) if at > now => Acquired::Recalling { eta: at - now },
            Some(_) => {
                let rec = self.next_rec();
                let p = Pending::Drop { rec, name: name.to_vec(), why: DropWhy::Revoked };
                Acquired::Depose(self.record(p, true))
            }
        }
    }

    /// `client` gives up every mode it holds on `name` (holding nothing is
    /// done too: releases are idempotent).
    pub(crate) fn release(&mut self, name: &[u8], client: ClientKey) -> Released {
        if self.busy(name) {
            return Released::Busy;
        }
        let applied = self.applied_rec;
        let Some(entry) = self.entries.get_mut(name) else { return Released::Done(applied) };
        for (_, m) in entry.holder_maps() {
            m.remove(&client);
        }
        if entry.writer.as_ref().is_some_and(|w| w.client == client) {
            let rec = self.next_rec();
            return Released::Record(self.record(Pending::Drop { rec, name: name.to_vec(), why: DropWhy::Closed }, true));
        }
        let version = entry.version;
        if entry.idle() {
            self.entries.remove(name);
        }
        Released::Done(version)
    }

    /// Renew `client`'s holdings on `names`: (held, version) each.
    /// `flushing`: names `client` is being recalled from and still commits
    /// to; each moves its DIR_DELEG recall's deadline to a grace from now,
    /// up to `recall_cap` from the recall. A forced WRITE's is never moved.
    pub(crate) fn heartbeat(&mut self, client: ClientKey, names: &[&[u8]], flushing: &[&[u8]], now: Instant) -> Vec<(bool, u64)> {
        let (ttl, grace, cap) = (self.ttl, self.revoke_grace, self.recall_cap);
        if let Some(inbox) = self.inboxes.get_mut(&client) {
            inbox.last_seen = now;
        }
        for n in flushing {
            let w = self.entries.get_mut(*n).and_then(|e| e.writer.as_mut()).filter(|w| w.client == client && w.mode == MODE_DIR_DELEG);
            if let Some(w) = w {
                if let (Some(at), Some(since)) = (w.pending_revoke_at, w.recall_since) {
                    w.pending_revoke_at = Some(at.max((now + grace).min(since + cap)));
                }
            }
        }
        names
            .iter()
            .map(|n| match self.entries.get_mut(*n) {
                Some(e) if e.holds(client) => {
                    if let Some(w) = e.writer.as_mut().filter(|w| w.client == client) {
                        w.deadline = now + ttl;
                    }
                    for (_, m) in e.holder_maps() {
                        if let Some(d) = m.get_mut(&client) {
                            *d = now + ttl;
                        }
                    }
                    (true, e.version)
                }
                Some(e) => (false, e.version),
                None => (false, self.applied_rec),
            })
            .collect()
    }

    /// A committed record that changes nothing (`LEASE_BASE`).
    pub(crate) fn applied_base(&mut self, rec: u64) {
        self.applied_rec = self.applied_rec.max(rec);
        self.seq = self.seq.max(rec);
    }

    /// A committed record: change memory and tell whom it concerns. Returns
    /// the name's version after it. The name's turn ends when its guard goes.
    pub(crate) fn apply(&mut self, p: &Pending, now: Instant) -> u64 {
        self.applied_rec = self.applied_rec.max(p.rec());
        self.seq = self.seq.max(p.rec());
        if let Pending::Hold { record, .. } = p {
            self.inbox(ClientKey { kind: record.holder.0, uuid: record.holder.1 }, now);
        }
        let version = self.install(p, now);
        // A request parked on a recall asks again.
        if matches!(p, Pending::Drop { .. }) {
            self.wake_gate();
        }
        version
    }

    fn install(&mut self, p: &Pending, now: Instant) -> u64 {
        let ttl = self.ttl;
        match p {
            Pending::Hold { record, .. } => {
                let e = self.entries.entry(record.name.clone()).or_insert_with(|| Entry::new(record.version));
                let client = ClientKey { kind: record.holder.0, uuid: record.holder.1 };
                e.version = record.version;
                e.writer = Some(Writer { client, mode: record.mode, deadline: now + ttl, pending_revoke_at: None, recall_since: None });
                // Its own DIR_MUTATE goes: a deposed holder must not keep one
                // that refuses the next EXCLUSIVE.
                e.mutators.remove(&client);
                e.version
            }
            Pending::Drop { rec, name, why } => {
                let Some(e) = self.entries.get_mut(name) else { return *rec };
                let deposed = e.writer.take();
                if *why == DropWhy::Revoked {
                    if let Some(w) = &deposed {
                        e.mutators.remove(&w.client);
                    }
                }
                e.version = *rec;
                let invalidations: Vec<Invalidation> = e
                    .validators
                    .iter()
                    .map(|(to, v)| Invalidation { name: name.clone(), version: *rec, to: *to, until: v.until, since: v.at })
                    .collect();
                let kind = match why {
                    DropWhy::Closed => EVENT_WRITER_CLOSED,
                    DropWhy::Revoked => EVENT_LEASE_REVOKED,
                };
                let mut told: Vec<ClientKey> = e.readers.keys().chain(e.stable.keys()).copied().collect();
                if *why == DropWhy::Revoked {
                    told.extend(deposed.map(|w| w.client));
                }
                let version = e.version;
                if e.idle() {
                    self.entries.remove(name);
                }
                self.invalidations.extend(invalidations);
                for c in told {
                    if let Some(inbox) = self.inboxes.get_mut(&c) {
                        inbox.push(Event { name: name.clone(), version, kind });
                    }
                }
                version
            }
        }
    }

    /// Once a second: writer slots past their deadline become records to
    /// drop; readers past theirs go; idle inboxes go.
    pub(crate) fn tick(&mut self, now: Instant) -> Vec<Record> {
        let mut drops = Vec::new();
        let mut expired = Vec::new();
        let turns = self.turns.clone();
        let mut gate_moved = false;
        for (name, e) in self.entries.iter_mut() {
            for (_, m) in e.holder_maps() {
                m.retain(|_, d| *d > now);
            }
            let before = e.validators.len();
            e.validators.retain(|_, v| v.until > now);
            gate_moved |= e.validators.len() != before;
            if e.writer.as_ref().is_some_and(|w| w.deadline <= now) && !turns.borrow().held.contains_key(name) {
                expired.push(name.clone());
            }
        }
        for name in expired {
            let rec = self.next_rec();
            drops.push(self.record(Pending::Drop { rec, name, why: DropWhy::Revoked }, true));
        }
        self.contended.retain(|_, until| *until > now);
        let turns = turns.borrow();
        self.entries.retain(|name, e| !e.idle() || turns.held.contains_key(name));
        drop(turns);
        // An inbox goes once its client holds nothing and has not been seen
        // (made, polled, heartbeat) for a TTL: what it holds then is for a
        // client that is gone. The holders are gathered only when some inbox
        // is that idle.
        let ttl = self.ttl;
        let idle = |inbox: &Inbox| {
            !inbox.waker.as_ref().is_some_and(|w| !w.is_canceled()) && now.saturating_duration_since(inbox.last_seen) >= ttl
        };
        if self.inboxes.values().any(idle) {
            let holding: HashSet<ClientKey> = self
                .entries
                .values()
                .flat_map(|e| {
                    e.writer
                        .iter()
                        .map(|w| w.client)
                        .chain(e.readers.keys().copied())
                        .chain(e.stable.keys().copied())
                        .chain(e.mutators.keys().copied())
                })
                .collect();
            self.inboxes.retain(|c, inbox| holding.contains(c) || !idle(inbox));
        }
        if self.reopen.as_ref().is_some_and(|r| r.until <= now) {
            self.reopen = None;
            gate_moved = true;
        }
        if gate_moved {
            self.wake_gate();
        }
        drops
    }

    /// `client`'s inbox: its events, or a waiter to park on when it is empty
    /// (`true`: events came, take them with `drain`; `false`: a newer poll
    /// replaced this one, which answers empty).
    pub(crate) fn poll(&mut self, client: ClientKey, now: Instant) -> Result<Vec<Event>, oneshot::Receiver<bool>> {
        let inbox = self.inbox(client, now);
        inbox.last_seen = now;
        let events = inbox.drain();
        if !events.is_empty() {
            return Ok(events);
        }
        let (tx, rx) = oneshot::channel();
        if let Some(old) = inbox.waker.replace(tx) {
            let _ = old.send(false);
        }
        Err(rx)
    }

    /// The events a woken poll takes.
    pub(crate) fn drain(&mut self, client: ClientKey) -> Vec<Event> {
        self.inboxes.get_mut(&client).map(Inbox::drain).unwrap_or_default()
    }

    /// Whether `client` holds `mode` on `name` (asking for it again renews it).
    pub(crate) fn holds_mode(&self, name: &[u8], client: ClientKey, mode: u8) -> bool {
        let Some(e) = self.entries.get(name) else { return false };
        match mode {
            MODE_READ => e.readers.contains_key(&client),
            MODE_STABLE => e.stable.contains_key(&client),
            // Its own delegation covers it.
            MODE_DIR_MUTATE => e.mutators.contains_key(&client) || e.writer.as_ref().is_some_and(|w| w.client == client && w.mode == MODE_DIR_DELEG),
            _ => e.writer.as_ref().is_some_and(|w| w.client == client && w.mode == mode),
        }
    }

    /// Whether a write under `name` at `epoch` is admitted: `epoch` is the
    /// name's committed version, someone holds it to write (the writer slot
    /// or a DIR_MUTATE), and no record that changes the version is in flight.
    pub(crate) fn admits(&self, name: &[u8], epoch: u64) -> bool {
        !self.turns.borrow().fencing.contains(name)
            && self.entries.get(name).is_some_and(|e| e.version == epoch && (e.writer.is_some() || !e.mutators.is_empty()))
    }

    /// Partition instance `from` asks whether a write at `epoch` is
    /// admitted under `name` (`admits`). Answers (valid, the name's
    /// committed version); a valid answer is recorded, so a later writer
    /// waits for `from` to forget it (`until`: when `from` certainly has).
    pub(crate) fn validate(&mut self, name: &[u8], epoch: u64, from: PeerInstance, now: Instant, until: Instant) -> (bool, u64) {
        let admitted = self.admits(name, epoch);
        let Some(e) = self.entries.get_mut(name) else { return (false, self.applied_rec) };
        if !admitted {
            return (false, e.version);
        }
        let v = e.validators.entry(from).or_insert(Validated { version: epoch, until, at: now });
        v.version = epoch;
        v.until = v.until.max(until);
        v.at = v.at.max(now);
        (true, epoch)
    }

    /// Invalidations committed drops need sent.
    pub(crate) fn take_invalidations(&mut self) -> Vec<Invalidation> {
        std::mem::take(&mut self.invalidations)
    }

    /// `inv` was acked, or its target's cache has lapsed: the confirmation it
    /// was for is gone. A newer confirmation for the same instance stays.
    pub(crate) fn invalidated(&mut self, inv: &Invalidation) {
        let Some(e) = self.entries.get_mut(&inv.name) else { return };
        if e.validators.get(&inv.to).is_some_and(|v| v.version < inv.version) {
            e.validators.remove(&inv.to);
            if e.idle() {
                self.entries.remove(&inv.name);
            }
            self.wake_gate();
        }
    }

    /// Opened with writer slots granted before: every partition in `pending`
    /// must ack the broadcast, or `until` pass, before a writer is granted.
    pub(crate) fn broadcast_started(&mut self, pending: HashSet<u64>, until: Instant) {
        self.reopen = Some(Reopen { pending, until });
    }

    pub(crate) fn broadcast_acked(&mut self, part: u64) {
        if let Some(r) = self.reopen.as_mut() {
            if r.pending.remove(&part) && r.pending.is_empty() {
                self.reopen = None;
                self.wake_gate();
            }
        }
    }

    /// Resolves when a gate may have opened (an ack, a lapse); the waiter
    /// asks again.
    pub(crate) fn gate_wait(&mut self) -> oneshot::Receiver<()> {
        let (tx, rx) = oneshot::channel();
        // A waiter gives up after a while; what it left is dropped here.
        self.gate_waiters.retain(|w| !w.is_canceled());
        self.gate_waiters.push(tx);
        rx
    }

    fn wake_gate(&mut self) {
        for w in self.gate_waiters.drain(..) {
            let _ = w.send(());
        }
    }

    /// A record that changes nothing, for the owner probe (it makes the log
    /// worker take an open tail of this instance's): its number.
    pub(crate) fn base_record(&mut self) -> u64 {
        self.next_rec()
    }

    /// The held writer slots for a checkpoint.
    pub(crate) fn snapshot(&self) -> LeaseCheckpoint {
        let mut entries: Vec<LeaseRecord> = self
            .entries
            .iter()
            .filter_map(|(name, e)| {
                e.writer.as_ref().map(|w| LeaseRecord {
                    name: name.clone(),
                    version: e.version,
                    holder: (w.client.kind, w.client.uuid),
                    mode: w.mode,
                })
            })
            .collect();
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        LeaseCheckpoint { seq: self.seq, applied_rec: self.applied_rec, entries }
    }
}

/// What `release` decided.
#[derive(Debug)]
pub(crate) enum Released {
    /// Nothing to record; the name's version.
    Done(u64),
    /// The writer slot: commit this record.
    Record(Record),
    /// A record for this name is in flight: wait for its turn and ask again.
    Busy,
}

/// A lease record read back from the log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Replayed {
    Change(Pending),
    /// A record that changes nothing (`LEASE_BASE`): only its number counts.
    Base(u64),
}

impl Registry {
    /// Load a checkpoint's lease table, keeping the names `keep` says are this
    /// partition's (a split child keeps its half).
    pub(crate) fn restore(&mut self, ckpt: &LeaseCheckpoint, keep: impl Fn(&[u8]) -> bool, now: Instant) {
        self.seq = self.seq.max(ckpt.seq);
        self.applied_rec = self.applied_rec.max(ckpt.applied_rec);
        self.replay_from = self.replay_from.max(ckpt.applied_rec);
        for r in ckpt.entries.iter().filter(|r| keep(&r.name)) {
            self.install(&Pending::Hold { rec: 0, record: r.clone() }, now);
        }
    }

    /// A lease record found by replay. Skipped when the checkpoint already
    /// holds it (`rec <= applied_rec`): records apply in order, so those are
    /// a prefix, whatever the checkpoint's cursor.
    pub(crate) fn replay(&mut self, r: &Replayed, keep: impl Fn(&[u8]) -> bool, now: Instant) {
        let rec = match r {
            Replayed::Change(p) => p.rec(),
            Replayed::Base(rec) => *rec,
        };
        self.seq = self.seq.max(rec);
        if rec <= self.replay_from {
            return;
        }
        self.applied_rec = self.applied_rec.max(rec);
        if let Replayed::Change(p) = r {
            if keep(p.name()) {
                self.install(p, now);
            }
        }
    }

    /// The partition opened at `now`: numbers continue above everything seen,
    /// every writer restored has a full TTL from now (its holder renews it
    /// here), and no WRITE / EXCLUSIVE goes to an existing name before
    /// `now + grace`.
    pub(crate) fn opened(&mut self, now: Instant, grace: Duration) {
        self.seq += 1;
        self.grace_until = now + grace;
        let deadline = now + self.ttl;
        let mut holders = Vec::new();
        for w in self.entries.values_mut().filter_map(|e| e.writer.as_mut()) {
            w.deadline = deadline;
            holders.push(w.client);
        }
        // Their deposition must reach them, also before their first poll.
        for c in holders {
            self.inbox(c, now);
        }
    }

    /// An in-place split: names outside the partition's range go.
    pub(crate) fn retain(&mut self, keep: impl Fn(&[u8]) -> bool) {
        self.entries.retain(|n, _| keep(n));
    }
}

impl Entry {
    /// Another client's in-memory holding that refuses `mode` for `me` (the
    /// writer slot is judged by the caller). None of them is recalled.
    fn conflict_without_writer(&self, me: ClientKey, mode: u8) -> Option<&'static str> {
        let held = [(MODE_STABLE, &self.stable), (MODE_READ, &self.readers), (MODE_DIR_MUTATE, &self.mutators)];
        held.into_iter()
            .find(|(m, holders)| clash(mode, *m, false) != Clash::Compatible && holders.keys().any(|k| *k != me))
            .map(|(m, _)| held_by(m))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: ClientKey = ClientKey { kind: 1, uuid: [0xa; 16] };
    const B: ClientKey = ClientKey { kind: 1, uuid: [0xb; 16] };
    const TTL: Duration = Duration::from_secs(30);
    const FORCE: Duration = Duration::from_secs(5);
    const CAP: Duration = Duration::from_secs(20);
    const CONTENDED: Duration = Duration::from_secs(60);

    fn reg() -> (Registry, Instant) {
        let now = Instant::now();
        (Registry::new(TTL, FORCE, CAP, CONTENDED, now), now)
    }

    /// Grant a writer mode through its record, as the write loop would.
    fn grant(r: &mut Registry, name: &[u8], c: ClientKey, mode: u8, now: Instant) -> u64 {
        match r.acquire(name, c, mode, false, false, now) {
            Acquired::Record(rec) => r.apply(&rec.pending, now),
            other => panic!("expected a record, got {other:?}"),
        }
    }

    fn granted(a: Acquired) -> Grant {
        match a {
            Acquired::Granted(g) => g,
            other => panic!("expected a grant, got {other:?}"),
        }
    }

    #[test]
    fn modes_admit_and_refuse_each_other_as_the_table_says() {
        let (mut r, now) = reg();
        // STABLE readers and a REPLACE writer coexist; WRITE is refused by both.
        granted(r.acquire(b"n", A, MODE_STABLE, false, false, now));
        grant(&mut r, b"n", B, MODE_REPLACE, now);
        assert!(matches!(r.acquire(b"n", A, MODE_WRITE, false, false, now), Acquired::Conflict(_)));
        let c = ClientKey { kind: 1, uuid: [0xc; 16] };
        assert!(matches!(r.acquire(b"n", c, MODE_STABLE, false, false, now), Acquired::Granted(_)));
        // A WRITE holder refuses STABLE, admits READ.
        grant(&mut r, b"w", A, MODE_WRITE, now);
        assert!(matches!(r.acquire(b"w", B, MODE_STABLE, false, false, now), Acquired::Conflict(_)));
        assert!(matches!(r.acquire(b"w", B, MODE_READ, false, false, now), Acquired::Granted(_)));
        // EXCLUSIVE is refused by any other holder, a reader included.
        assert!(matches!(r.acquire(b"w", A, MODE_EXCLUSIVE, false, false, now), Acquired::Conflict(_)));
        assert!(matches!(r.acquire(b"w", A, 9, false, false, now), Acquired::InvalidMode));
        // Whether two modes clash is symmetric; how (refused or recalled) need not be.
        for req in 1..MODES {
            for held in 1..MODES {
                let c = |a: usize, b: usize| CLASHES[a][b] != Clash::Compatible;
                assert_eq!(c(req, held), c(held, req), "{req} vs {held}");
            }
        }
    }

    #[test]
    fn a_writer_grant_is_versioned_by_its_record_and_a_drop_moves_the_version() {
        let (mut r, now) = reg();
        let v1 = grant(&mut r, b"n", A, MODE_WRITE, now);
        // A mode change of the same holder keeps the version.
        assert_eq!(grant(&mut r, b"n", A, MODE_EXCLUSIVE, now), v1);
        // Renewing the mode held needs no record.
        assert_eq!(granted(r.acquire(b"n", A, MODE_EXCLUSIVE, false, false, now)).version, v1);
        let Released::Record(rec) = r.release(b"n", A) else { panic!("a writer's release is a record") };
        let v2 = r.apply(&rec.pending, now);
        drop(rec);
        assert!(v2 > v1);
        let v3 = grant(&mut r, b"n", B, MODE_WRITE, now);
        assert!(v3 > v2);
        // A reader is told the version and that a writer is there.
        let g = granted(r.acquire(b"n", A, MODE_READ, false, false, now));
        assert_eq!((g.version, g.writer_present), (v3, true));
    }

    #[test]
    fn a_name_waits_for_its_record_in_flight_however_it_ends() {
        let (mut r, now) = reg();
        let Acquired::Record(rec) = r.acquire(b"n", A, MODE_WRITE, false, false, now) else { panic!() };
        assert!(matches!(r.acquire(b"n", B, MODE_READ, false, false, now), Acquired::Busy));
        assert!(matches!(r.release(b"n", B), Released::Busy));
        // Other names are not held up.
        assert!(matches!(r.acquire(b"m", B, MODE_WRITE, false, false, now), Acquired::Record(_)));
        let mut turn = r.wait(b"n").expect("a record is in flight");
        assert_eq!(turn.try_recv(), Ok(None));
        // The record failed: nothing applied, the name is free, waiters woken.
        drop(rec);
        assert_eq!(turn.try_recv(), Ok(Some(())));
        assert!(r.wait(b"n").is_none());
        assert!(matches!(r.acquire(b"n", B, MODE_WRITE, false, false, now), Acquired::Record(_)));
    }

    #[test]
    fn a_forced_acquire_deposes_the_writer_after_its_grace() {
        let (mut r, now) = reg();
        let v1 = grant(&mut r, b"n", A, MODE_WRITE, now);
        let Acquired::Recalling { eta } = r.acquire(b"n", B, MODE_WRITE, true, false, now) else { panic!() };
        assert_eq!(eta, FORCE);
        assert_eq!(r.drain(A), vec![Event { name: b"n".to_vec(), version: FORCE.as_millis() as u64, kind: EVENT_WILL_REVOKE_IN }]);
        // Unforced, a writer is still a conflict; forced, the grace runs on.
        assert!(matches!(r.acquire(b"n", B, MODE_WRITE, false, false, now), Acquired::Conflict(_)));
        let later = now + FORCE / 2;
        assert!(matches!(r.acquire(b"n", B, MODE_WRITE, true, false, later), Acquired::Recalling { .. }));
        let after = now + FORCE;
        let Acquired::Depose(depose) = r.acquire(b"n", B, MODE_WRITE, true, false, after) else { panic!() };
        let v2 = r.apply(&depose.pending, after);
        drop(depose);
        assert_eq!(r.drain(A), vec![Event { name: b"n".to_vec(), version: v2, kind: EVENT_LEASE_REVOKED }]);
        assert!(grant(&mut r, b"n", B, MODE_WRITE, after) > v2);
        assert!(v2 > v1);
        // Only WRITE is preempted.
        grant(&mut r, b"x", A, MODE_EXCLUSIVE, now);
        assert!(matches!(r.acquire(b"x", B, MODE_WRITE, true, false, now), Acquired::Conflict(_)));
    }

    /// The writer being deposed can neither renew its way out of the grace
    /// nor change mode out of the forced acquire's reach.
    #[test]
    fn a_pending_deposition_is_not_undone_by_its_writer() {
        let (mut r, now) = reg();
        grant(&mut r, b"n", A, MODE_WRITE, now);
        assert!(matches!(r.acquire(b"n", B, MODE_WRITE, true, false, now), Acquired::Recalling { .. }));
        let later = now + FORCE / 2;
        granted(r.acquire(b"n", A, MODE_WRITE, false, false, later));
        r.heartbeat(A, &[b"n"], &[], later);
        assert!(matches!(r.acquire(b"n", A, MODE_EXCLUSIVE, false, false, later), Acquired::Conflict(_)));
        assert!(matches!(r.acquire(b"n", A, MODE_REPLACE, false, false, later), Acquired::Conflict(_)));
        // Its own STABLE would refuse the force.
        assert!(matches!(r.acquire(b"n", A, MODE_STABLE, false, false, later), Acquired::Conflict(_)));
        assert!(matches!(r.acquire(b"n", B, MODE_WRITE, true, false, now + FORCE), Acquired::Depose(_)));
    }

    #[test]
    fn only_write_is_preempted() {
        let (mut r, now) = reg();
        grant(&mut r, b"x", A, MODE_EXCLUSIVE, now);
        assert!(matches!(r.acquire(b"x", B, MODE_WRITE, true, false, now), Acquired::Conflict(_)));
    }

    #[test]
    fn after_an_open_writers_wait_on_existing_keys_only() {
        let (mut r, now) = reg();
        let v_old = grant(&mut r, b"mine", A, MODE_WRITE, now);
        r.opened(now, Duration::from_secs(6));
        let pending = |a: Acquired| matches!(a, Acquired::RevokePending { .. });
        assert!(pending(r.acquire(b"k", B, MODE_WRITE, false, true, now)));
        assert!(pending(r.acquire(b"k", B, MODE_EXCLUSIVE, false, true, now)));
        // A new key has no reader to wait for; REPLACE and readers never wait.
        assert!(matches!(r.acquire(b"new", B, MODE_WRITE, false, false, now), Acquired::Record(_)));
        assert!(matches!(r.acquire(b"r", B, MODE_REPLACE, false, true, now), Acquired::Record(_)));
        assert!(matches!(r.acquire(b"k2", B, MODE_STABLE, false, true, now), Acquired::Granted(_)));
        // The holder renews what it holds, but does not upgrade.
        assert_eq!(granted(r.acquire(b"mine", A, MODE_WRITE, false, true, now)).version, v_old);
        assert!(pending(r.acquire(b"mine", A, MODE_EXCLUSIVE, false, true, now)));
        // Forced, even on a missing key: its readers cannot be judged yet.
        grant(&mut r, b"gone", A, MODE_WRITE, now);
        assert!(pending(r.acquire(b"gone", B, MODE_WRITE, true, false, now)));
        assert!(matches!(r.acquire(b"k", B, MODE_WRITE, false, true, now + Duration::from_secs(6)), Acquired::Record(_)));
    }

    #[test]
    fn expiry_drops_writers_by_record_and_readers_in_memory() {
        let (mut r, now) = reg();
        let v1 = grant(&mut r, b"n", A, MODE_WRITE, now);
        let reader = ClientKey { kind: 2, uuid: [0xc; 16] };
        granted(r.acquire(b"n", reader, MODE_READ, false, false, now + TTL / 2));
        assert!(r.tick(now + TTL / 2).is_empty());
        let drops = r.tick(now + TTL);
        assert_eq!(drops.len(), 1);
        // A failed drop leaves the writer; the next scan finds it again.
        drop(drops);
        let drops = r.tick(now + TTL);
        let v2 = r.apply(&drops[0].pending, now + TTL);
        drop(drops);
        assert!(v2 > v1);
        let revoked = Event { name: b"n".to_vec(), version: v2, kind: EVENT_LEASE_REVOKED };
        assert_eq!(r.drain(reader), vec![revoked.clone()]);
        assert_eq!(r.drain(A), vec![revoked]);
        // The reader lapses with no record.
        assert!(r.tick(now + TTL / 2 + TTL).is_empty());
        assert!(r.entries.is_empty());
    }

    #[test]
    fn a_reopen_restores_the_checkpoint_and_replays_only_later_records() {
        let (mut src, now) = reg();
        let v_kept = grant(&mut src, b"kept", A, MODE_WRITE, now);
        let commit = |r: &mut Registry, rec: Record| {
            r.apply(&rec.pending, now);
            rec.pending.clone()
        };
        let Acquired::Record(rec) = src.acquire(b"dropped", A, MODE_WRITE, false, false, now) else { panic!() };
        let dropped = commit(&mut src, rec);
        let ckpt = src.snapshot();
        // After the checkpoint: one release, one grant.
        let Released::Record(rec) = src.release(b"dropped", A) else { panic!() };
        let release = commit(&mut src, rec);
        let Acquired::Record(rec) = src.acquire(b"later", B, MODE_WRITE, false, false, now) else { panic!() };
        let later = commit(&mut src, rec);

        let (mut r, now) = reg();
        r.restore(&ckpt, |_| true, now);
        // The log from before the checkpoint's cursor holds the covered
        // record too; it is skipped, the later ones are applied.
        for p in [&dropped, &release, &later] {
            r.replay(&Replayed::Change(p.clone()), |_| true, now);
        }
        r.opened(now, Duration::ZERO);
        let hb = r.heartbeat(A, &[b"kept", b"dropped"], &[], now);
        assert_eq!(hb[0], (true, v_kept));
        // An idle name keeps no version; it reads the applied one, past its drop.
        assert!(!hb[1].0 && hb[1].1 >= release.rec(), "{hb:?}");
        assert_eq!(r.heartbeat(B, &[b"later"], &[], now), vec![(true, later.rec())]);
        assert!(grant(&mut r, b"new", B, MODE_WRITE, now) > later.rec());

        // A split child keeps its own names.
        let (mut child, now) = reg();
        child.restore(&ckpt, |n| n.starts_with(b"k"), now);
        assert_eq!(child.heartbeat(A, &[b"kept", b"dropped"], &[], now).iter().map(|h| h.0).collect::<Vec<_>>(), vec![true, false]);
    }

    /// A writer restored at an open has a whole TTL from the open, however long
    /// the replay before it took, and hears its expiry without having polled.
    #[test]
    fn a_restored_writer_has_a_full_ttl_from_the_open() {
        let (mut src, t0) = reg();
        let v = grant(&mut src, b"n", A, MODE_WRITE, t0);
        let ckpt = src.snapshot();
        let (mut r, _) = reg();
        r.restore(&ckpt, |_| true, t0);
        let open = t0 + 2 * TTL;
        r.opened(open, Duration::ZERO);
        assert!(r.tick(open + Duration::from_secs(1)).is_empty(), "expired by the time spent recovering");
        let drops = r.tick(open + TTL);
        assert_eq!(drops.len(), 1);
        let v2 = r.apply(&drops[0].pending, open + TTL);
        assert!(v2 > v);
        assert_eq!(r.drain(A), vec![Event { name: b"n".to_vec(), version: v2, kind: EVENT_LEASE_REVOKED }]);
    }

    /// A restored writer deposed before it polls still finds the event when
    /// it does, a scan later; the replay leaves no old event behind.
    #[test]
    fn a_restored_writer_hears_its_deposition_and_nothing_older() {
        let (mut src, now) = reg();
        grant(&mut src, b"n", A, MODE_WRITE, now);
        let ckpt = src.snapshot();
        // After the checkpoint: A deposed by a forced acquire, then A again.
        src.acquire(b"n", B, MODE_WRITE, true, false, now);
        let Acquired::Depose(depose) = src.acquire(b"n", B, MODE_WRITE, true, false, now + FORCE) else { panic!() };
        src.apply(&depose.pending, now + FORCE);
        let depose = {
            let ended = depose;
            ended.pending.clone()
        };
        let Acquired::Record(again) = src.acquire(b"n", A, MODE_WRITE, false, false, now + FORCE) else { panic!() };
        src.apply(&again.pending, now + FORCE);

        let (mut r, _) = reg();
        r.restore(&ckpt, |_| true, now);
        for p in [&depose, &again.pending] {
            r.replay(&Replayed::Change(p.clone()), |_| true, now);
        }
        let open = now + FORCE;
        r.opened(open, Duration::ZERO);
        assert!(r.drain(A).is_empty(), "the replay delivered an old revocation");
        // Deposed again, after the open: heard a scan later.
        r.acquire(b"n", B, MODE_WRITE, true, false, open);
        let Acquired::Depose(d) = r.acquire(b"n", B, MODE_WRITE, true, false, open + FORCE) else { panic!() };
        let v = r.apply(&d.pending, open + FORCE);
        drop(d);
        assert!(r.tick(open + FORCE + Duration::from_secs(1)).is_empty());
        let events = r.drain(A);
        assert_eq!(events.last(), Some(&Event { name: b"n".to_vec(), version: v, kind: EVENT_LEASE_REVOKED }), "{events:?}");
    }

    /// The checkpoint's `seq` is past `applied_rec` while a record is in
    /// flight; that record commits after the checkpoint and must replay.
    #[test]
    fn a_record_in_flight_at_the_checkpoint_is_replayed() {
        let (mut src, now) = reg();
        let Acquired::Record(rec) = src.acquire(b"n", A, MODE_WRITE, false, false, now) else { panic!() };
        let ckpt = src.snapshot();
        assert!(ckpt.seq > ckpt.applied_rec);
        src.apply(&rec.pending, now);
        let (mut r, _) = reg();
        r.restore(&ckpt, |_| true, now);
        r.replay(&Replayed::Change(rec.pending.clone()), |_| true, now);
        assert_eq!(r.heartbeat(A, &[b"n"], &[], now), vec![(true, rec.pending.rec())]);
    }

    /// A merged open loads both sources' records: every slot, and numbers
    /// above both.
    #[test]
    fn a_merge_restores_both_sides_and_numbers_go_on_above_both() {
        let (mut left, now) = reg();
        let (mut right, _) = reg();
        let vl = grant(&mut left, b"b", A, MODE_WRITE, now);
        for n in [&b"q1"[..], b"q2", b"q3"] {
            grant(&mut right, n, B, MODE_WRITE, now);
        }
        let (lc, rc) = (left.snapshot(), right.snapshot());
        let (mut m, _) = reg();
        // The higher side first: a restore that overwrote instead of taking
        // the max would lose it.
        assert!(rc.seq > lc.seq);
        m.restore(&rc, |_| true, now);
        m.restore(&lc, |_| true, now);
        m.opened(now, Duration::ZERO);
        assert_eq!(m.heartbeat(A, &[b"b"], &[], now), vec![(true, vl)]);
        assert!(m.heartbeat(B, &[b"q1", b"q2", b"q3"], &[], now).iter().all(|h| h.0));
        assert!(grant(&mut m, b"new", A, MODE_WRITE, now) > lc.seq.max(rc.seq));
    }

    const P: PeerInstance = (7, 70);
    const T: Duration = Duration::from_secs(5);

    /// A data partition told the writer's epoch is valid must forget it (an
    /// ack) before the next writer is granted; one that cannot be told holds
    /// it back until its word lapses.
    #[test]
    fn a_new_writer_waits_until_data_partitions_forgot_the_last() {
        let (mut r, now) = reg();
        let v1 = grant(&mut r, b"n", A, MODE_WRITE, now);
        assert_eq!(r.validate(b"n", v1, P, now, now + T), (true, v1));
        assert_eq!(r.validate(b"n", v1 + 1, P, now, now + T), (false, v1));
        assert_eq!(r.validate(b"other", 3, P, now, now + T).0, false);
        let Released::Record(rel) = r.release(b"n", A) else { panic!() };
        let v2 = r.apply(&rel.pending, now);
        drop(rel);
        let invs = r.take_invalidations();
        assert_eq!(invs, vec![Invalidation { name: b"n".to_vec(), version: v2, to: P, until: now + T, since: now }]);
        // Invalid now that the writer is gone.
        assert_eq!(r.validate(b"n", v1, P, now, now + T), (false, v2));
        let Acquired::AwaitGate { eta } = r.acquire(b"n", B, MODE_WRITE, false, false, now) else { panic!() };
        assert_eq!(eta, GATE_ETA_MAX);
        let mut opened = r.gate_wait();
        r.invalidated(&invs[0]);
        assert_eq!(opened.try_recv(), Ok(Some(())));
        assert!(matches!(r.acquire(b"n", B, MODE_WRITE, false, false, now), Acquired::Record(_)));

        // Not acked: granted once the word lapsed.
        let (mut r, now) = reg();
        let v1 = grant(&mut r, b"n", A, MODE_WRITE, now);
        r.validate(b"n", v1, P, now, now + T);
        let Released::Record(rel) = r.release(b"n", A) else { panic!() };
        r.apply(&rel.pending, now);
        drop(rel);
        assert!(matches!(r.acquire(b"n", B, MODE_WRITE, false, false, now + T / 2), Acquired::AwaitGate { .. }));
        assert!(matches!(r.acquire(b"n", B, MODE_WRITE, false, false, now + T), Acquired::Record(_)));
    }

    /// An invalidation for an old writer does not take away the confirmation
    /// the same data partition instance got for the writer after it.
    #[test]
    fn a_late_invalidation_leaves_a_newer_confirmation() {
        let (mut r, now) = reg();
        let v1 = grant(&mut r, b"n", A, MODE_WRITE, now);
        r.validate(b"n", v1, P, now, now + T);
        let Released::Record(rel) = r.release(b"n", A) else { panic!() };
        r.apply(&rel.pending, now);
        drop(rel);
        let old = r.take_invalidations().remove(0);
        // Its word lapsed; the next writer is confirmed to the same instance.
        let later = now + T;
        let v3 = grant(&mut r, b"n", B, MODE_WRITE, later);
        assert_eq!(r.validate(b"n", v3, P, now, later + T), (true, v3));
        r.invalidated(&old);
        let Released::Record(rel) = r.release(b"n", B) else { panic!() };
        r.apply(&rel.pending, later);
        drop(rel);
        assert_eq!(r.take_invalidations().len(), 1, "the newer confirmation was lost");
    }

    /// After an open with leases issued before, no writer is granted until
    /// the namespace acked the broadcast or its time passed; a holder renews.
    #[test]
    fn after_an_open_writers_wait_for_the_broadcast() {
        let (mut src, now) = reg();
        let v = grant(&mut src, b"held", A, MODE_WRITE, now);
        let ckpt = src.snapshot();
        let (mut r, _) = reg();
        r.restore(&ckpt, |_| true, now);
        r.opened(now, Duration::ZERO);
        r.broadcast_started([1, 2].into(), now + T);
        assert!(matches!(r.acquire(b"new", B, MODE_WRITE, false, false, now), Acquired::AwaitGate { .. }));
        assert!(matches!(r.acquire(b"held", A, MODE_EXCLUSIVE, false, false, now), Acquired::AwaitGate { .. }));
        assert_eq!(granted(r.acquire(b"held", A, MODE_WRITE, false, false, now)).version, v);
        granted(r.acquire(b"read", B, MODE_READ, false, false, now));
        let mut opened = r.gate_wait();
        r.broadcast_acked(1);
        assert_eq!(opened.try_recv(), Ok(None));
        r.broadcast_acked(2);
        assert_eq!(opened.try_recv(), Ok(Some(())));
        assert!(matches!(r.acquire(b"new", B, MODE_WRITE, false, false, now), Acquired::Record(_)));
        // Unacked: its time passing opens it (the scan wakes the waiters).
        let (mut r, now) = reg();
        r.broadcast_started([1].into(), now + T);
        let mut opened = r.gate_wait();
        r.tick(now + T);
        assert_eq!(opened.try_recv(), Ok(Some(())));
        assert!(matches!(r.acquire(b"new", B, MODE_WRITE, false, false, now + T), Acquired::Record(_)));
    }

    const M: u8 = MODE_DIR_MUTATE;
    const D: u8 = MODE_DIR_DELEG;
    const X: u8 = MODE_EXCLUSIVE;

    /// The directory modes cell by cell: DIR_MUTATE shares with itself and
    /// recalls a delegation; a delegation is refused by anyone changing the
    /// directory; EXCLUSIVE is refused by DIR_MUTATE and recalls a
    /// delegation; the file modes leave both alone.
    #[test]
    fn the_directory_modes_clash_as_the_table_says() {
        let (mut r, now) = reg();
        let c = ClientKey { kind: 1, uuid: [0xc; 16] };
        // DIR_MUTATE: many holders, the version unchanged.
        let ga = granted(r.acquire(b"d", A, M, false, false, now));
        let gb = granted(r.acquire(b"d", B, M, false, false, now));
        assert_eq!(ga.version, gb.version);
        assert!(matches!(r.acquire(b"d", c, D, false, false, now), Acquired::Conflict(_)));
        assert!(matches!(r.acquire(b"d", c, X, false, false, now), Acquired::Conflict(_)));
        // Its own DIR_MUTATE does not refuse a holder, and goes with the grant.
        granted(r.acquire(b"own", A, M, false, false, now));
        grant(&mut r, b"own", A, D, now);
        assert!(r.entries[&b"own"[..]].mutators.is_empty(), "its own DIR_MUTATE outlived the delegation's grant");
        // A delegation: refused by a second, recalled by DIR_MUTATE and EXCLUSIVE.
        let (mut r, now) = reg();
        grant(&mut r, b"d", A, D, now);
        assert!(matches!(r.acquire(b"d", B, D, false, false, now), Acquired::Conflict(_)));
        assert!(matches!(r.acquire(b"d", B, M, false, false, now), Acquired::Recalling { .. }));
        assert!(matches!(r.acquire(b"d", c, X, false, false, now), Acquired::Recalling { .. }));
        // File modes neither clash with nor recall it.
        for m in [MODE_READ, MODE_STABLE] {
            assert!(matches!(r.acquire(b"d", c, m, false, false, now), Acquired::Granted(_)), "mode {m}");
        }
        assert!(matches!(r.acquire(b"d", c, MODE_WRITE, false, false, now), Acquired::Conflict(_)), "one writer slot");
    }

    /// DIR_MUTATE is in memory: holders write at the name's version, a
    /// delegation or EXCLUSIVE granted after them moves it, and with nobody
    /// holding it to write no write is admitted.
    #[test]
    fn a_delegation_fences_the_writes_of_dir_mutate_holders() {
        let (mut r, now) = reg();
        let v = granted(r.acquire(b"d", A, M, false, false, now)).version;
        assert!(r.admits(b"d", v));
        assert!(!r.admits(b"d", v + 1));
        let Released::Done(_) = r.release(b"d", A) else { panic!() };
        assert!(!r.admits(b"d", v), "admitted with nobody holding the name");
        let v = granted(r.acquire(b"d", A, M, false, false, now)).version;
        r.release(b"d", A);
        let vd = grant(&mut r, b"d", B, D, now);
        assert!(vd > v);
        assert!(!r.admits(b"d", v), "an old DIR_MUTATE write passes a delegation");
        assert!(r.admits(b"d", vd));
        // The same for a P asking M.
        assert_eq!(r.validate(b"d", v, P, now, now + T).0, false);
        assert_eq!(r.validate(b"d", vd, P, now, now + T), (true, vd));
    }

    /// A word given to P for a DIR_MUTATE holder holds the next delegation
    /// back like a writer's.
    #[test]
    fn a_word_on_a_dir_mutate_write_gates_the_next_delegation() {
        let (mut r, now) = reg();
        let v = granted(r.acquire(b"d", A, M, false, false, now)).version;
        assert_eq!(r.validate(b"d", v, P, now, now + T), (true, v));
        r.release(b"d", A);
        assert!(matches!(r.acquire(b"d", B, D, false, false, now), Acquired::AwaitGate { .. }));
        assert!(matches!(r.acquire(b"d", B, D, false, false, now + T), Acquired::Record(_)));
    }

    /// While a record that changes the version is in flight no write under
    /// the name is admitted; a mode change of the same holder is no such
    /// record.
    #[test]
    fn writes_wait_for_a_record_that_changes_the_version() {
        let (mut r, now) = reg();
        let v = grant(&mut r, b"d", A, D, now);
        let Released::Record(rel) = r.release(b"d", A) else { panic!() };
        assert!(!r.admits(b"d", v), "admitted while its drop is in flight");
        drop(rel);
        assert!(r.admits(b"d", v), "the drop failed: the writer stands");
        let Acquired::Record(change) = r.acquire(b"d", A, X, false, false, now) else { panic!() };
        assert!(r.admits(b"d", v), "its own mode change refused the holder's writes");
        r.apply(&change.pending, now);
    }

    /// A recalled holder releases: the request parked on it is woken and
    /// granted. One that does not is deposed after the grace, losing its own
    /// DIR_MUTATE with the slot.
    #[test]
    fn a_recalled_delegation_is_released_or_deposed() {
        let (mut r, now) = reg();
        grant(&mut r, b"d", A, D, now);
        let Acquired::Recalling { eta } = r.acquire(b"d", B, M, false, false, now) else { panic!() };
        assert_eq!(eta, FORCE);
        assert_eq!(r.drain(A), vec![Event { name: b"d".to_vec(), version: FORCE.as_millis() as u64, kind: EVENT_WILL_REVOKE_IN }]);
        let mut woken = r.gate_wait();
        let Released::Record(rel) = r.release(b"d", A) else { panic!() };
        r.apply(&rel.pending, now);
        drop(rel);
        assert_eq!(woken.try_recv(), Ok(Some(())), "the parked request was not woken");
        let v = granted(r.acquire(b"d", B, M, false, false, now)).version;
        assert!(r.admits(b"d", v));

        let (mut r, now) = reg();
        grant(&mut r, b"d", A, D, now);
        granted(r.acquire(b"d", A, M, false, false, now));
        r.acquire(b"d", B, M, false, false, now);
        assert!(matches!(r.acquire(b"d", B, M, false, false, now + FORCE / 2), Acquired::Recalling { .. }));
        let Acquired::Depose(d) = r.acquire(b"d", B, M, false, false, now + FORCE) else { panic!() };
        r.apply(&d.pending, now + FORCE);
        drop(d);
        assert!(r.entries.get(&b"d"[..]).is_none_or(|e| e.mutators.is_empty()), "the deposed holder kept its DIR_MUTATE");
        granted(r.acquire(b"d", B, M, false, false, now + FORCE));
        assert!(matches!(r.acquire(b"d", B, X, false, false, now + FORCE), Acquired::Record(_)), "own DIR_MUTATE only");
    }

    /// A directory whose delegation was recalled is delegated to no one for
    /// a while, its recalled holder included: clients changing it in turn
    /// would each take it and each be recalled. Another directory is not
    /// held back, and after the window the directory is delegated again.
    #[test]
    fn a_recalled_directory_is_delegated_to_no_one_for_a_while() {
        let c = ClientKey { kind: 1, uuid: [0xc; 16] };
        let (mut r, now) = reg();
        grant(&mut r, b"d", A, D, now);
        assert!(matches!(r.acquire(b"d", B, M, false, false, now), Acquired::Recalling { .. }));
        let Released::Record(rel) = r.release(b"d", A) else { panic!() };
        r.apply(&rel.pending, now);
        drop(rel);
        granted(r.acquire(b"d", B, M, false, false, now));
        // B's DIR_MUTATE lapsed: nothing but the recall holds a delegation off.
        let t = now + TTL + Duration::from_secs(1);
        r.tick(t);
        assert!(r.entries.get(&b"d"[..]).is_none_or(|e| e.mutators.is_empty()));
        assert!(matches!(r.acquire(b"d", c, D, false, false, t), Acquired::Conflict(_)));
        assert!(matches!(r.acquire(b"d", A, D, false, false, t), Acquired::Conflict(_)));
        grant(&mut r, b"e", c, D, t);
        // Nothing else is held back by the window.
        granted(r.acquire(b"d", c, M, false, false, t));
        assert!(matches!(r.acquire(b"d", c, X, false, false, t), Acquired::Record(_)));
        assert!(matches!(r.acquire(b"f", c, MODE_WRITE, false, false, t), Acquired::Record(_)));
        let later = now + CONTENDED + Duration::from_secs(1);
        r.tick(later);
        grant(&mut r, b"d", c, D, later);

        // 0: no window at all.
        let now = Instant::now();
        let mut r = Registry::new(TTL, FORCE, CAP, Duration::ZERO, now);
        grant(&mut r, b"d", A, D, now);
        assert!(matches!(r.acquire(b"d", B, M, false, false, now), Acquired::Recalling { .. }));
        let Released::Record(rel) = r.release(b"d", A) else { panic!() };
        r.apply(&rel.pending, now);
        drop(rel);
        grant(&mut r, b"d", B, D, now);
    }

    /// A recalled delegation's holder that reports it is flushing pushes its
    /// deposition on, a grace at a time, up to the cap from the recall; a
    /// forced WRITE's writer cannot.
    #[test]
    fn a_flushing_holder_holds_its_deposition_off_up_to_the_cap() {
        let (mut r, now) = reg();
        grant(&mut r, b"d", A, D, now);
        r.acquire(b"d", B, M, false, false, now);
        let mut t = now;
        while t < now + CAP {
            t += FORCE / 2;
            r.heartbeat(A, &[b"d"], &[b"d"], t);
            let deposed = matches!(r.acquire(b"d", B, M, false, false, t), Acquired::Depose(_));
            assert_eq!(deposed, t >= now + CAP, "at {:?}", t - now);
            if deposed {
                break;
            }
        }
        // Not flushing: the grace holds.
        let (mut r, now) = reg();
        grant(&mut r, b"w", A, MODE_WRITE, now);
        r.acquire(b"w", B, MODE_WRITE, true, false, now);
        r.heartbeat(A, &[b"w"], &[b"w"], now + FORCE / 2);
        assert!(matches!(r.acquire(b"w", B, MODE_WRITE, true, false, now + FORCE), Acquired::Depose(_)));
    }

    /// A delegation's holder asking DIR_MUTATE is answered without one: it
    /// would refuse the EXCLUSIVE that recalls the delegation.
    #[test]
    fn a_delegation_holder_keeps_no_dir_mutate_that_refuses_its_recall() {
        let (mut r, now) = reg();
        let vd = grant(&mut r, b"d", A, D, now);
        assert_eq!(granted(r.acquire(b"d", A, M, false, false, now)).version, vd);
        assert!(matches!(r.acquire(b"d", B, X, false, false, now), Acquired::Recalling { .. }), "EXCLUSIVE refused by the holder's own DIR_MUTATE");
    }

    /// After a drop, a new DIR_MUTATE waits until no data partition can still
    /// accept writes on a word given for the old version; one given for the
    /// current version does not hold it back.
    #[test]
    fn dir_mutate_after_a_drop_waits_for_old_words() {
        let (mut r, now) = reg();
        let vd = grant(&mut r, b"d", A, D, now);
        assert_eq!(r.validate(b"d", vd, P, now, now + T), (true, vd));
        let Released::Record(rel) = r.release(b"d", A) else { panic!() };
        r.apply(&rel.pending, now);
        drop(rel);
        assert!(matches!(r.acquire(b"d", B, M, false, false, now), Acquired::AwaitGate { .. }));
        let inv = r.take_invalidations().remove(0);
        r.invalidated(&inv);
        let v = granted(r.acquire(b"d", B, M, false, false, now)).version;
        assert_eq!(r.validate(b"d", v, P, now, now + T), (true, v));
        granted(r.acquire(b"d", A, M, false, false, now));
    }

    /// After an open with leases issued before, a new DIR_MUTATE holder waits
    /// for the broadcast like a new writer: words an earlier instance gave
    /// are not in this one's validators.
    #[test]
    fn after_an_open_a_new_dir_mutate_waits_for_the_broadcast() {
        let (mut r, now) = reg();
        r.broadcast_started([1].into(), now + T);
        assert!(matches!(r.acquire(b"d", B, M, false, false, now), Acquired::AwaitGate { .. }));
        r.broadcast_acked(1);
        granted(r.acquire(b"d", B, M, false, false, now));
    }

    /// A delegation's holder asking DIR_MUTATE renews nothing new: it is a
    /// renewal (no pending read takes its delegation back).
    #[test]
    fn a_delegation_holder_asking_dir_mutate_is_renewing() {
        let (mut r, now) = reg();
        grant(&mut r, b"d", A, D, now);
        assert!(r.holds_mode(b"d", A, M));
        assert!(granted(r.acquire(b"d", A, M, false, false, now)).renewed);
        assert!(!r.holds_mode(b"d", B, M));
    }

    /// DIR_MUTATE holders lapse with their TTL; a holder renews them.
    #[test]
    fn dir_mutate_holders_lapse_unless_renewed() {
        let (mut r, now) = reg();
        let v = granted(r.acquire(b"d", A, M, false, false, now)).version;
        granted(r.acquire(b"d", B, M, false, false, now));
        assert_eq!(r.heartbeat(B, &[b"d"], &[], now + TTL / 2), vec![(true, v)]);
        r.tick(now + TTL);
        assert!(r.admits(b"d", v), "the renewed holder lapsed");
        assert_eq!(r.heartbeat(A, &[b"d"], &[], now + TTL), vec![(false, v)]);
        r.tick(now + TTL / 2 + TTL);
        assert!(!r.admits(b"d", v));
    }

    #[test]
    fn a_newer_poll_replaces_the_parked_one_and_an_overflow_says_so() {
        let (mut r, now) = reg();
        let Err(mut first) = r.poll(A, now) else { panic!("empty inbox parks") };
        let Err(mut second) = r.poll(A, now) else { panic!() };
        assert_eq!(first.try_recv(), Ok(Some(false)));
        grant(&mut r, b"n", B, MODE_WRITE, now);
        granted(r.acquire(b"n", A, MODE_READ, false, false, now));
        let Released::Record(rel) = r.release(b"n", B) else { panic!() };
        r.apply(&rel.pending, now);
        assert_eq!(second.try_recv(), Ok(Some(true)));
        assert_eq!(r.drain(A).len(), 1);
        for i in 0..=MAX_INBOX_EVENTS as u64 {
            r.inboxes.get_mut(&A).unwrap().push(Event { name: vec![], version: i, kind: EVENT_WRITER_CLOSED });
        }
        assert_eq!(r.drain(A), vec![Event { name: vec![], version: 0, kind: EVENT_META_CHANGED }]);
    }
}
