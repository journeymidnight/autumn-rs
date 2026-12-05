//! Directory delegation (`--dir-delegation`, off by default). A directory
//! this mount keeps changing is delegated to it (the partition's DIR_DELEG):
//! its names are read once into a set on the directory's own shard, every
//! name request for it is routed there, and LOOKUP and READDIR are answered
//! from the set. Changes are still written as they come (under the
//! delegation, which admits this mount's writes) and keep the set up to
//! date. Another client changing the directory recalls the delegation; the
//! mount gives it back and backs off.
//!
//! All of it runs on the mount's one runtime thread: the table is shared by
//! the shards, read when a request is routed and changed by the directory's
//! shard and by the shard finishing a forwarded half of a name request.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::ffi::{OsStr, OsString};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};
use autumn_client::lease::{Grant, Want};
use autumn_fs::schema::{DirentValue, ReaddirEntry, DT_DIR};
use autumn_fs::state::{ino_shard, FsState, FuseLease};
use autumn_fs::{dir, dir_lease, ino_lease, key};
use autumn_rpc::lease_rpc::MODE_DIR_DELEG;
use futures::channel::mpsc::UnboundedSender;

use crate::bridge::{FsRequest, Reply};

/// Name changes of one directory within `WINDOW` that ask for it.
const ASK_AFTER: u32 = 3;
const WINDOW: Duration = Duration::from_secs(1);
/// A delegation unused this long is given back.
pub const IDLE: Duration = Duration::from_secs(5);
/// Most names a delegated directory holds; past it, it is given back.
pub const MAX_NAMES: usize = 65536;
/// After a recall or a refusal, the directory is not asked for again for
/// this long, doubling up to `BACKOFF_MAX`.
const BACKOFF_FIRST: Duration = Duration::from_secs(30);
const BACKOFF_MAX: Duration = Duration::from_secs(300);
/// Bound on waiting for the other shards to finish what they had.
const BARRIER_TIMEOUT: Duration = Duration::from_secs(30);

/// Requests answered from a delegated directory's set (tests).
pub static LOCAL_ANSWERS: AtomicU64 = AtomicU64::new(0);

/// Test only: 1 holds the next `Delegate` before it asks (2 while held).
#[doc(hidden)]
pub static DELEGATE_TEST_HOLD: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

enum Dir {
    /// Routed to its shard; the grant is being asked for. The names changed
    /// meanwhile, by any shard: read again after the names are, since a
    /// change can land before the grant and finish (and be noted) after it.
    Asking(Vec<Vec<u8>>),
    Held(Held),
}

struct Held {
    names: BTreeMap<Vec<u8>, DirentValue>,
    used: Instant,
    /// Which grant: an idle ticker of an earlier one stops.
    gen: u64,
}

/// The mount's delegated directories.
pub struct Delegations {
    txs: Rc<Vec<UnboundedSender<FsRequest>>>,
    dirs: RefCell<HashMap<u64, Dir>>,
    /// Name changes routed per directory: (window start, count).
    recent: RefCell<HashMap<u64, (Instant, u32)>>,
    /// Not asked for again before the instant; the next backoff.
    backoff: RefCell<HashMap<u64, (Instant, Duration)>>,
    gens: std::cell::Cell<u64>,
}

impl Delegations {
    pub fn new(txs: Rc<Vec<UnboundedSender<FsRequest>>>) -> Rc<Self> {
        Rc::new(Self { txs, dirs: RefCell::default(), recent: RefCell::default(), backoff: RefCell::default(), gens: Default::default() })
    }

    fn shard_of(&self, dir: u64) -> &UnboundedSender<FsRequest> {
        &self.txs[ino_shard(dir, self.txs.len() as u64) as usize]
    }

    /// Where a request from the kernel goes when it names a directory that
    /// is (or now becomes) delegated: that directory's shard. A name change
    /// of a directory changed often enough asks for it first.
    pub fn route(&self, req: &FsRequest) -> Option<u64> {
        if !crate::params().dir_delegation.get() {
            return None;
        }
        use FsRequest::*;
        let (dir, changes) = match req {
            Lookup { parent, .. } => (*parent, false),
            Create { parent, .. } | Mkdir { parent, .. } | Symlink { parent, .. } | Unlink { parent, .. } | Rmdir { parent, .. } => {
                (*parent, true)
            }
            Rename { old_parent, new_parent, .. } if old_parent == new_parent => (*new_parent, true),
            _ => return None,
        };
        if self.dirs.borrow().contains_key(&dir) {
            return Some(dir);
        }
        if changes && self.asks(dir) {
            self.dirs.borrow_mut().insert(dir, Dir::Asking(Vec::new()));
            self.prepare(dir);
            return Some(dir);
        }
        None
    }

    /// Before `dir`'s shard asks for it, every shard runs what it had:
    /// requests routed before `dir` was marked, and the halves they hand to
    /// other shards (hence twice), so no change of them lands after the
    /// names are read. Off the shards, so no shard waits for another.
    fn prepare(&self, dir: u64) {
        let txs = self.txs.clone();
        let to = self.shard_of(dir).clone();
        compio::runtime::spawn(async move {
            for _ in 0..2 {
                if let Err(e) = barrier(&txs).await {
                    tracing::warn!(dir, error = %e, "directory delegation not asked for");
                    // `Delegate` sees no answer and backs off.
                    crate::shard::forward(&to, FsRequest::Delegate { dir, ready: false });
                    return;
                }
            }
            crate::shard::forward(&to, FsRequest::Delegate { dir, ready: true });
        })
        .detach();
    }

    /// Counts a change of `dir`; whether it is now asked for.
    fn asks(&self, dir: u64) -> bool {
        let now = Instant::now();
        if self.backoff.borrow().get(&dir).is_some_and(|(until, _)| now < *until) {
            return false;
        }
        let mut recent = self.recent.borrow_mut();
        let e = recent.entry(dir).or_insert((now, 0));
        if now.duration_since(e.0) > WINDOW {
            *e = (now, 0);
        }
        e.1 += 1;
        if e.1 >= ASK_AFTER {
            recent.remove(&dir);
            return true;
        }
        // Old windows go, so the table stays small.
        if recent.len() > 4096 {
            recent.retain(|_, (t, _)| now.duration_since(*t) <= WINDOW);
        }
        false
    }

    /// `parent/name` from a delegated directory's set: `None` when `parent`
    /// is not delegated, else whether the name exists.
    pub fn lookup(&self, state: &FsState, parent: u64, name: &OsStr) -> Option<Option<DirentValue>> {
        self.check(state, parent);
        let mut dirs = self.dirs.borrow_mut();
        let Some(Dir::Held(h)) = dirs.get_mut(&parent) else { return None };
        h.used = Instant::now();
        LOCAL_ANSWERS.fetch_add(1, Relaxed);
        Some(h.names.get(name.as_encoded_bytes()).copied())
    }

    /// A delegated directory's entries from `offset` on, as
    /// `dir::readdir_bounded` lists them (positions: `.` 1, `..` 2, the names
    /// from 3).
    pub fn readdir(&self, state: &FsState, dir: u64, offset: i64, max: usize) -> Option<Vec<ReaddirEntry>> {
        self.check(state, dir);
        let mut dirs = self.dirs.borrow_mut();
        let Some(Dir::Held(h)) = dirs.get_mut(&dir) else { return None };
        h.used = Instant::now();
        LOCAL_ANSWERS.fetch_add(1, Relaxed);
        let mut out = Vec::new();
        if offset <= 0 {
            out.push(ReaddirEntry { ino: dir, offset: 1, kind: DT_DIR, name: ".".into() });
        }
        if offset <= 1 {
            out.push(ReaddirEntry { ino: dir, offset: 2, kind: DT_DIR, name: "..".into() });
        }
        let skip = (offset - 2).max(0) as usize;
        for (i, (name, d)) in h.names.iter().enumerate().skip(skip) {
            if out.len() >= max {
                break;
            }
            // SAFETY: names are stored as the OS-encoded bytes they were made from.
            let name = unsafe { OsString::from_encoded_bytes_unchecked(name.clone()) };
            out.push(ReaddirEntry { ino: d.child_inode, offset: i as i64 + 3, kind: d.file_type, name });
        }
        Some(out)
    }

    /// A name of a delegated directory written: its set follows.
    pub fn changed(&self, parent: u64, name: &OsStr, value: Option<DirentValue>) {
        let mut dirs = self.dirs.borrow_mut();
        let name = name.as_encoded_bytes().to_vec();
        match dirs.get_mut(&parent) {
            Some(Dir::Held(h)) => {
                h.used = Instant::now();
                set(&mut h.names, name, value);
            }
            Some(Dir::Asking(log)) => log.push(name),
            None => {}
        }
    }

    /// Asked for or held.
    pub fn is_on(&self, dir: u64) -> bool {
        self.dirs.borrow().contains_key(&dir)
    }

    /// A change of `dir` failed after it may have written: the set may miss
    /// it, so it goes, and the delegation is given back on `dir`'s shard.
    pub fn unsure(&self, dir: u64) {
        if self.dirs.borrow_mut().remove(&dir).is_some() {
            // Backs off here, once: a directory where changes keep failing is
            // not scanned again every three changes, nor asked for again
            // before this Undelegate runs.
            self.back_off(dir);
            crate::shard::forward(self.shard_of(dir), FsRequest::Undelegate { dir, recalled: false });
        }
    }

    pub fn held(&self, dir: u64) -> bool {
        matches!(self.dirs.borrow().get(&dir), Some(Dir::Held(_)))
    }

    /// A lease event named `ino` (a recall, a revocation, the lease found
    /// lost): a directory delegated here is given up on its shard.
    pub fn lease_event(&self, ino: u64) {
        if self.dirs.borrow().contains_key(&ino) {
            crate::shard::forward(self.shard_of(ino), FsRequest::Undelegate { dir: ino, recalled: true });
        }
    }

    /// The write a delegated directory's change went out under was not the
    /// delegation's (refused, asked for again as DIR_MUTATE): its set may
    /// have missed another client's change, so it is dropped.
    pub fn check(&self, state: &FsState, dir: u64) {
        if !self.held(dir) {
            return;
        }
        let still = state.held_leases.borrow().get(&dir).is_some_and(|l| l.mode == MODE_DIR_DELEG && !l.revoked);
        if !still {
            tracing::info!(dir, "directory delegation lost; its names are read again");
            self.dirs.borrow_mut().remove(&dir);
            self.back_off(dir);
        }
    }

    fn back_off(&self, dir: u64) {
        let now = Instant::now();
        let mut b = self.backoff.borrow_mut();
        let next = b.get(&dir).map_or(BACKOFF_FIRST, |(_, d)| *d);
        b.insert(dir, (now + next, (next * 2).min(BACKOFF_MAX)));
        if b.len() > 4096 {
            b.retain(|_, (until, _)| now < *until);
        }
    }
}

fn set(names: &mut BTreeMap<Vec<u8>, DirentValue>, name: Vec<u8>, value: Option<DirentValue>) {
    match value {
        Some(v) => names.insert(name, v),
        None => names.remove(&name),
    };
}

/// `FsRequest::Delegate`: ask for `dir`'s delegation and read its names,
/// on `dir`'s shard, once the other shards ran what they had (`ready`).
pub async fn delegate(state: &mut FsState, dir: u64, ready: bool, deleg: &Rc<Delegations>) {
    if !matches!(deleg.dirs.borrow().get(&dir), Some(Dir::Asking(_))) {
        return;
    }
    if DELEGATE_TEST_HOLD.compare_exchange(1, 2, Relaxed, Relaxed).is_ok() {
        while DELEGATE_TEST_HOLD.load(Relaxed) == 2 {
            compio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    let held = if ready { take(state, dir).await } else { Ok(None) };
    match held {
        // Given up while asked for (a move touching it): the grant goes back.
        Ok(Some(_)) if !matches!(deleg.dirs.borrow().get(&dir), Some(Dir::Asking(_))) => give_back(state, dir).await,
        Ok(Some(mut names)) => {
            // Names changed while asked for, read as stored now (only this
            // mount writes since the grant); until none is left, so the set
            // goes in with nothing pending.
            loop {
                let logged = match deleg.dirs.borrow_mut().get_mut(&dir) {
                    Some(Dir::Asking(log)) => std::mem::take(log),
                    _ => Vec::new(),
                };
                if logged.is_empty() {
                    break;
                }
                for name in logged {
                    // SAFETY: names are stored as the OS-encoded bytes they were made from.
                    let os = unsafe { OsStr::from_encoded_bytes_unchecked(&name) };
                    match dir::entry(state, dir, os).await {
                        Ok(e) => set(&mut names, name, e.and_then(|e| autumn_fs::schema::decode_dirent(&e.raw).ok())),
                        Err(e) => {
                            tracing::debug!(dir, error = %format_args!("{e:#}"), "directory delegation given back: a name not read");
                            deleg.dirs.borrow_mut().remove(&dir);
                            give_back(state, dir).await;
                            deleg.back_off(dir);
                            return;
                        }
                    }
                }
            }
            if !matches!(deleg.dirs.borrow().get(&dir), Some(Dir::Asking(_))) {
                give_back(state, dir).await;
                return;
            }
            let gen = deleg.gens.get() + 1;
            deleg.gens.set(gen);
            deleg.dirs.borrow_mut().insert(dir, Dir::Held(Held { names, used: Instant::now(), gen }));
            tracing::debug!(dir, "directory delegated");
            idle_ticker(dir, gen, deleg.clone());
        }
        Ok(None) => {
            deleg.dirs.borrow_mut().remove(&dir);
            deleg.back_off(dir);
        }
        Err(e) => {
            tracing::debug!(dir, error = %format_args!("{e:#}"), "directory delegation not taken");
            deleg.dirs.borrow_mut().remove(&dir);
            deleg.back_off(dir);
        }
    }
}

/// The delegation and the names, or `None` when not granted or too big.
/// Given back on any failure after the grant.
async fn take(state: &mut FsState, dir: u64) -> Result<Option<BTreeMap<Vec<u8>, DirentValue>>> {
    if !ask(state, dir).await? {
        return Ok(None);
    }
    match dir::all_children(state, dir, MAX_NAMES).await {
        Ok(Some(children)) => Ok(Some(children.into_iter().map(|c| (c.name, DirentValue { child_inode: c.ino, file_type: c.kind })).collect())),
        Ok(None) => {
            give_back(state, dir).await;
            Ok(None)
        }
        Err(e) => {
            give_back(state, dir).await;
            Err(e)
        }
    }
}

/// DIR_DELEG on `dir`, held in `held_leases`; false when refused (another
/// client changing or holding it). Records left to settle are settled first.
async fn ask(state: &mut FsState, dir: u64) -> Result<bool> {
    let want = Want { with_value: true, pending_suffix: vec![key::INTENT_SUFFIX], ..Want::new(ino_lease::name(dir), MODE_DIR_DELEG) };
    for settled in [false, true] {
        let answer = state.client.lease_acquire_waiting(&state.client_id, std::slice::from_ref(&want), Duration::ZERO).await.pop().expect("one answer");
        match answer.map_err(|e| anyhow!("delegation of {dir}: {e}"))? {
            Grant::Granted { version, .. } => {
                // Its own DIR_MUTATE went with the grant.
                dir_lease::forget(state, dir);
                state.held_leases.borrow_mut().insert(
                    dir,
                    FuseLease { writer_refs: 0, reader_refs: 0, mode: MODE_DIR_DELEG, lease_epoch: version, revoked: false },
                );
                return Ok(true);
            }
            Grant::SettleFirst(_) if !settled => dir_lease::settle(state, dir).await?,
            other => {
                tracing::debug!(dir, answer = ?other, "directory delegation refused");
                return Ok(false);
            }
        }
    }
    Ok(false)
}

/// Every shard has run what was queued on it before this call.
async fn barrier(txs: &[UnboundedSender<FsRequest>]) -> Result<()> {
    let mut waits = Vec::new();
    for tx in txs {
        let (done, wait) = futures::channel::oneshot::channel::<()>();
        let reply = Reply::new(move |_: anyhow::Result<()>| {
            let _ = done.send(());
        });
        crate::shard::forward(tx, FsRequest::Barrier { reply });
        waits.push(wait);
    }
    compio::time::timeout(BARRIER_TIMEOUT, futures::future::join_all(waits))
        .await
        .map_err(|_| anyhow!("other shards did not finish their requests in {BARRIER_TIMEOUT:?}"))?;
    Ok(())
}

/// Give `dir`'s delegation back at the partition (nothing is queued).
async fn give_back(state: &mut FsState, dir: u64) {
    let delegated = state.held_leases.borrow().get(&dir).is_some_and(|l| l.mode == MODE_DIR_DELEG);
    if delegated {
        state.held_leases.borrow_mut().remove(&dir);
        if let Err(e) = ino_lease::release(&state.client, &state.client_id, dir).await {
            tracing::warn!(dir, error = %e, "giving a directory delegation back failed; it lapses with the lease TTL");
        }
    }
}

/// `FsRequest::Undelegate`: stop answering for `dir` and give it back (a
/// set already dropped, `unsure`, still gives back its slot). `recalled`
/// backs off: another client wants it, it was lost, or a move touched it.
pub async fn undelegate(state: &mut FsState, dir: u64, recalled: bool, deleg: &Delegations) {
    deleg.dirs.borrow_mut().remove(&dir);
    give_back(state, dir).await;
    if recalled {
        deleg.back_off(dir);
    }
    tracing::debug!(dir, recalled, "directory delegation given back");
}

/// `FsRequest::DelegIdle`: given back once unused for `IDLE`; its backoff
/// starts over.
pub async fn idle(state: &mut FsState, dir: u64, deleg: &Delegations) {
    let unused = matches!(deleg.dirs.borrow().get(&dir), Some(Dir::Held(h)) if h.used.elapsed() >= IDLE);
    if unused {
        undelegate(state, dir, false, deleg).await;
        deleg.backoff.borrow_mut().remove(&dir);
    }
}

/// Asks `dir`'s shard every `IDLE` whether grant `gen` is still used, while
/// it is held.
fn idle_ticker(dir: u64, gen: u64, deleg: Rc<Delegations>) {
    compio::runtime::spawn(async move {
        loop {
            compio::time::sleep(IDLE).await;
            if !matches!(deleg.dirs.borrow().get(&dir), Some(Dir::Held(h)) if h.gen == gen) {
                return;
            }
            crate::shard::forward(deleg.shard_of(dir), FsRequest::DelegIdle { dir });
        }
    })
    .detach();
}
