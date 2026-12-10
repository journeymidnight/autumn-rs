//! Directory delegation (`--dir-delegation`, on by default). A directory
//! this mount keeps changing is delegated to it (the partition's DIR_DELEG):
//! its names are read once into a set on the directory's own shard, every
//! name request for it is routed there, and LOOKUP and READDIR are answered
//! from the set. Creates, unlinks and renames of files are answered locally
//! and written in batches (`local.rs`); other changes are written as they
//! come (under the delegation, which admits this mount's writes) and keep
//! the set up to date. Another client changing the directory recalls the
//! delegation; the mount writes what waits, gives it back and backs off.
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
    /// The names changed locally since the last batch, with their value
    /// before it (`local.rs`).
    before: BTreeMap<Vec<u8>, Option<DirentValue>>,
    /// Batches written under this grant.
    batches: u64,
    /// Files not written yet and their bytes (`local.rs`).
    files: usize,
    bytes: usize,
    /// The next batch takes the files open for writing too: the periodic
    /// sync met a batch in flight (`local::sync_open_files`).
    take_open: bool,
}

/// A file made in a delegated directory and not written yet: all of it is
/// here until its batch (`local.rs`).
pub(crate) struct Local {
    pub dir: u64,
    pub meta: autumn_fs::schema::InodeMeta,
    pub data: Vec<u8>,
    /// Open fds by role, as `FuseLease` counts them.
    pub writers: u32,
    pub readers: u32,
    /// In a batch being written: its bytes as sent (reads answered from
    /// them), and attribute changes made meanwhile, set on the stored inode
    /// after the batch (`local::Patch`).
    pub flying: Option<bytes::Bytes>,
    pub patch: crate::local::Patch,
}

/// What a request waits for (`Delegations::held_back`).
pub struct HoldBack {
    give_up: Vec<u64>,
    write: Vec<u64>,
}

impl HoldBack {
    pub(crate) fn writing(dirs: Vec<u64>) -> Self {
        Self { give_up: Vec::new(), write: dirs }
    }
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
    /// Files not written yet, by inode.
    pub(crate) local: RefCell<HashMap<u64, Local>>,
    /// A commit is already asked for, by directory.
    pub(crate) commit_asked: RefCell<std::collections::HashSet<u64>>,
    /// New directories whose delegation was recalled before they were
    /// written (`lease_event`).
    pub(crate) recalled_new: RefCell<std::collections::HashSet<u64>>,
    /// Files made here and lost with their directory's delegation: their
    /// fds answer EIO until the kernel forgets them.
    pub(crate) lost_files: RefCell<std::collections::HashSet<u64>>,
    /// Directories that lost changes: their next fsync answers EIO.
    pub(crate) fsync_failed: RefCell<std::collections::HashSet<u64>>,
    /// The kernel's caches, dropped for what a lost delegation answered.
    kernel: RefCell<Option<(autumn_fs::lease_tasks::InodeInvalidator, crate::inval::EntryInvalidator)>>,
    /// For the heartbeat that holds a recall off while a batch is written.
    client: Rc<autumn_client::ClusterClient>,
    holder: Rc<autumn_client::lease::LeaseHolder>,
    /// Recalled directories whose "flushing" heartbeats are being sent.
    flushing: RefCell<std::collections::HashSet<u64>>,
    /// Batches being written, by directory (one at a time each).
    pub(crate) flights: RefCell<HashMap<u64, Rc<crate::local::Flight>>>,
    /// Each shard's state for writing its directories' batches off its
    /// request loop (`local::start_batch`).
    committers: RefCell<Vec<Rc<futures::lock::Mutex<FsState>>>>,
}

/// Name changes answered locally and lost with their delegation (tests;
/// the daemon has no metrics endpoint, the error log carries each loss).
pub static LOST_TOTAL: AtomicU64 = AtomicU64::new(0);

/// "Flushing" heartbeats of a recalled directory: every 2 s, at most 10
/// (the partition holds a deposition off up to 20 s from the recall).
const FLUSHING_EVERY: Duration = Duration::from_secs(2);
const FLUSHING_ROUNDS: u32 = 10;

impl Delegations {
    pub fn new(txs: Rc<Vec<UnboundedSender<FsRequest>>>, client: Rc<autumn_client::ClusterClient>, holder: Rc<autumn_client::lease::LeaseHolder>) -> Rc<Self> {
        Rc::new(Self {
            txs,
            dirs: RefCell::default(),
            recent: RefCell::default(),
            backoff: RefCell::default(),
            gens: Default::default(),
            local: RefCell::default(),
            commit_asked: RefCell::default(),
            recalled_new: RefCell::default(),
            lost_files: RefCell::default(),
            fsync_failed: RefCell::default(),
            kernel: RefCell::default(),
            client,
            holder,
            flushing: RefCell::default(),
            flights: RefCell::default(),
            committers: RefCell::default(),
        })
    }

    /// The shards' committer states, by shard.
    pub(crate) fn set_committers(&self, c: Vec<Rc<futures::lock::Mutex<FsState>>>) {
        *self.committers.borrow_mut() = c;
    }

    pub(crate) fn committer_of(&self, dir: u64) -> Rc<futures::lock::Mutex<FsState>> {
        self.committers.borrow()[ino_shard(dir, self.txs.len() as u64) as usize].clone()
    }

    /// The mount's kernel cache invalidators (none in tests that drive the
    /// shards without a kernel).
    pub fn set_kernel(&self, inode: autumn_fs::lease_tasks::InodeInvalidator, entry: crate::inval::EntryInvalidator) {
        *self.kernel.borrow_mut() = Some((inode, entry));
    }

    pub(crate) fn shards(&self) -> u64 {
        self.txs.len() as u64
    }

    pub(crate) fn shard_of(&self, dir: u64) -> &UnboundedSender<FsRequest> {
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

    /// A held directory's name changed locally to `value`: the batch
    /// remembers its value before the first change.
    pub(crate) fn change_local(&self, dir: u64, name: &[u8], value: Option<DirentValue>) -> bool {
        let mut dirs = self.dirs.borrow_mut();
        let Some(Dir::Held(h)) = dirs.get_mut(&dir) else { return false };
        h.used = Instant::now();
        let old = h.names.get(name).copied();
        h.before.entry(name.to_vec()).or_insert(old);
        set(&mut h.names, name.to_vec(), value);
        true
    }

    /// The pending batch of `dir`: its names whose value changed (before,
    /// after) and the next batch number's counter, those taken out of the
    /// batch waiting. `None` when not held.
    /// `later`: files made here still being written, whose name, when it
    /// is the only one holding them and was free before, waits for the next
    /// batch with them (they would get more writes the batch would have to
    /// wait for).
    pub(crate) fn take_batch(&self, dir: u64, later: &std::collections::HashSet<u64>) -> Option<(Vec<(Vec<u8>, Option<DirentValue>, Option<DirentValue>)>, u64)> {
        let mut dirs = self.dirs.borrow_mut();
        let Some(Dir::Held(h)) = dirs.get_mut(&dir) else { return None };
        let before = std::mem::take(&mut h.before);
        let holders = |ino: u64| before.iter().filter(|(n, b)| b.is_some_and(|v| v.child_inode == ino) || h.names.get(*n).is_some_and(|v| v.child_inode == ino)).count();
        let (stay, taken): (Vec<_>, Vec<_>) = before.iter().partition(|(n, b)| {
            b.is_none() && h.names.get(*n).is_some_and(|v| later.contains(&v.child_inode) && holders(v.child_inode) == 1)
        });
        let names: Vec<_> = taken.into_iter().map(|(n, b)| (n.clone(), *b, h.names.get(n).copied())).filter(|(_, b, a)| a != b).collect();
        h.before = stay.into_iter().map(|(n, b)| (n.clone(), *b)).collect();
        // An empty take writes nothing and takes no number.
        if !names.is_empty() {
            h.batches += 1;
        }
        Some((names, h.batches))
    }

    /// The local files' count and bytes of `dir`, counted again (after a
    /// batch took some).
    pub(crate) fn recount(&self, dir: u64) {
        let (files, bytes) = self.local.borrow().values().filter(|f| f.dir == dir && f.flying.is_none()).fold((0, 0), |(n, b), f| (n + 1, b + f.data.len()));
        if let Some(Dir::Held(h)) = self.dirs.borrow_mut().get_mut(&dir) {
            (h.files, h.bytes) = (files, bytes);
        }
    }

    /// The next batch of `dir` takes its files open for writing.
    pub(crate) fn take_open_next(&self, dir: u64) {
        if let Some(Dir::Held(h)) = self.dirs.borrow_mut().get_mut(&dir) {
            h.take_open = true;
        }
    }

    /// Whether this batch takes the open files (`take_open_next`), cleared.
    pub(crate) fn takes_open(&self, dir: u64) -> bool {
        match self.dirs.borrow_mut().get_mut(&dir) {
            Some(Dir::Held(h)) => std::mem::take(&mut h.take_open),
            _ => false,
        }
    }

    /// Names changed and not written yet.
    pub(crate) fn pending(&self, dir: u64) -> usize {
        match self.dirs.borrow().get(&dir) {
            Some(Dir::Held(h)) => h.before.len(),
            _ => 0,
        }
    }

    /// Changes of `dir` not in the store yet: pending, or in a batch being
    /// written.
    pub(crate) fn unwritten(&self, dir: u64) -> bool {
        self.flights.borrow().contains_key(&dir) || matches!(self.dirs.borrow().get(&dir), Some(Dir::Held(h)) if !h.before.is_empty())
    }

    /// Files not written yet in `dir`, and their bytes.
    pub(crate) fn waiting(&self, dir: u64) -> (usize, usize) {
        match self.dirs.borrow().get(&dir) {
            Some(Dir::Held(h)) => (h.files, h.bytes),
            _ => (0, 0),
        }
    }

    /// A local file of `dir` came, went or changed size.
    pub(crate) fn account(&self, dir: u64, files: isize, bytes: isize) {
        if let Some(Dir::Held(h)) = self.dirs.borrow_mut().get_mut(&dir) {
            h.files = h.files.saturating_add_signed(files);
            h.bytes = h.bytes.saturating_add_signed(bytes);
        }
    }

    /// Held directories with changes not in the store yet.
    fn pending_dirs(&self) -> Vec<u64> {
        let flights = self.flights.borrow();
        self.dirs.borrow().iter().filter(|(d, s)| flights.contains_key(d) || matches!(s, Dir::Held(h) if !h.before.is_empty())).map(|(d, _)| *d).collect()
    }

    /// Stops answering for `dir`: its set, and its files not written yet
    /// (lost; the kernel's later requests for them go the stored way and
    /// find nothing). Whether it was asked for or held.
    pub(crate) fn drop_dir(&self, dir: u64) -> bool {
        // Names whose value moved (one made and removed again lost nothing).
        let lost_names: Vec<Vec<u8>> = match self.dirs.borrow().get(&dir) {
            Some(Dir::Held(h)) => {
                // A batch being written counts from its before (as
                // `restore_batch`): whether it lands is not known yet.
                let mut before = h.before.clone();
                if let Some(f) = self.flights.borrow().get(&dir) {
                    for (n, b, _) in &f.names {
                        before.insert(n.clone(), *b);
                    }
                }
                before.iter().filter(|(n, b)| h.names.get(*n) != b.as_ref()).map(|(n, _)| n.clone()).collect()
            }
            _ => Vec::new(),
        };
        let lost_files: Vec<u64> = self.local.borrow().iter().filter(|(_, f)| f.dir == dir).map(|(ino, _)| *ino).collect();
        if !lost_names.is_empty() || !lost_files.is_empty() {
            self.lost(dir, lost_names, &lost_files);
        }
        let was = self.dirs.borrow_mut().remove(&dir).is_some();
        self.commit_asked.borrow_mut().remove(&dir);
        let mut local = self.local.borrow_mut();
        let before = local.len();
        let mut recalled = self.recalled_new.borrow_mut();
        local.retain(|ino, f| {
            let keep = f.dir != dir;
            if !keep {
                recalled.remove(ino);
            }
            keep
        });
        if local.len() < before {
            tracing::warn!(dir, files = before - local.len(), "files of a directory no longer delegated were never written");
        }
        was
    }

    /// Changes of `dir` answered here and never written (the delegation
    /// taken away, a batch refused), seen as a writeback error is on Linux:
    /// the new files' fds answer EIO, the directory's next fsync answers
    /// EIO once, and the kernel's entries of the names and the directory's
    /// attributes are dropped, so a name made here goes and one removed or
    /// replaced here comes back.
    fn lost(&self, dir: u64, names: Vec<Vec<u8>>, files: &[u64]) {
        tracing::error!(dir, names = names.len(), files = files.len(), "a delegated directory's changes were lost with its delegation");
        LOST_TOTAL.fetch_add(names.len() as u64, Relaxed);
        self.lost_files.borrow_mut().extend(files.iter().copied());
        self.fsync_failed.borrow_mut().insert(dir);
        if let Some((inode, entry)) = self.kernel.borrow().as_ref() {
            for name in names {
                // SAFETY: names are stored as the OS-encoded bytes they were made from.
                entry(dir, unsafe { OsString::from_encoded_bytes_unchecked(name) });
            }
            inode(dir);
            // Their pages and attributes too, or a read or a stat is
            // answered from the kernel's cache.
            for ino in files {
                inode(*ino);
            }
        }
    }

    /// Names a batch took and failed to write, waiting again (with their
    /// values before), so the loss that follows reports them.
    pub(crate) fn restore_batch(&self, dir: u64, names: &[(Vec<u8>, Option<DirentValue>, Option<DirentValue>)]) {
        if let Some(Dir::Held(h)) = self.dirs.borrow_mut().get_mut(&dir) {
            // The failed batch is the last one written: its before is the
            // stored value, whatever changed the name since.
            for (name, before, _) in names {
                h.before.insert(name.clone(), *before);
            }
        }
    }

    /// Held, checked against its slot first.
    pub(crate) fn holds(&self, state: &FsState, dir: u64) -> bool {
        self.check(state, dir);
        self.held(dir)
    }

    /// A request from the kernel that needs batches written on other shards
    /// first (a shard never waits for another): which, and which
    /// delegations it gives up. Its directories are locked by the kernel
    /// meanwhile, so nothing new is changed in them; a batch being written
    /// counts, and what is held back is queued behind it.
    /// - a link into a directory with changes waiting: that batch;
    /// - a move across directories: the delegations of both (their sets
    ///   live on other shards), and every batch waiting;
    /// - an rmdir, a rename not answered locally: every batch waiting (the
    ///   directory removed or replaced may have names not written yet,
    ///   and nothing here says which one it is).
    pub fn held_back(&self, req: &FsRequest) -> Option<HoldBack> {
        if !crate::params().dir_delegation.get() || self.dirs.borrow().is_empty() {
            return None;
        }
        use FsRequest::*;
        let hb = match req {
            Link { parent, .. } if self.unwritten(*parent) => HoldBack { give_up: Vec::new(), write: vec![*parent] },
            Rename { old_parent, new_parent, .. } if old_parent != new_parent => {
                let give_up: Vec<u64> = [*old_parent, *new_parent].into_iter().filter(|d| self.is_on(*d)).collect();
                let write = self.pending_dirs().into_iter().filter(|d| !give_up.contains(d)).collect();
                HoldBack { give_up, write }
            }
            Rename { new_parent, .. } if !self.held(*new_parent) => HoldBack { give_up: Vec::new(), write: self.pending_dirs() },
            Rmdir { .. } => HoldBack { give_up: Vec::new(), write: self.pending_dirs() },
            _ => return None,
        };
        (!hb.give_up.is_empty() || !hb.write.is_empty()).then_some(hb)
    }

    /// Runs `hb` on the directories' shards, off every shard, then delivers
    /// `req`; dropped (EIO) if those shards do not answer in time.
    pub fn hold_back(self: &Rc<Self>, hb: HoldBack, req: FsRequest) {
        let deleg = self.clone();
        compio::runtime::spawn(async move {
            let mut on = Vec::new();
            for (dir, give_up) in hb.give_up.iter().map(|d| (*d, true)).chain(hb.write.iter().map(|d| (*d, false))) {
                let to = deleg.shard_of(dir).clone();
                if give_up {
                    deleg.back_off(dir);
                    crate::shard::forward(&to, FsRequest::Undelegate { dir, recalled: true });
                } else {
                    // Written before the barrier behind it is answered.
                    crate::shard::forward(&to, FsRequest::DelegCommit { dir, wait: true });
                }
                on.push(to);
            }
            match barrier(&on).await {
                Ok(()) => deleg.deliver(req),
                Err(e) => tracing::warn!(error = %e, "a request waiting for delegated batches is answered EIO"),
            }
        })
        .detach();
    }

    /// Sends a request from the kernel to its shard.
    pub fn deliver(&self, req: FsRequest) {
        let n = self.txs.len() as u64;
        let k = match self.served_on(&req) {
            Some(k) => k,
            None => match self.route(&req) {
                Some(dir) => ino_shard(dir, n),
                None => crate::shard::route(&req, n).expect("a routed request"),
            },
        };
        crate::shard::forward(&self.txs[k as usize], req);
    }

    /// The shard that serves a request about a delegated directory or about
    /// something not written yet: a file or directory made here is served on
    /// its directory's shard (so is a request inside a directory made here),
    /// a name of a held directory on that directory's. `None`: routed by
    /// `route` (a directory asked for) or as without delegation.
    pub fn served_on(&self, req: &FsRequest) -> Option<u64> {
        if self.dirs.borrow().is_empty() && self.local.borrow().is_empty() {
            return None;
        }
        let n = self.txs.len() as u64;
        let local = self.local.borrow();
        let made_in = |ino: u64| local.get(&ino).map(|f| ino_shard(f.dir, n));
        // Inside a directory made here before a file made here: a link of a
        // new file into a new directory writes the directory's parent's
        // batch first, on that parent's shard, and comes back for its own.
        if let Some(at) = self.local_parent_in(req, &local).and_then(made_in) {
            return Some(at);
        }
        if let Some(at) = crate::local::file_ino(req).and_then(made_in) {
            return Some(at);
        }
        // A directory asked for is routed by `route` (its changes logged
        // in order, the shards' earlier requests waited for); a mkdir it
        // sends on to the name's shard must stay there.
        let dir = name_parent(req)?;
        self.held(dir).then(|| ino_shard(dir, n))
    }

    /// The held directory a request is answered for here: a name of it, its
    /// listing or fsync, a file or directory made in it (or a request inside
    /// one made there).
    pub(crate) fn governing_held(&self, req: &FsRequest) -> Option<u64> {
        use FsRequest::*;
        let dir = match req {
            Readdir { ino, .. } | FsyncDir { ino, .. } => Some(*ino),
            _ => name_parent(req),
        };
        if let Some(dir) = dir.filter(|d| self.held(*d)) {
            return Some(dir);
        }
        // In the order `served_on` takes them, so the wait is on the shard
        // the request is served on.
        let local = self.local.borrow();
        let made = self.local_parent_in(req, &local).or_else(|| crate::local::file_ino(req))?;
        local.get(&made).map(|f| f.dir).filter(|d| self.held(*d))
    }

    /// The directory made here and not written yet that `req` works inside.
    pub(crate) fn local_parent(&self, req: &FsRequest) -> Option<u64> {
        let local = self.local.borrow();
        self.local_parent_in(req, &local)
    }

    fn local_parent_in(&self, req: &FsRequest, local: &HashMap<u64, Local>) -> Option<u64> {
        if local.is_empty() {
            return None;
        }
        use FsRequest::*;
        let inside: &[u64] = match req {
            Rename { old_parent, new_parent, .. } => &[*old_parent, *new_parent],
            Readdir { ino, .. } | FsyncDir { ino, .. } => std::slice::from_ref(ino),
            Link { parent, .. } => std::slice::from_ref(parent),
            _ => match name_parent(req) {
                Some(_) => return name_parent(req).filter(|p| local.contains_key(p)),
                None => return None,
            },
        };
        inside.iter().copied().find(|p| local.contains_key(p))
    }

    /// While `dir` is held after a recall: "flushing" heartbeats, which hold
    /// the partition's deposition off (up to its cap) so a batch that takes
    /// longer than the grace is written and not refused. A dead or stuck
    /// holder sends none and is deposed after the grace.
    fn flush_heartbeats(self: &Rc<Self>, dir: u64) {
        if !self.held(dir) || !self.flushing.borrow_mut().insert(dir) {
            return;
        }
        let deleg = self.clone();
        compio::runtime::spawn(async move {
            let name = ino_lease::name(dir);
            for _ in 0..FLUSHING_ROUNDS {
                if !deleg.held(dir) {
                    break;
                }
                for r in deleg.client.lease_heartbeat_flushing(&deleg.holder, std::slice::from_ref(&name), &[true]).await {
                    if let Err(e) = r {
                        tracing::debug!(dir, error = %e, "flushing heartbeat");
                    }
                }
                compio::time::sleep(FLUSHING_EVERY).await;
            }
            deleg.flushing.borrow_mut().remove(&dir);
        })
        .detach();
    }

    /// A directory made here was written and delegated to this mount
    /// (`local.rs`, its slot already in `held_leases`): empty.
    pub(crate) fn born(self: &Rc<Self>, dir: u64) {
        let gen = self.gens.get() + 1;
        self.gens.set(gen);
        let held = Held { names: BTreeMap::new(), used: Instant::now(), gen, before: BTreeMap::new(), batches: 0, files: 0, bytes: 0, take_open: false };
        self.dirs.borrow_mut().insert(dir, Dir::Held(held));
        idle_ticker(dir, gen, self.clone());
    }

    /// Held directories whose shard is `me`.
    pub(crate) fn held_on(&self, me: u64) -> Vec<u64> {
        let n = self.txs.len() as u64;
        self.dirs.borrow().iter().filter(|(d, s)| matches!(s, Dir::Held(_)) && ino_shard(**d, n) == me).map(|(d, _)| *d).collect()
    }

    /// A held directory's name, as the set has it (no slot check, no count).
    pub(crate) fn held_name(&self, dir: u64, name: &OsStr) -> Option<DirentValue> {
        match self.dirs.borrow().get(&dir) {
            Some(Dir::Held(h)) => h.names.get(name.as_encoded_bytes()).copied(),
            _ => None,
        }
    }

    /// Asked for or held.
    pub fn is_on(&self, dir: u64) -> bool {
        self.dirs.borrow().contains_key(&dir)
    }

    /// A change of `dir` failed after it may have written: the set may miss
    /// it, so it goes, and the delegation is given back on `dir`'s shard.
    pub fn unsure(&self, dir: u64) {
        if self.drop_dir(dir) {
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
    pub fn lease_event(self: &Rc<Self>, ino: u64) {
        if self.dirs.borrow().contains_key(&ino) {
            self.flush_heartbeats(ino);
            crate::shard::forward(self.shard_of(ino), FsRequest::Undelegate { dir: ino, recalled: true });
        } else if self.local.borrow().get(&ino).is_some_and(|f| f.meta.mode & autumn_fs::meta::S_IFMT == autumn_fs::meta::S_IFDIR) {
            // A directory made here whose delegation was granted and its
            // batch is still being written: given back instead of taken.
            self.recalled_new.borrow_mut().insert(ino);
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
            self.drop_dir(dir);
            self.back_off(dir);
        }
    }

    pub(crate) fn back_off(&self, dir: u64) {
        let now = Instant::now();
        let mut b = self.backoff.borrow_mut();
        let next = b.get(&dir).map_or(BACKOFF_FIRST, |(_, d)| *d);
        b.insert(dir, (now + next, (next * 2).min(BACKOFF_MAX)));
        if b.len() > 4096 {
            b.retain(|_, (until, _)| now < *until);
        }
    }
}

/// The directory a name request from the kernel names a child of (a move
/// across directories has none).
fn name_parent(req: &FsRequest) -> Option<u64> {
    use FsRequest::*;
    match req {
        Lookup { parent, .. } | Create { parent, .. } | Mkdir { parent, .. } | Symlink { parent, .. } | Unlink { parent, .. } | Rmdir { parent, .. } => {
            Some(*parent)
        }
        Rename { old_parent, new_parent, .. } if old_parent == new_parent => Some(*new_parent),
        _ => None,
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
            deleg.dirs.borrow_mut().insert(dir, Dir::Held(Held { names, used: Instant::now(), gen, before: BTreeMap::new(), batches: 0, files: 0, bytes: 0, take_open: false }));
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
        let asked = Instant::now();
        let answer = state.client.lease_acquire_waiting(&state.client_id, std::slice::from_ref(&want), Duration::ZERO).await.pop().expect("one answer");
        match answer.map_err(|e| anyhow!("delegation of {dir}: {e}"))? {
            Grant::Granted { version, .. } => {
                // Its own DIR_MUTATE went with the grant.
                dir_lease::forget(state, dir);
                state.held_leases.borrow_mut().insert(
                    dir,
                    FuseLease { writer_refs: 0, reader_refs: 0, mode: MODE_DIR_DELEG, lease_epoch: version, revoked: false },
                );
                state.note_seen(dir, asked);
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

/// Every shard in `txs` has run what was queued on it before this call.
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
pub(crate) async fn give_back(state: &mut FsState, dir: u64) {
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
pub async fn undelegate(state: &mut FsState, dir: u64, recalled: bool, deleg: &Rc<Delegations>) {
    // What waits is written first (a recall gives the holder time for it),
    // on the directory's shard only: a give-up on another shard (a removal or
    // a move of it) comes after `held_back` wrote it.
    let own = state.shard_of.map_or(true, |(n, me)| ino_shard(dir, n) == me);
    if own && deleg.held(dir) {
        if let Err(e) = crate::local::write_all(state, deleg, dir).await {
            tracing::warn!(dir, error = %format_args!("{e:#}"), "the batch before giving a delegation back failed");
        }
    }
    deleg.drop_dir(dir);
    // Before the release's wait, so no change asks for it again meanwhile.
    if recalled {
        deleg.back_off(dir);
    }
    give_back(state, dir).await;
    tracing::debug!(dir, recalled, "directory delegation given back");
}

/// `FsRequest::DelegIdle`: given back once unused for `IDLE`; its backoff
/// starts over.
pub async fn idle(state: &mut FsState, dir: u64, deleg: &Rc<Delegations>) {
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
