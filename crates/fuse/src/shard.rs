//! The mount's requests run on `--meta-shards` shards, each one `FsState`
//! with its own serial loop, all on the compio thread.
//!
//! A shard handles one request at a time, as the whole mount used to; what
//! the shards buy is that a request waits only behind its own shard's queue.
//! Every inode belongs to exactly one shard (`ino_shard`) and only that shard
//! ever handles it, so each inode's requests stay in arrival order and its
//! state (cache, write buffer, open and lookup counts) lives in one place.
//! (A file made in a delegated directory is served on the directory's shard
//! until its batch hands it over: `local.rs`.)
//! What several shards touch is either keyed by inode and shared
//! (`FsState::shard`: lease bookkeeping, `unlinked_open`) or the cluster's,
//! changed only by compare-and-set — the same as two mounts sharing a tree.
//!
//! A request naming `parent/name` goes to the shard `name_shard` picks. A
//! CREATE makes an inode that shard owns (`meta::alloc_inode`, or
//! `alloc_inode_for` from a delegated directory's shard), so on
//! a file this mount created, later name lookups land on the owner. Otherwise
//! the shard resolves the name and forwards the part that belongs to the
//! inode (`Peers::owner_of`): the rest of a LOOKUP, an UNLINK, a RENAME onto
//! an existing file, and each inode of shard 0's mount-wide sweeps.
//! Forwarding only enqueues; no shard waits for another.

use std::ffi::OsStr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use futures::channel::mpsc::{unbounded, UnboundedReceiver, UnboundedSender};
use futures::StreamExt;

use autumn_fs::state::{ino_shard, FsState, Reclaim};
use autumn_fs::write;

use crate::bridge::{FsRequest, Reply, SweepWhat};
use crate::dispatch;
use crate::read_pool::ReadPool;

/// The other shards, as one shard sees them.
pub struct Peers {
    pub(crate) me: u64,
    pub(crate) txs: Rc<Vec<UnboundedSender<FsRequest>>>,
    /// The mount's delegated directories (`deleg.rs`).
    pub deleg: Rc<crate::deleg::Delegations>,
}

impl Peers {
    /// This shard's own queue, where a request that must be tried again
    /// later comes back (`dispatch::set_lk`).
    pub fn own_queue(&self) -> &UnboundedSender<FsRequest> {
        &self.txs[self.me as usize]
    }

    /// The queue of the shard owning `ino`, unless that is this one.
    pub fn owner_of(&self, ino: u64) -> Option<&UnboundedSender<FsRequest>> {
        let owner = ino_shard(ino, self.txs.len() as u64);
        (owner != self.me).then(|| &self.txs[owner as usize])
    }
}

/// Enqueue `req` on another shard. A shard that has stopped hands it back,
/// and dropping it answers its reply, if it has one, with EIO.
pub fn forward(to: &UnboundedSender<FsRequest>, req: FsRequest) {
    if to.unbounded_send(req).is_err() {
        tracing::warn!("request for a stopped shard dropped");
    }
}

/// The shard for a request naming `name` in `parent`.
pub fn name_shard(parent: u64, name: &OsStr, shards: u64) -> u64 {
    // FNV-1a: stable across runs and cheap; spreads one directory's names.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in parent.to_le_bytes().iter().chain(name.as_encoded_bytes()) {
        h = (h ^ *b as u64).wrapping_mul(0x0100_0000_01b3);
    }
    h % shards.max(1)
}

/// Which shard a request from the kernel goes to; `None` for every shard.
pub fn route(req: &FsRequest, shards: u64) -> Option<u64> {
    use FsRequest::*;
    Some(match req {
        Destroy => return None,
        Init { .. } | Statfs { .. } => 0,
        Lookup { parent, name, .. }
        | Create { parent, name, .. }
        | Mkdir { parent, name, .. }
        | Symlink { parent, name, .. }
        | Unlink { parent, name, .. }
        | Rmdir { parent, name, .. } => name_shard(*parent, name, shards),
        Rename { new_parent, new_name, .. } => name_shard(*new_parent, new_name, shards),
        UnlinkOwned { entry, .. } => ino_shard(entry.ino, shards),
        RenameOwned { target, .. } => ino_shard(*target, shards),
        Delegate { dir, .. } | Undelegate { dir, .. } | DelegIdle { dir } | DelegCommit { dir, .. } | BatchDone { dir } => ino_shard(*dir, shards),
        Adopt { ino, .. } => ino_shard(*ino, shards),
        // Sent to a chosen shard, never routed.
        Barrier { .. } => 0,
        Forget { ino, .. }
        | GetAttr { ino, .. }
        | SetAttr { ino, .. }
        | Readdir { ino, .. }
        | Link { ino, .. }
        | Readlink { ino, .. }
        | Open { ino, .. }
        | Read { ino, .. }
        | Write { ino, .. }
        | Flush { ino, .. }
        | SetLk { ino, .. }
        | RegainLk { ino }
        | Release { ino, .. }
        | Fsync { ino, .. }
        | FsyncDir { ino, .. }
        | LookupInode { ino, .. }
        | Sweep { ino, .. } => ino_shard(*ino, shards),
    })
}

/// The running shards.
pub struct Shards {
    txs: Rc<Vec<UnboundedSender<FsRequest>>>,
    done: Vec<compio::runtime::JoinHandle<()>>,
    deleg: Rc<crate::deleg::Delegations>,
}

impl Shards {
    /// `shards` shards over `base`'s session. `base` itself serves nothing;
    /// the lease tasks and the invalidator are set up on it beforehand.
    pub fn spawn(base: &FsState, shards: u64, pool: Option<Rc<ReadPool>>, sync_every: Duration) -> Self {
        let shards = shards.max(1);
        let (txs, rxs): (Vec<_>, Vec<_>) = (0..shards).map(|_| unbounded()).unzip();
        let txs = Rc::new(txs);
        let deleg = crate::deleg::Delegations::new(txs.clone(), base.client.clone(), base.client_id.clone());
        // An unlinked inode's data is removed after the UNLINK is answered,
        // on its owner.
        let reclaim_on_owner = |to: Rc<Vec<UnboundedSender<FsRequest>>>| -> Box<dyn Fn(Reclaim)> {
            Box::new(move |r| match r {
                Reclaim::Inode(ino) => forward(&to[ino_shard(ino, shards) as usize], FsRequest::Sweep { ino, what: SweepWhat::UnlinkTombstone }),
                // Only S3 multipart makes these; the mount never does.
                Reclaim::Upload(id) => tracing::warn!(id, "an upload reclaim on a mount; nothing here runs it"),
            })
        };
        // A lock lease the heartbeat finds lost is asked for again on its
        // inode's shard (`FsState::regain_on_owner`).
        let to = txs.clone();
        *base.regain_on_owner.borrow_mut() =
            Some(Box::new(move |ino| forward(&to[ino_shard(ino, shards) as usize], FsRequest::RegainLk { ino })));
        // Each shard's delegated directories' batches are written with a
        // state of their own, off the shard's request loop.
        let committers = (0..shards)
            .map(|me| {
                let mut c = base.shard(me, shards);
                c.reclaim_later = Some(reclaim_on_owner(txs.clone()));
                Rc::new(futures::lock::Mutex::new(c))
            })
            .collect();
        deleg.set_committers(committers);
        let done = rxs
            .into_iter()
            .enumerate()
            .map(|(me, rx)| {
                let mut state = base.shard(me as u64, shards);
                state.reclaim_later = Some(reclaim_on_owner(txs.clone()));
                let peers = Peers { me: me as u64, txs: txs.clone(), deleg: deleg.clone() };
                compio::runtime::spawn(run(state, rx, pool.clone(), peers, sync_every))
            })
            .collect();
        Self { txs, done, deleg }
    }

    /// The mount's delegated directories: the lease tasks tell it of
    /// recalls and losses (`Delegations::lease_event`).
    pub fn delegations(&self) -> Rc<crate::deleg::Delegations> {
        self.deleg.clone()
    }

    /// Route a request from the kernel. Destroy goes to every shard.
    pub fn send(&self, req: FsRequest) {
        if let Some(hb) = self.deleg.held_back(&req) {
            self.deleg.hold_back(hb, req);
            return;
        }
        match route(&req, self.txs.len() as u64) {
            // A delegated directory's name requests go to its shard.
            Some(_) => self.deleg.deliver(req),
            None => {
                for tx in self.txs.iter() {
                    // A stopped shard has nothing left to flush.
                    if tx.unbounded_send(FsRequest::Destroy).is_err() {
                        tracing::info!("Destroy: shard already stopped");
                    }
                }
            }
        }
    }

    /// Wait for every shard to stop (after a Destroy).
    pub async fn join(self) {
        for h in self.done {
            if let Err(e) = h.await {
                tracing::error!(error = ?e, "shard task panicked");
            }
        }
    }
}

async fn run(
    mut state: FsState,
    mut rx: UnboundedReceiver<FsRequest>,
    pool: Option<Rc<ReadPool>>,
    peers: Peers,
    sync_every: Duration,
) {
    let mut last_sync = Instant::now();
    let mut behind = WriteBehind::default();
    let delay = Duration::from_millis(crate::params().write_behind_delay_ms.get());
    loop {
        let now = Instant::now();
        let sync_at = last_sync + sync_every;
        let wake = behind.since.map_or(sync_at, |t| sync_at.min(t + delay));
        let remaining = wake.saturating_duration_since(now);
        if remaining.is_zero() {
            if behind.since.is_some_and(|t| now >= t + delay) {
                behind.write_out(&mut state, pool.as_deref(), &peers).await;
            }
            if now >= sync_at {
                behind.write_out(&mut state, pool.as_deref(), &peers).await;
                periodic_sync(&mut state, &peers).await;
                last_sync = Instant::now();
            }
            continue;
        }
        match compio::time::timeout(remaining, rx.next()).await {
            Ok(Some(req)) => {
                let Some(req) = behind.take(&mut state, req) else {
                    if behind.full() {
                        behind.write_out(&mut state, pool.as_deref(), &peers).await;
                    }
                    continue;
                };
                // Anything else that names a waiting file, and Destroy, sees
                // it written first.
                if matches!(req, FsRequest::Destroy) || request_ino(&req).is_some_and(|i| behind.holds(i)) {
                    behind.write_out(&mut state, pool.as_deref(), &peers).await;
                }
                test_stall::wait(&req).await;
                if !dispatch::handle_request_in(&mut state, req, pool.as_deref(), Some(&peers)).await {
                    return;
                }
            }
            Ok(None) => return,
            Err(_) => {}
        }
    }
}

/// Closed files of one shard waiting to be written (`--write-behind`): their
/// FLUSH and RELEASE are answered at once, and the shard writes them out
/// together (`write::flush_many`), then runs each RELEASE (lease release,
/// last-close reclaim). The write lease stays held until then, so no other
/// writer gets the file in between; fsync, and any other request naming a
/// waiting file, writes the batch out first.
#[derive(Default)]
struct WriteBehind {
    inos: Vec<u64>,
    releases: Vec<FsRequest>,
    bytes: u64,
    since: Option<Instant>,
}

impl WriteBehind {
    fn holds(&self, ino: u64) -> bool {
        self.inos.contains(&ino)
    }

    fn full(&self) -> bool {
        let p = crate::params();
        self.inos.len() >= p.write_behind_files.get() || self.bytes >= p.write_behind_bytes.get()
    }

    /// Answer `req` now and keep its work for the batch, or hand it back.
    fn take(&mut self, state: &mut FsState, req: FsRequest) -> Option<FsRequest> {
        if !crate::params().write_behind.get() {
            return Some(req);
        }
        match req {
            FsRequest::Flush { ino, reply } if self.holds(ino) || self.admit(state, ino) => {
                let _ = reply.send(Ok(()));
                None
            }
            FsRequest::Release { ino, flags, flush, reply } if self.holds(ino) => {
                let _ = reply.send(Ok(()));
                // Its answer went to the kernel already; an error is logged.
                let reply = Reply::new(move |r: anyhow::Result<()>| {
                    if let Err(e) = r {
                        tracing::warn!(ino, error = %format_args!("{e:#}"), "write-behind release failed");
                    }
                });
                self.releases.push(FsRequest::Release { ino, flags, flush, reply });
                None
            }
            req => Some(req),
        }
    }

    /// Queue `ino` if its close may be answered before its data is written:
    /// buffered or dirty state, under a live write lease, with nothing in
    /// flight and no error to report.
    fn admit(&mut self, state: &FsState, ino: u64) -> bool {
        let Some(is) = state.inodes.get(&ino) else { return false };
        let pending = is.write_buf.as_ref().map_or(0, |wb| wb.len);
        let writer = state.held_leases.borrow().get(&ino).is_some_and(|l| {
            !l.revoked && l.writer_refs > 0 && l.mode == autumn_rpc::lease_rpc::MODE_WRITE
        });
        if !writer || is.flush_error.is_some() || !is.pending_flushes.is_empty() || (pending == 0 && !is.dirty) {
            return false;
        }
        self.inos.push(ino);
        self.bytes += pending as u64;
        self.since.get_or_insert_with(Instant::now);
        true
    }

    async fn write_out(&mut self, state: &mut FsState, pool: Option<&ReadPool>, peers: &Peers) {
        if self.inos.is_empty() {
            return;
        }
        let inos = std::mem::take(&mut self.inos);
        let releases = std::mem::take(&mut self.releases);
        (self.bytes, self.since) = (0, None);
        for (ino, r) in write::flush_many(state, &inos).await {
            if let Err(e) = r {
                // Sticks to the inode: the next fsync reports it.
                tracing::warn!(ino, error = %format_args!("{e:#}"), "write-behind flush failed");
            }
        }
        for req in releases {
            dispatch::handle_request_in(state, req, pool, Some(peers)).await;
        }
    }
}

/// The inode a request names, if it names one.
fn request_ino(req: &FsRequest) -> Option<u64> {
    use FsRequest::*;
    match req {
        Forget { ino, .. }
        | GetAttr { ino, .. }
        | SetAttr { ino, .. }
        | Readdir { ino, .. }
        | Link { ino, .. }
        | Readlink { ino, .. }
        | Open { ino, .. }
        | Read { ino, .. }
        | Write { ino, .. }
        | Flush { ino, .. }
        | Release { ino, .. }
        | Fsync { ino, .. }
        | LookupInode { ino, .. }
        | Sweep { ino, .. } => Some(*ino),
        UnlinkOwned { entry, .. } => Some(entry.ino),
        RenameOwned { target, .. } => Some(*target),
        _ => None,
    }
}

/// Flush this shard's dirty inodes; shard 0 also runs the mount-wide sweeps.
/// A swept inode another shard owns is reclaimed there: the sweep checks the
/// inode is not open here, then reclaims under an EXCLUSIVE lease this
/// mount's own Open would not conflict with, so no request of that inode may
/// run in between.
async fn periodic_sync(state: &mut FsState, peers: &Peers) {
    if peers.me == 0 {
        // Unreachable inodes whose data waited for another client to let go.
        // Cheap when there are none: one empty range scan.
        match autumn_fs::extent::unlink_tombstones(state).await {
            Ok(inos) => sweep(state, peers, inos, SweepWhat::UnlinkTombstone).await,
            Err(e) => tracing::warn!(error = %e, "periodic sync: tombstone sweep failed"),
        }
        match autumn_fs::segment::garbage_page(state).await {
            Ok(inos) => sweep(state, peers, inos, SweepWhat::SegmentGarbage).await,
            Err(e) => tracing::warn!(error = %e, "periodic sync: segment garbage sweep failed"),
        }
    }
    crate::local::sync_open_files(state, peers);
    let dirty: Vec<u64> = state.dirty_inodes.iter().copied().collect();
    if dirty.is_empty() {
        return;
    }
    tracing::debug!(count = dirty.len(), "periodic sync: flushing dirty inodes");
    for ino in &dirty {
        // Best-effort: this only logs. Consuming the sticky record here would
        // let the application's next fsync answer success over a hole.
        if let Err(e) = write::flush_inode(state, *ino, write::FlushReport::BestEffort).await {
            tracing::warn!(ino, error = %e, "periodic sync: flush failed");
        }
    }
}

async fn sweep(state: &mut FsState, peers: &Peers, inos: Vec<u64>, what: SweepWhat) {
    for ino in inos {
        match peers.owner_of(ino) {
            Some(owner) => forward(owner, FsRequest::Sweep { ino, what }),
            None => {
                sweep_one(state, ino, what).await;
            }
        }
    }
}

/// One inode of a mount-wide sweep, on its owner.
pub async fn sweep_one(state: &mut FsState, ino: u64, what: SweepWhat) -> bool {
    match what {
        SweepWhat::UnlinkTombstone => autumn_fs::extent::sweep_unlink_tombstone(state, ino).await,
        SweepWhat::SegmentGarbage => autumn_fs::segment::sweep_garbage_of(state, ino).await,
    }
}

/// Test failpoint: a shard holds a request for inode `STALL_INO` until the
/// test clears it, standing in for one that waits on the cluster.
#[doc(hidden)]
pub mod test_stall {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

    use crate::bridge::FsRequest;

    pub static STALL_INO: AtomicU64 = AtomicU64::new(0);

    pub(super) async fn wait(req: &FsRequest) {
        let ino = match req {
            FsRequest::GetAttr { ino, .. } => *ino,
            _ => return,
        };
        while ino != 0 && STALL_INO.load(Relaxed) == ino {
            compio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
}
