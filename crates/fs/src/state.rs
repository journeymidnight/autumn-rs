//! Filesystem state owned by the compio thread.
//!
//! Contains ClusterClient, inode cache, dirty tracking, and KV helper methods.

use autumn_client::WriteOptions;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use anyhow::{anyhow, Context, Result};

use crate::ino_lease::LeaseHolder;
use autumn_client::ClusterClient;

use crate::schema::{InodeState, ROOT_INO};

/// Reclamation a caller hands to a background reclaimer instead of doing it
/// inline (`FsState::reclaim_later`). Each one names durable state that
/// already says what to reclaim — a tombstone, a terminal upload record — so
/// a hand-off that is lost only delays the work until the next sweep.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Reclaim {
    /// A tombstoned unreachable inode (`extent::reclaim_unreachable`).
    Inode(u64),
    /// An aborted or completed multipart upload (`multipart::cleanup`).
    Upload(u64),
}

/// Per-inode lease bookkeeping on the fuse mount side.
/// The `apply_invalidation` / `cache_is_stale` helpers operate on this
/// shape (a writer-XOR-readers lease keyed per inode).
///
/// **Refcounts are per ROLE, because one process legitimately holds a write
/// fd and a read fd on the same file at the same time.** ffmpeg's MP4
/// faststart does exactly that: it keeps the write handle open and reopens the
/// file `O_RDONLY` to move the moov atom. With a single `mode` slot the second
/// open was refused with EBUSY, so every ComfyUI SaveVideo failed. The manager
/// always allowed it — `acquire(READ)` inserts a reader regardless of who holds
/// the writer, and only a DIFFERENT client's writer conflicts — so the refusal
/// was purely this mount's bookkeeping.
#[derive(Clone, Debug)]
pub struct FuseLease {
    /// Open fds on this mount in each role: `O_WRONLY`/`O_RDWR` are writers,
    /// `O_RDONLY` readers. `Release` decrements the role the fd was opened
    /// with; the manager is told only when a ROLE empties (writer→reader
    /// downgrade) or the inode goes fully unopened (release).
    pub writer_refs: u32,
    pub reader_refs: u32,
    /// The strongest lease this mount still HOLDS AT ITS PARTITION. It is not a
    /// restatement of the refcounts: it stays `LEASE_MODE_WRITE` after the last
    /// write fd closes if the write lease was deliberately kept (a failed
    /// last-writer flush), and it drops to `LEASE_MODE_READ` the moment the
    /// writer slot is actually handed back. `write_lease_for` stamps the
    /// fencing epoch off THIS field, so it must never claim a lease its
    /// partition has taken away.
    pub mode: u8,
    /// The lease's fencing epoch — the version its grant returned (the
    /// lease wire keeps the name `version`; every client-side cache + stamp
    /// uses `lease_epoch`: here, `InoLease`, `WriteLease`).
    pub lease_epoch: u64,
    /// Sticky flag set when the invalidation poll observes
    /// `LeaseRevoked` for this ino. The entry is intentionally KEPT in the map (not
    /// removed) so:
    ///   - `Write` can fast-fail with EIO on a revoked lease (the
    ///     stale fd's bytes must not reach the new writer's view —
    ///     this is the client-side half of lease write fencing).
    ///   - `Release` can recognise that a flush is required even
    ///     when the kernel passed `flush=false` AND other fds are still
    ///     open, because the lease is gone server-side and the dirty
    ///     buffer would otherwise be silently dropped on the last
    ///     release (no entry, no `release_now_pred`, no flush).
    /// Cleared on the next successful acquire for the same
    /// ino (Open path drops the revoked entry and re-acquires).
    pub revoked: bool,
}

impl FuseLease {
    /// Open fds in both roles. Zero means the inode is fully closed on this
    /// mount and the lease can go.
    pub fn total_refs(&self) -> u32 {
        self.writer_refs.saturating_add(self.reader_refs)
    }

    /// Count one more open fd in `role` (`LEASE_MODE_WRITE` / `LEASE_MODE_READ`).
    pub fn add_ref(&mut self, role: u8) {
        if role == autumn_rpc::lease_rpc::MODE_WRITE {
            self.writer_refs = self.writer_refs.saturating_add(1);
        } else {
            self.reader_refs = self.reader_refs.saturating_add(1);
        }
    }

    /// Drop one open fd in `role`.
    pub fn drop_ref(&mut self, role: u8) {
        if role == autumn_rpc::lease_rpc::MODE_WRITE {
            self.writer_refs = self.writer_refs.saturating_sub(1);
        } else {
            self.reader_refs = self.reader_refs.saturating_sub(1);
        }
    }
}

/// Central filesystem state, lives on the compio thread (single-threaded, no locks).
pub struct FsState {
    /// `Rc` so the spawned `read::execute` task can hold a clone and call
    /// `get_many_into` without an `&FsState` reference.
    pub client: Rc<ClusterClient>,
    pub inodes: HashMap<u64, InodeState>,
    pub dirty_inodes: HashSet<u64>,
    pub next_inode: u64,
    pub inode_batch_end: u64,
    /// FUSE lookup refcounts (separate from open_count).
    pub lookup_count: HashMap<u64, u64>,
    /// Inodes this session has seen to be directories when adding a name
    /// under them. A type never changes and an inode number is never
    /// reused (the manager's persistent counter; a memory-only manager
    /// restarts it), so an entry never goes stale; cleared when it grows large.
    pub known_dirs: HashSet<u64>,

    // ── inode leases ──────────────────────────────────────────────────
    /// This session as a lease holder (kind `CLIENT_KIND_FUSE`, a fresh
    /// uuid). Reused for every lease request, so the partitions see one
    /// holder. `Rc` so the heartbeat and poll tasks can hold clones without
    /// borrowing `FsState`.
    pub client_id: Rc<LeaseHolder>,
    /// Per-inode lease refcount + mode + version. Open allocates;
    /// Release decrements; 1→0 releases the lease.
    pub held_leases: Rc<RefCell<HashMap<u64, FuseLease>>>,
    /// Every file this mount holds a `flock` on (`file_lock`), shared by its
    /// shards: the local holders and the kind held on each file's lock lease,
    /// whose name is NOT the write fence's (`ino_lease::lock_name`).
    pub file_locks: crate::file_lock::Table,
    /// Where a lock lease the heartbeat finds lost is asked for again
    /// (`file_lock::regain`). A mount enqueues it on the inode's shard, the
    /// only place that inode's locks change; unset, the heartbeat asks inline.
    pub regain_on_owner: RegainOnOwner,
    /// The directories whose DIR_MUTATE sits in `held_leases`, with its last
    /// use (`dir_lease`); the heartbeat task releases one idle for
    /// `dir_lease::IDLE`.
    pub dir_leases: Rc<RefCell<HashMap<u64, std::time::Instant>>>,
    /// Directories an operation is using across a wait (`dir_lease::pin`):
    /// their leases are not released idle.
    pub dir_pins: Rc<RefCell<HashMap<u64, u32>>>,
    /// When each directory's DIR_MUTATE in `held_leases` was granted (after
    /// the answer came back).
    pub dir_granted: Rc<RefCell<HashMap<u64, std::time::Instant>>>,
    /// When each held lease was last shown held (a heartbeat answered held;
    /// a delegated directory's grant and batches note it too). Shared by a
    /// mount's shards.
    pub lease_seen: Rc<RefCell<HashMap<u64, std::time::Instant>>>,
    /// The S3 session shown held: when the last write admitted under its
    /// lease was sent (`publish::name_lease`).
    pub lease_confirmed: Rc<RefCell<HashMap<u64, std::time::Instant>>>,

    /// Sticky set of inos whose
    /// most recent `notify_inval_inode` kernel call FAILED. The
    /// mount writes each notify's outcome here (a failure inserts,
    /// a success removes); the Open arm checks it and forces a
    /// fresh `get_inode` reload + queues `notify_inval_inode` again
    /// for any sticky-failed ino, so a transient kernel-notification
    /// failure can't indefinitely strand readers on stale page-cache
    /// contents. Outcomes arrive after the notify runs, so the set
    /// lags the kernel by the queue: an Open racing a failure that
    /// is not recorded yet skips the retry, and the next Open makes
    /// it.
    pub notify_inval_failed: Rc<RefCell<std::collections::HashSet<u64>>>,

    /// Clone of the per-mount kernel
    /// invalidator (queues `Notifier::inval_inode` on the mount's
    /// invalidation thread), kept here so the Open arm can retry
    /// the notify when `notify_inval_failed` contains the ino.
    /// `None` in tests + headless contexts
    /// (no live `fuser::Session`) — the Open arm short-circuits
    /// to "drop the cached InodeState" and skips the kernel
    /// retry. The closure type is the same `Rc<dyn Fn(u64)>`
    /// shape as `dispatch::InodeInvalidator`; we don't import
    /// the alias here to avoid a dispatch ↔ state circular dep.
    pub kernel_invalidator: RefCell<Option<Rc<dyn Fn(u64)>>>,

    /// The content `generation` the kernel's page cache of each inode was
    /// last known to hold, read fresh from the PS at an Open that held no
    /// lease. The mount answers opens with `FOPEN_KEEP_CACHE`, so cached pages
    /// outlive the last close — and with it the lease, so no invalidation
    /// reaches this mount for writes made after that. The next lease-less
    /// Open keeps the cache only if the generation still matches. Dropped
    /// when the kernel forgets the inode (its pages go with it). FUSE only.
    pub page_cache_generation: HashMap<u64, u64>,

    /// Inodes whose cached `InodeState.meta` a lease invalidation has
    /// overtaken (another client's writer closed, or this session's lease
    /// state was lost), filled by the invalidation poll loop and consumed by
    /// `meta::get_inode`, which re-reads the meta from KV once. Without it a
    /// cached size outlives an append made elsewhere: the kernel, reading
    /// through its page cache, asks GETATTR for the size and never sends a
    /// READ past the answer.
    pub meta_invalidated: Rc<RefCell<HashSet<u64>>>,

    /// when true, whole-extent reads (≥ 64 KiB) bypass the PS
    /// and read straight from an extent node (`get_many_direct`); otherwise the
    /// PS-proxied bulk path (`get_many_into`). Topology-dependent (needs the fuse
    /// host to reach EN data ports), so DEFAULT FALSE — the fuse binary flips it
    /// from `--direct-read`; the PyO3 binding leaves it false. Threaded into
    /// each `ReadPlan` at `prepare` time so the spawned `read::execute` task
    /// (which holds no `&FsState`) can pick the batch primitive.
    pub direct_read: bool,

    /// Whether a buffer flush may run as a SPAWNED task while the caller goes
    /// back to serving requests (see `write::write`). Off by default and turned
    /// on ONLY by the fuse mount, because pipelining is safe exactly where the
    /// drain discipline exists: the mount funnels every non-write operation
    /// through `dispatch::handle_request`, which drains first. The PyO3
    /// `autumn.Fs` worker calls the core ops directly and never goes through
    /// that dispatcher, so with pipelining on, a `read` right after a `write`
    /// would miss the in-flight flush's extents and return zeros for bytes the
    /// write acknowledged.
    pub pipelined_writes: bool,

    /// Segment-map pages fetched for reads. Pages are immutable, so a cached
    /// page is never stale; see `segment::load_range`.
    pub segment_pages: crate::segment::PageCache,

    /// The filesystem's declared stripe geometry, read once per session
    /// (`geom::declared`; mounting reads it, so a mount's shards start with it).
    pub stripe_geom: Option<crate::schema::StripeLayout>,

    /// Unreachable inodes this session still had open when their last name
    /// went: their data is reclaimed at the last close, not at the unlink.
    /// Shared by a mount's shards: the unlink and the last close may run on
    /// different ones.
    pub unlinked_open: Rc<RefCell<HashSet<u64>>>,

    /// The mount's open fds by inode (`note_open` / `note_close`), shared
    /// by its shards. What says a file is open here: a lease slot can go
    /// while fds are open (a lost poll, the lease found not held, a revoked
    /// slot at its first close), and an unlink then reclaimed the data
    /// under them. Empty outside a mount.
    pub open_here: Rc<RefCell<HashMap<u64, u32>>>,

    /// The stored bytes of inodes as this session last wrote or read them:
    /// the compare-and-set baseline of the next change, saving its read. Only
    /// a guess — a change made elsewhere fails the compare, which then reads.
    /// Cleared when large.
    pub stored_inodes: HashMap<u64, Vec<u8>>,

    /// Directory attributes recently read or written by this mount, answered
    /// without a read while younger than the cache's TTL. Directories hold no
    /// lease, so without it every GETATTR of one reads KV — and the kernel
    /// asks after each create in it. `None`: every read goes to KV. Shared by
    /// a mount's shards.
    pub dir_attrs: Option<Rc<RefCell<DirAttrs>>>,

    /// `Some((shards, me))` when this state is one of a mount's `shards`
    /// (`FsState::shard`): it owns the inodes `ino_shard` maps to `me`, and
    /// `meta::alloc_inode` hands out only those.
    pub shard_of: Option<(u64, u64)>,

    /// This session's publishing-session inode (`publish::session_lease`).
    pub session: Option<u64>,

    /// Segmented files this session changed (each marked `segg/` first);
    /// reclaimed at the last close (`segment::reclaim_live`).
    pub segment_garbage: HashSet<u64>,

    /// Where the next `segment::sweep_garbage` page starts, so markers held
    /// elsewhere cannot keep the sweep from ever reaching the rest.
    pub garbage_sweep_from: Option<Vec<u8>>,

    /// Where data reclamation goes instead of running inline, for a caller
    /// that shares this state between requests behind one lock (the S3
    /// gateway): an abort or a delete then records its intent and returns,
    /// and the reclaimer — its own state, its own client identity — deletes
    /// the bytes without holding anyone's lock. `None` reclaims inline.
    pub reclaim_later: Option<Box<dyn Fn(Reclaim)>>,
}

/// See `FsState::dir_attrs`.
pub struct DirAttrs {
    ttl: std::time::Duration,
    entries: HashMap<u64, DirAttr>,
}

/// A directory's attributes and their stored bytes, as of `at`.
#[derive(Clone)]
pub struct DirAttr {
    pub meta: crate::schema::InodeMeta,
    pub raw: Vec<u8>,
    at: std::time::Instant,
}

impl DirAttrs {
    const CAP: usize = 1 << 16;

    pub fn new(ttl: std::time::Duration) -> Self {
        Self { ttl, entries: HashMap::new() }
    }

    /// The cached attributes of `dir`, if younger than the TTL.
    pub fn get(&self, dir: u64) -> Option<DirAttr> {
        self.entries.get(&dir).filter(|a| a.at.elapsed() < self.ttl).cloned()
    }

    /// The cached mtime (seconds) of `dir`, if younger than the TTL.
    pub fn mtime_secs(&self, dir: u64) -> Option<i64> {
        self.entries.get(&dir).filter(|a| a.at.elapsed() < self.ttl).map(|a| a.meta.mtime_secs)
    }

    /// Note `dir` as written or read now.
    pub fn put(&mut self, dir: u64, meta: crate::schema::InodeMeta, raw: Vec<u8>) {
        self.put_read_at(dir, meta, raw, std::time::Instant::now());
    }

    /// Note `dir` as read by a read that started at `read_at`, unless an entry
    /// noted after that is already here: it may hold a change the read missed.
    pub fn put_read_at(&mut self, dir: u64, meta: crate::schema::InodeMeta, raw: Vec<u8>, read_at: std::time::Instant) {
        if self.entries.get(&dir).is_some_and(|a| a.at > read_at) {
            return;
        }
        if self.entries.len() >= Self::CAP {
            self.entries.clear();
        }
        self.entries.insert(dir, DirAttr { meta, raw, at: read_at });
    }

    pub fn forget(&mut self, dir: u64) {
        self.entries.remove(&dir);
    }
}

/// `FsState::note_seen` on the shared table itself (the lease tasks).
pub fn note_seen(seen: &RefCell<HashMap<u64, std::time::Instant>>, ino: u64, at: std::time::Instant) {
    let mut seen = seen.borrow_mut();
    let e = seen.entry(ino).or_insert(at);
    if *e < at {
        *e = at;
    }
}

/// `FsState::regain_on_owner`, shared by a mount's shards and its lease tasks.
pub type RegainOnOwner = Rc<RefCell<Option<Box<dyn Fn(u64)>>>>;

/// The shard of `shards` that owns inode `ino` (`FsState::shard`).
pub fn ino_shard(ino: u64, shards: u64) -> u64 {
    ino % shards.max(1)
}

/// This machine's host name (`gethostname`), the default daemon identity;
/// "fuse" when it cannot be read.
pub fn system_hostname() -> String {
    let mut buf = [0u8; 256];
    // SAFETY: the buffer is valid for its length; gethostname NUL-terminates
    // within it on success.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    match std::str::from_utf8(&buf[..len]) {
        Ok(h) if rc == 0 && !h.is_empty() => h.to_string(),
        _ => "fuse".to_string(),
    }
}

impl FsState {
    /// Connect with this machine's host name as the daemon identity.
    pub async fn new(manager_addr: &str) -> Result<Self> {
        Self::new_with_host(manager_addr, system_hostname()).await
    }

    /// `new` with an authz credential — same host-name daemon identity, but
    /// connects via `connect_with_credential`. See
    /// [`Self::new_with_host_credential`].
    pub async fn new_with_credential(
        manager_addr: &str,
        principal: &str,
        credential: Vec<u8>,
    ) -> Result<Self> {
        Self::new_with_host_credential(manager_addr, system_hostname(), principal, credential).await
    }

    /// Connect with an explicit daemon-identity host (no env read). The
    /// `host` names the lease holder (`LeaseHolder`); the holder's identity
    /// is its random uuid.
    ///
    /// this mount is scoped to the WHOLE `fs/` namespace (one global tree;
    /// multi-tree isolation is by distinct namespaces, §8.9). The client `connect(mgr, "fs")`
    /// prepends `fs/` to every key (and strips it off returned range keys).
    pub async fn new_with_host(manager_addr: &str, host: String) -> Result<Self> {
        let client = ClusterClient::connect(manager_addr, "fs")
            .await
            .context("connect to manager")?;
        Ok(Self::from_client(client, host))
    }

    /// connect with an authz credential. Used when the deploy
    /// protects the `fs/` namespace — the client presents `principal` (credential
    /// owner from the credential file's name line) + `credential`, and
    /// `connect_with_credential` FAILS FAST at connect if that credential does
    /// not cover `fs/` (or the manager rejects it). When authz is off on the
    /// manager the credential is harmlessly ignored, so passing one is safe.
    pub async fn new_with_host_credential(
        manager_addr: &str,
        host: String,
        principal: &str,
        credential: Vec<u8>,
    ) -> Result<Self> {
        let client = ClusterClient::connect_with_credential(
            manager_addr,
            "fs",
            principal.to_string(),
            credential,
        )
        .await
        .context("connect to manager (with credential)")?;
        Ok(Self::from_client(client, host))
    }

    /// Wrap an already-connected client (scoped to `fs`). `host` seeds the
    /// lease identity. For tools that connect themselves, like `autumnfs`.
    pub fn from_client(client: ClusterClient, host: String) -> Self {
        let holder = LeaseHolder::new(autumn_rpc::lease_rpc::CLIENT_KIND_FUSE, host);
        Self::from_parts(Rc::new(client), Rc::new(holder))
    }

    fn from_parts(client: Rc<ClusterClient>, client_id: Rc<LeaseHolder>) -> Self {
        Self {
            client,
            inodes: HashMap::new(),
            dirty_inodes: HashSet::new(),
            next_inode: ROOT_INO + 1,
            inode_batch_end: ROOT_INO + 1, // will trigger batch alloc on first use
            lookup_count: HashMap::new(),
            known_dirs: HashSet::new(),
            client_id,
            held_leases: Rc::new(RefCell::new(HashMap::new())),
            file_locks: Rc::new(RefCell::new(HashMap::new())),
            regain_on_owner: Rc::new(RefCell::new(None)),
            dir_leases: Rc::new(RefCell::new(HashMap::new())),
            dir_pins: Rc::new(RefCell::new(HashMap::new())),
            dir_granted: Rc::new(RefCell::new(HashMap::new())),
            lease_seen: Rc::new(RefCell::new(HashMap::new())),
            lease_confirmed: Rc::new(RefCell::new(HashMap::new())),
            notify_inval_failed: Rc::new(RefCell::new(HashSet::new())),
            kernel_invalidator: RefCell::new(None),
            page_cache_generation: HashMap::new(),
            meta_invalidated: Rc::new(RefCell::new(HashSet::new())),
            direct_read: false,
            pipelined_writes: false,
            segment_pages: crate::segment::PageCache::new(),
            stripe_geom: None,
            unlinked_open: Rc::new(RefCell::new(HashSet::new())),
            open_here: Rc::new(RefCell::new(HashMap::new())),
            stored_inodes: HashMap::new(),
            dir_attrs: None,
            shard_of: None,
            session: None,
            segment_garbage: HashSet::new(),
            garbage_sweep_from: None,
            reclaim_later: None,
        }
    }

    /// Shard `me` of `shards` over this state's session: the same client,
    /// lease identity and lease bookkeeping (all keyed by inode, and each
    /// inode is only ever handled by its owner), its own caches.
    pub fn shard(&self, me: u64, shards: u64) -> Self {
        Self {
            client: self.client.clone(),
            client_id: self.client_id.clone(),
            held_leases: self.held_leases.clone(),
            file_locks: self.file_locks.clone(),
            regain_on_owner: self.regain_on_owner.clone(),
            dir_leases: self.dir_leases.clone(),
            dir_pins: self.dir_pins.clone(),
            dir_granted: self.dir_granted.clone(),
            lease_seen: self.lease_seen.clone(),
            lease_confirmed: self.lease_confirmed.clone(),
            notify_inval_failed: self.notify_inval_failed.clone(),
            kernel_invalidator: RefCell::new(self.kernel_invalidator.borrow().clone()),
            meta_invalidated: self.meta_invalidated.clone(),
            unlinked_open: self.unlinked_open.clone(),
            open_here: self.open_here.clone(),
            dir_attrs: self.dir_attrs.clone(),
            direct_read: self.direct_read,
            pipelined_writes: self.pipelined_writes,
            stripe_geom: self.stripe_geom.clone(),
            shard_of: Some((shards, me)),
            ..Self::from_parts(self.client.clone(), self.client_id.clone())
        }
    }

    /// Whether this state handles `ino`: a shard its own inodes, any other
    /// state all of them.
    pub fn owns(&self, ino: u64) -> bool {
        self.shard_of.is_none_or(|(shards, me)| ino_shard(ino, shards) == me)
    }

    /// Hand `r` to the background reclaimer, if this state has one. `false`
    /// means the caller reclaims inline.
    pub fn defer_reclaim(&self, r: Reclaim) -> bool {
        match &self.reclaim_later {
            Some(f) => {
                f(r);
                true
            }
            None => false,
        }
    }

    // ── KV helpers ──────────────────────────────────────────────────────────
    //
    // Keys are the bare `key::*` builders (relative to `fs/`). The scoped
    // client prepends `fs/` on the wire and strips it back off range results,
    // so these helpers hand it the key straight through — the net wire key is
    // `fs/[type][fields]`.

    /// Get a value from the KV store by key.
    pub async fn kv_get(&mut self, k: &[u8]) -> Result<Vec<u8>> {
        // This used to hand-assemble GetReq + `ps_call`, which
        // BYPASSED the SDK's `call_ps_for_key` retry+region-refresh loop.
        // On a split, the PS rejects the stale region_epoch with
        // FailedPrecondition; without retry it bubbles up as EIO to FUSE
        // and the routing cache stays stale for the rest of the process's
        // lifetime — `ls` / `cat` / `cp` all fail until autumn-fuse is
        // restarted. `client.get` is the same RPC underneath but goes
        // through the standard retry loop (MAX_PS_REFRESHES=10).
        // Same fix applied to kv_get_range / kv_put / kv_delete /
        // kv_range_keys / kv_exists below.
        match self
            .client
            .get(k)
            .await
            .map_err(|e| anyhow!("KV get: {e}"))?
        {
            Some(v) => Ok(v),
            None => Err(anyhow!("not found")),
        }
    }

    /// Like `kv_get` but distinguishes "key absent" (Ok(None)) from a
    /// hard RPC/routing/storage error (Err). Barrier-style callers
    /// (`clean_beyond_eof`) MUST NOT treat a transient failure as
    /// "already cleaned".
    pub async fn kv_get_opt(&mut self, k: &[u8]) -> Result<Option<Vec<u8>>> {
        self.client.get(k).await.map_err(|e| anyhow!("KV get: {e}"))
    }


    /// Put a key-value pair into the KV store.
    ///
    /// Every Put is durable through the extent-node fsync coalescer.
    /// `kv_put_sync` is an alias with the same durability guarantee.
    pub async fn kv_put(&mut self, k: &[u8], v: &[u8]) -> Result<()> {
        self.client
            .put(k, v, WriteOptions::default())
            .await
            .map_err(|e| anyhow!("KV put: {e}"))
    }

    /// `ino`'s lease shown held as of `at` (an earlier note never replaces a
    /// later one).
    pub fn note_seen(&self, ino: u64, at: std::time::Instant) {
        note_seen(&self.lease_seen, ino, at);
    }

    /// `n` fds of `ino` opened on this mount.
    pub fn note_open(&self, ino: u64, n: u32) {
        if n > 0 {
            *self.open_here.borrow_mut().entry(ino).or_insert(0) += n;
        }
    }

    /// An fd of `ino` closed; whether it was the mount's last.
    pub fn note_close(&self, ino: u64) -> bool {
        let mut open = self.open_here.borrow_mut();
        match open.get_mut(&ino) {
            Some(n) if *n > 1 => {
                *n -= 1;
                false
            }
            Some(_) => {
                open.remove(&ino);
                true
            }
            None => false,
        }
    }

    /// `ino` is open here: an fd on the mount, or a lease this session holds
    /// (what "open" means for a session without fds: Python, S3). Its
    /// removal then waits for the close.
    pub fn open_here_or_held(&self, ino: u64) -> bool {
        self.open_here.borrow().contains_key(&ino) || self.held_leases.borrow().contains_key(&ino)
    }

    /// Lease-fenced put for writes covered by a held
    /// WRITE lease (data extents + inode meta). Anonymous when no live
    /// write lease is held for `ino` (e.g. internal bookkeeping).
    pub async fn kv_put_fenced(
        &mut self,
        k: &[u8],
        v: &[u8],
        lease: crate::ino_lease::InoLease,
    ) -> Result<()> {
        // The chain is kept: `write::flush_inode` asks whether the refusal
        // was the fence.
        self.client
            .put(k, v, WriteOptions::fenced(lease))
            .await
            .map_err(|e| anyhow::Error::new(e).context("KV put"))
    }

    /// The fencing identity to stamp on writes for
    /// `ino` — the held WRITE lease's version, or ANON when this mount
    /// holds no live write lease (legacy paths, internal counters).
    /// A REVOKED entry still stamps its (now-stale) version: the PS floor
    /// then rejects the write with `Fenced`, which is exactly the
    /// storage-side half of the revoke protocol (the client-side half is
    /// dispatch's EIO fast-fail).
    /// Keyed on `mode`, NOT on `writer_refs` — the two answer different
    /// questions and only `mode` answers this one. `writer_refs > 0` asks "does
    /// this mount have an open write fd", which is what `check_write_allowed`
    /// needs; the fencing stamp asks "does this mount still hold the WRITE
    /// LEASE", and those diverge exactly when it matters. When a
    /// last-writer flush FAILS, the fd is gone (`writer_refs == 0`) but the
    /// write lease is deliberately kept (see the Release arm), and the leftover
    /// dirty meta is retried later: keyed on `writer_refs` that retry would
    /// stamp ANON, which tells the PS to skip fencing — an unfenced write of a
    /// stale size, from a mount whose exclusivity nothing is checking.
    pub fn write_lease_for(&self, ino: u64) -> crate::ino_lease::InoLease {
        match self.held_leases.borrow().get(&ino) {
            Some(l) if l.mode == autumn_rpc::lease_rpc::MODE_WRITE && l.lease_epoch != 0 => {
                crate::ino_lease::InoLease { ino, lease_epoch: l.lease_epoch }
            }
            // No entry any more, but unpublished state made under one: it goes
            // out under that epoch and is refused once the lease moved on. An
            // anonymous put here wrote a lost writer's bytes over the current
            // writer's (`fuse_lease_loss`).
            _ => match self.inodes.get(&ino) {
                Some(is) if is.write_epoch != 0 => crate::ino_lease::InoLease { ino, lease_epoch: is.write_epoch },
                _ => crate::ino_lease::InoLease::ANON,
            },
        }
    }

    /// Delete a key from the KV store.
    pub async fn kv_delete(&mut self, k: &[u8]) -> Result<()> {
        self.client
            .delete(k, WriteOptions::default())
            .await
            .map_err(|e| anyhow!("KV delete: {e}"))
    }

    /// Lease-fenced delete for
    /// truncate/unlink under a held WRITE lease — a revoked writer's
    /// late delete must not remove the new writer's extents.
    pub async fn kv_delete_fenced(
        &mut self,
        k: &[u8],
        lease: crate::ino_lease::InoLease,
    ) -> Result<()> {
        self.client
            .delete(k, WriteOptions::fenced(lease))
            .await
            .map_err(|e| anyhow::Error::new(e).context("KV delete"))
    }

    /// Range scan with prefix and optional start key.
    ///
    /// Returns keys only — PS `handle_range` does not populate values on the wire.
    /// Callers that need values must issue a separate `kv_get` per key.
    pub async fn kv_range_keys(
        &mut self,
        prefix: &[u8],
        start: &[u8],
        limit: u32,
    ) -> Result<Vec<Vec<u8>>> {
        // The scoped client prepends `fs/` to prefix+start, clamps the scan at
        // the namespace boundary, and strips `fs/` back off returned keys — so callers get the bare `[type][fields]` key they parse.
        let r = self
            .client
            .range(prefix, start, limit)
            .await
            .map_err(|e| anyhow!("KV range: {e}"))?;
        Ok(r.entries.into_iter().map(|e| e.key).collect())
    }

    /// `kv_range_keys` plus whether the scan may hold more keys after this
    /// page. Use this rather than `keys.len() == limit` to decide whether to
    /// continue: the client deduplicates keys across partitions after the
    /// limit is reached, so a page can come back short while more remain.
    pub async fn kv_range_page(
        &mut self,
        prefix: &[u8],
        start: &[u8],
        limit: u32,
    ) -> Result<(Vec<Vec<u8>>, bool)> {
        let r = self
            .client
            .range(prefix, start, limit)
            .await
            .map_err(|e| anyhow!("KV range: {e}"))?;
        Ok((r.entries.into_iter().map(|e| e.key).collect(), r.has_more))
    }

    /// Check if a key exists (uses Head RPC).
    pub async fn kv_exists(&mut self, k: &[u8]) -> Result<bool> {
        let meta = self
            .client
            .head(k)
            .await
            .map_err(|e| anyhow!("KV head: {e}"))?;
        Ok(meta.found)
    }
}
