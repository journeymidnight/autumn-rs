//! Compio-thread dispatch loop: receives FsRequests from the bridge and
//! executes them using the filesystem state.

use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};

use autumn_fs::ino_lease as lease;
use autumn_rpc::lease_rpc::{MODE_READ as LEASE_MODE_READ, MODE_WRITE as LEASE_MODE_WRITE};

use crate::attr::inode_to_attr;
use crate::bridge::*;
use autumn_fs::dir;
use autumn_fs::meta::*;
use autumn_fs::read;
use crate::prefetch;
use crate::read_pool::{PrefetchJob, ReadJob, ReadPool};
use crate::shard::{self, Peers};
use autumn_fs::schema::{DirentValue, InodeState, DT_DIR, DT_LNK, DT_REG};
use autumn_fs::state::{FsState, FuseLease};
use autumn_fs::write;

/// Directory entries fetched per kernel READDIR call.
const READDIR_BATCH: usize = 256;

/// Derive the lease mode from POSIX open flags. The
/// fuse `open` callback supplies `flags` directly (`O_RDONLY` /
/// `O_WRONLY` / `O_RDWR`). Treat any non-read-only opener as a
/// writer — that's the safe upper bound; a read-leased fd would
/// reject a write at lease-check time.
fn lease_mode_for_open(flags: i32) -> u8 {
    // O_RDONLY (0) → READ; everything else (O_WRONLY=1, O_RDWR=2 +
    // any flag combinations) → WRITE.
    if flags & libc::O_ACCMODE == libc::O_RDONLY {
        LEASE_MODE_READ
    } else {
        LEASE_MODE_WRITE
    }
}

/// Per-event MARK of held leases on
/// `LEASE_INVAL_LEASE_REVOKED`. Previously the fuse mount's
/// invalidation poll loop just logged the event; `held_leases[ino]`
/// stayed populated until the next `session_heartbeat_loop` tick
/// returned `NotHeld` (up to 5 s later). Inside that window a Write
/// request via `FsRequest::Write` continued to flow through because
/// the dispatcher doesn't consult held_leases on the write path.
///
/// **Marker, not remove.** Removing the entry instead would
/// BREAK Release's flush-decision (no entry ⇒
/// `release_now_pred` is false ⇒ dirty buffer dropped on a kernel
/// `flush=false` close) AND Write's lease check (no entry ⇒ "no
/// lease held" which is indistinguishable from a Write before
/// Open). Instead the entry is kept and gets the
/// `revoked: bool` sticky flag, so:
///   - Write checks the flag and fails with EIO.
///   - Release sees the flag and flushes before evicting.
///   - Open's re-acquire path observes the flag, drops the entry,
///     and treats the inode as fresh (gets a new lease epoch).
/// Returns the inos newly-transitioned to revoked so the caller can
/// do a best-effort `lease::release` (idempotent at the
/// partition).
///
/// `WriterClosed` / `WillRevokeIn` / overflow sentinel do NOT
/// mark.
/// The one verdict the write path ACTS on instead of reporting: write fds are
/// open here and the write lease is not held, so the first byte takes it.
/// Named once so the arm below and the Write arm cannot drift apart.
pub const NO_WRITE_LEASE: &str = "no write lease";

/// The inode the kernel named is gone from the store: the handle is STALE, and
/// that is a statement about the kernel's own dentry, not about the path.
///
/// Why it cannot be ENOENT. An Open arrives on an ino, never a name — the
/// kernel resolved the name itself, from a dentry it may hold for
/// `--attr-ttl-secs` (30 s) without asking. Another mount deleting that name
/// sends this one nothing: an ordinary directory carries no lease here, and
/// this mount dropped the file's own lease when it closed, so no invalidation
/// has anybody to come from. Answered ENOENT, the kernel believes the statement
/// it was given — the path does not exist — and keeps the dentry, so
/// `open(O_CREAT)` of a name that merely needs creating is refused for the rest
/// of the TTL. Measured on a contended `filelock` handoff: the taker needed
/// 31.02 s and collected 561 ENOENT on the lock file, a cost every handoff pays
/// (inductor takes ~13 of them per compile).
///
/// ESTALE is the answer the kernel acts on: `do_filp_open` retries the open once
/// with `LOOKUP_REVAL`, which makes `fuse_dentry_revalidate` send a real LOOKUP
/// instead of trusting the timeout; that answers ENOENT, the dentry goes
/// negative, and `O_CREAT` creates the file. One round trip in place of the TTL.
///
/// Boundary: a name that still resolves to a gone inode (a dangling dirent, the
/// repair state) answers ENOENT from the LOOKUP as it always has. What the
/// retry does with that is the VFS's business and untested here, so no claim.
pub(crate) fn stale_handle(ino: u64) -> anyhow::Error {
    anyhow!("ESTALE: inode {ino} is gone; the kernel entry that named it is stale")
}

/// The inode the kernel named is still there but has NO NAME LEFT, and this
/// mount holds no fd on it: the same stale dentry as `stale_handle`, one state
/// earlier — between the last unlink and its holder's close the inode is kept
/// alive on purpose (`unlinked_open`), so the record is there and the lease is
/// granted, and an Open by name used to SUCCEED on a file no name leads to.
///
/// Such an Open comes from a stale dentry: a mount's own unlink turns its own
/// entry negative at once, so what reaches a nameless inode is another mount's
/// entry, which nothing can invalidate (an ordinary directory carries no lease
/// here). ESTALE sends the kernel back for a real LOOKUP, as above.
///
/// Fd carve-out: a mount holding the file open can still reach it by inode
/// (`/proc/self/fd/N`), which is not a stale entry — and measurably not
/// recoverable, the kernel having no name to resolve again there. `open_here`,
/// not `open_here_or_held`: a slot can outlive every fd (`crates/fs/CLAUDE.md`).
///
/// What it does not cover is in `crates/fuse/CLAUDE.md`: the window before the
/// zero is stored, and an opener that holds both an fd and a stale entry.
pub(crate) fn nameless_inode(ino: u64) -> anyhow::Error {
    anyhow!("ESTALE: inode {ino} has no name left; the kernel entry that named it is stale")
}

/// Whether inode `ino`'s record is ABSENT, as opposed to a read that failed.
/// Asked of the store, not of an error message: a stale handle must never be
/// reported for a transient failure, or the kernel throws away a dentry that
/// was fine. The message cannot answer it — `FsState::kv_get` says "not found"
/// for a missing key, and so, as a SUBSTRING, does a routing exhaustion
/// (`AutumnError::NotFound` renders "key not found", a mis-routed frame is
/// retried, and `routing_exhausted` folds the last error into "… after 10
/// refreshes: key not found", which a post-split reopen reaches).
///
/// Costs one read, only where the open already failed — once per lock handoff,
/// against the cache timeout it replaces. Extent ids and inode numbers are
/// never reused, so a record that is there NOW was never absent, and a probe
/// that itself fails leaves the original error alone.
async fn record_is_absent(state: &mut FsState, ino: u64) -> bool {
    matches!(state.kv_get_opt(&autumn_fs::key::inode_key(ino)).await, Ok(None))
}

/// Pure-fn lease check used by the Write
/// arm of `FsRequest`. Five states:
///
/// - `Ok(())`: this mount holds a write fd on the inode, not revoked.
/// - `Err("revoked")`: held entry but server-side revoked (the
///   data-leak window — the stale writer's bytes must NOT land).
/// - `Err("wrong mode")`: held, but only read fds are open (`writer_refs == 0`
///   — a read-only opener, or a mount that downgraded when its last write fd
///   closed). Keyed on the ROLE COUNT rather than `mode` because `mode` also
///   reads WRITE for the window in which a write fd is open alongside readers.
/// - `Err(NO_WRITE_LEASE)`: write fds ARE open, but this mount holds only a
///   read lease — the state the Open arm leaves behind when another client held
///   the writer slot (`dispatch::defer_write_lease`). This is the one verdict
///   the Write arm ACTS on instead of reporting: it takes the lease
///   (`write::ensure_write_lease`) and writes, or answers that refusal. It must
///   be named rather than fall through to `Ok(())`, because with `mode` not
///   WRITE `write_lease_for` drops to `inodes[ino].write_epoch` or ANON, and
///   ANON tells the partition to skip fencing — file CONTENT would go out with
///   nothing checking this mount's exclusivity. (Attributes are another
///   matter: `meta::set_attr` with no size change writes ANON from here, as a
///   chmod by path with no fd always has, and it applies a delta inside a CAS
///   loop rather than publishing a size.)
/// - `Err("no lease")`: no entry at all — caller dropped through
///   Open without acquiring, or a wholesale invalidate dropped the
///   map. Either way, refuse the write.
///
/// Returning `&'static str` keeps the helper allocation-free in the
/// hot path; the dispatcher wraps it in an `anyhow!` for the
/// `FsRequest::Write` reply.
pub fn check_write_allowed(
    held_leases: &std::collections::HashMap<u64, autumn_fs::state::FuseLease>,
    ino: u64,
) -> Result<(), &'static str> {
    match held_leases.get(&ino) {
        None => Err("no lease"),
        Some(slot) if slot.revoked => Err("revoked"),
        Some(slot) if slot.writer_refs == 0 => Err("wrong mode"),
        Some(slot) if slot.mode != LEASE_MODE_WRITE => Err(NO_WRITE_LEASE),
        Some(_) => Ok(()),
    }
}

/// Pure-fn decision helper for the Release path. Invariant: a
/// server-side revoked lease MUST flush before dropping the
/// in-memory entry, even when the kernel passed `flush=false` and
/// `refcount > 1`. Returns:
///
/// `role` is the lease mode of the fd being closed, derived from the open
/// flags the kernel echoes back on RELEASE. It decides WHICH refcount falls,
/// and therefore whether this close ends the mount's write lease.
///
/// - `must_flush`: the dispatcher's `write::flush_inode` must run.
///   True iff: kernel `flush=true`, OR this is the last fd of any kind, OR
///   `slot.revoked` is set, OR it is the last WRITE fd (dirty data must reach
///   the cluster while this mount still holds the write lease — after the
///   downgrade below its writes would be refused).
/// - `must_drop_entry`: the held_leases entry should be removed
///   after the flush attempt. True iff: no fd of either role is left,
///   OR `slot.revoked` is set (revoked entries are not
///   recoverable — the partition already gave the lease to someone
///   else; keeping the entry around just confuses the next Open).
/// - `downgrade_to_read`: the last WRITE fd closed but read fds remain. The
///   dispatcher releases the write lease and re-acquires a READ one, so a
///   lingering reader (`tail -f`) stops occupying the single writer slot and
///   blocking every other mount's writer. Never set together with
///   `must_drop_entry`, and never for a mount that holds no writer slot to
///   give back (its write open was refused one).
/// - `propagate_flush_err`: the dispatcher should answer the RELEASE
///   with EIO rather than swallowing it. True iff NOT revoked (a
///   revoked flush is best-effort; the bytes will fence at the PS
///   anyway via lease write fencing — surfacing
///   it would mask the legitimate next Open + retry path).
///   It does NOT mean the application learns of the error: fuser's
///   release contract is that "error values are not returned to
///   close() or munmap()", so the kernel drops the reply either way.
///   It therefore must NEVER be used to decide whether the sticky
///   `flush_error` may be consumed — RELEASE always passes
///   `FlushReport::BestEffort`.
pub fn compute_release_action(
    held_leases: &std::collections::HashMap<u64, autumn_fs::state::FuseLease>,
    ino: u64,
    kernel_flush: bool,
    role: u8,
) -> ReleaseAction {
    match held_leases.get(&ino) {
        None => ReleaseAction {
            must_flush: kernel_flush,
            must_drop_entry: false,
            downgrade_to_read: false,
            propagate_flush_err: true,
        },
        Some(slot) => {
            let last = slot.total_refs() <= 1;
            // `== 1`, not `<= 1`: a WRITE-role release against a slot with no
            // writer counted is a drift, and answering it with a downgrade
            // spends two round trips releasing and re-taking a read lease that
            // already describes the state.
            let last_writer =
                role == autumn_rpc::lease_rpc::MODE_WRITE && slot.writer_refs == 1;
            // A mount whose write open was refused the writer slot never took
            // one (`write::ensure_write_lease` leaves it to the first byte, and
            // this fd may have written nothing), so there is nothing to hand
            // back: the downgrade would release the READ lease the remaining
            // readers hold and ask for it again, two round trips for no change.
            let holds_writer_slot = slot.mode == autumn_rpc::lease_rpc::MODE_WRITE;
            ReleaseAction {
                must_flush: kernel_flush || last || slot.revoked || last_writer,
                must_drop_entry: last || slot.revoked,
                // A revoked entry is dropped whole, so there is nothing to
                // downgrade: the next Open re-acquires from scratch.
                downgrade_to_read: last_writer && !last && !slot.revoked && holds_writer_slot,
                propagate_flush_err: !slot.revoked,
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReleaseAction {
    pub must_flush: bool,
    pub must_drop_entry: bool,
    pub downgrade_to_read: bool,
    pub propagate_flush_err: bool,
}

/// Pure-fn predicate used by the
/// Open arm to decide whether the cached `InodeState.meta` /
/// `extents` are stale relative to a freshly-acquired lease
/// version.
///
/// `acquired_version`: the version returned by the just-completed
///   AcquireLease (or read back from `held_leases[ino].version` on
///   a same-mount Open that didn't re-acquire). `0` is the
///   "couldn't observe a fresh version this Open" sentinel — the
///   helper returns `false` so the existing cached entry stays
///   untouched (matches pre-fix behavior; never makes things
///   WORSE than pre-fix).
/// `cached_version`: the version stored on the per-mount
///   `InodeState.cached_version` at the time it was rebuilt.
/// Returns `true` iff `cached < acquired && acquired > 0`. The
/// strict `<` matters: an equal-version Open is the common case
/// (refcount+1) and must NOT trigger a reload.
pub fn inode_cache_needs_reload(cached_version: u64, acquired_version: u64) -> bool {
    acquired_version > 0 && cached_version < acquired_version
}

/// A write open whose writer slot another client holds: keep the fd, take a
/// READ lease instead, and leave the write lease to the first byte
/// (`write::ensure_write_lease`). Returns the lease version the inode cache is
/// compared against, exactly as a granted acquire would.
///
/// WHY the refusal moves off `open`: the kernel JIT cache is the workload, and
/// `filelock` — what torch inductor and huggingface_hub lock with — opens its
/// lock file `O_RDWR|O_CREAT|O_TRUNC`, calls `flock`, and closes it without
/// writing a byte. It catches only `FileNotFoundError` and `PermissionError` at
/// the open, so EBUSY there was a fatal `OSError` and the second mount's
/// compile died before `flock` was ever sent. Blocking the open instead cannot
/// work: our ceiling is `--reply-timeout-secs` (30 s) against torch's 600 s
/// budget, and the waiter sits in an uninterruptible wait meanwhile. Nothing is
/// given away — two mounts still never write the same file at once; this only
/// stops refusing fds that write nothing.
///
/// `Err` keeps the old behaviour, EBUSY at `open`.
async fn defer_write_lease(
    state: &mut FsState,
    ino: u64,
    lease_was_held: bool,
    refusal: &str,
) -> Result<(u64, Option<Vec<u8>>)> {
    // NOT for a mount holding unpublished bytes for this file: refuse as
    // before. Those bytes can only have been made under a lease that has since
    // moved on, so they can never land — and the Open below would DROP them
    // silently (its `needs_reload` branch removes the cached inode, dirty or
    // not, and the fresh read lease's version always looks newer), after which
    // `fsync` reports success over bytes that were thrown away. The old EBUSY
    // leaves them to fail loudly at the fsync instead, which is how the
    // application finds out (`crates/manager/tests/fuse_lease_loss.rs`).
    // Nothing is lost for the workload this is all for: a lock file is opened
    // `O_RDWR` and never written, so it is never dirty.
    if state.inodes.get(&ino).is_some_and(|is| is.dirty) {
        return Err(anyhow!(
            "EBUSY: writer lease conflict on ino {ino}: {refusal} (this mount still holds \
             unflushed bytes written under a lease it has lost)"
        ));
    }
    if lease_was_held {
        // Read fds are already open here and their read lease stays: the write
        // fd is counted on it and the manager is asked for nothing.
        let mut held = state.held_leases.borrow_mut();
        let Some(slot) = held.get_mut(&ino) else {
            return Err(anyhow!("EBUSY: writer lease conflict on ino {ino}: {refusal}"));
        };
        slot.add_ref(LEASE_MODE_WRITE);
        return Ok((slot.lease_epoch, None));
    }
    let cluster = state.client.clone();
    let id = state.client_id.clone();
    // `with_value` like every other open that held no lease: the grant carries
    // the inode as stored, so this open adopts it instead of leaving a copy
    // that may predate the writer whose slot it was just refused — a copy the
    // read lease then makes `cache_trusted`, so `stat` would answer from it.
    match lease::acquire_with_value(&cluster, &id, ino, LEASE_MODE_READ).await {
        Ok(lease::AcquireResult::Granted(info)) => {
            let mut held = state.held_leases.borrow_mut();
            let slot = held.entry(ino).or_insert(FuseLease {
                writer_refs: 0,
                reader_refs: 0,
                mode: LEASE_MODE_READ,
                lease_epoch: info.version,
                revoked: false,
            });
            slot.mode = LEASE_MODE_READ;
            slot.lease_epoch = info.version;
            slot.revoked = false;
            slot.add_ref(LEASE_MODE_WRITE);
            tracing::info!(
                ino,
                lease_epoch = info.version,
                "open: the writer slot is held elsewhere; opened under a read lease, the write \
                 lease waits for the first byte"
            );
            Ok((info.version, info.value))
        }
        Ok(lease::AcquireResult::NotFound) => Err(stale_handle(ino)),
        // A reader clashes with nobody but an EXCLUSIVE holder, so this is not
        // the ordinary conflict; report the writer's refusal with it.
        other => Err(anyhow!(
            "EBUSY: writer lease conflict on ino {ino}: {refusal} (read lease: {other:?})"
        )),
    }
}

/// Plan the blocks ahead of a sequential reader of `ino` and hand them to the
/// read workers (`prefetch.rs`). A block the budget cannot take is skipped —
/// its READs go to the cluster as they would without prefetch.
async fn prefetch_ahead(state: &mut FsState, pool: &ReadPool, ino: u64, offset: u64, len: u64) {
    let Some(pf) = pool.prefetch() else {
        return;
    };
    let Some(is) = state.inodes.get(&ino) else {
        return;
    };
    // A file this mount is writing changes generation with every write; its
    // blocks would be dropped before anybody read them.
    if is.dirty || is.write_buf.as_ref().is_some_and(|wb| wb.len > 0) {
        return;
    }
    let (generation, size) = (is.meta.generation, is.meta.size);
    let fetches =
        pf.detector.borrow_mut().on_read(Instant::now(), ino, generation, offset, len, size);
    let mut fetches = fetches.into_iter();
    while let Some(prefetch::Fetch { block, already_read }) = fetches.next() {
        let want = prefetch::block_bytes().min(size - block);
        let plan = match read::prepare(state, ino, block as i64, want as u32).await {
            Ok(plan) => plan,
            Err(e) => {
                // Not fetched: let later READs ask for this block and the rest.
                tracing::debug!(ino, block, error = %e, "prefetch: planning failed");
                let mut detector = pf.detector.borrow_mut();
                detector.unissue(ino, block);
                for rest in fetches {
                    detector.unissue(ino, rest.block);
                }
                return;
            }
        };
        // Inline data, holes and EOF cost no round trip: nothing to fetch ahead.
        if plan.inline_result.is_some() || plan.chunks.is_empty() {
            continue;
        }
        let Some(slot) = pf.cache.reserve(ino, generation, block, plan.actual_size as u64, already_read)
        else {
            // Refused (budget) or already there; a refused block may fit later.
            pf.detector.borrow_mut().unissue(ino, block);
            continue;
        };
        pool.submit_prefetch(PrefetchJob {
            slot,
            chunks: plan.chunks,
            actual_size: plan.actual_size,
            direct_read: plan.direct_read,
        });
    }
}

/// Open reply flag: the kernel keeps the inode's page cache across this open
/// instead of dropping it (`fuse_finish_open`).
pub const FOPEN_KEEP_CACHE: u32 = 1 << 1;

/// Whether an Open may keep the kernel's cached pages of the inode.
///
/// - While this mount held a lease before the Open, every other client's
///   write reached it as an invalidation, so the pages are as current as
///   the mount's open fds see them.
/// - Without one, pages from before the last close may predate writes this
///   mount never heard of: keep them only if the generation read fresh at
///   this Open (`fresh`) is the one recorded when they were last vouched for
///   (`recorded`). `None` for `fresh` means it could not be read.
/// - A failed kernel invalidation (`sticky_inval_failed`) means the pages may
///   be stale whatever the lease says.
pub fn open_keeps_page_cache(
    sticky_inval_failed: bool,
    lease_was_held: bool,
    recorded: Option<u64>,
    fresh: Option<u64>,
) -> bool {
    if sticky_inval_failed {
        return false;
    }
    lease_was_held || (fresh.is_some() && recorded == fresh)
}

/// Pure-fn predicate used by the
/// Open / Read arms to detect that the per-mount kernel
/// `notify_inval_inode` call FAILED for this ino during the most
/// recent invalidation event. When this is `true`, the caller MUST:
///
///   1. Drop any cached InodeState (force a fresh `get_inode`).
///   2. Queue `notify_inval_inode(ino, 0, 0)` again; its outcome
///      clears the sticky entry on success (`inval.rs`).
///
/// Without this, a transient EINVAL/ENOENT/EAGAIN on the kernel
/// notify path leaves the kernel page cache serving stale bytes
/// to userspace AND the mount's own InodeState pointing at stale
/// extents — close-to-open coherence silently broken from the
/// reader app's perspective even though the user-space lease
/// state is correct.
///
/// Why not just retry on a timer: the kernel page cache serves
/// most reads WITHOUT round-tripping to our dispatcher. The only
/// reliable hook is the next syscall that DOES reach us — Open
/// is the cheapest one to instrument because every long-lived
/// read fd starts with one.
pub fn notify_inval_inode_failed_for(
    failed: &std::collections::HashSet<u64>,
    ino: u64,
) -> bool {
    failed.contains(&ino)
}

// M4: the per-session lease background tasks (heartbeat +
// invalidation poll) moved to the fuser-free `autumn_fs::lease_tasks` so the PyO3
// `autumn.Fs` binding shares them. Re-exported here so `main.rs` +
// this module's unit tests reference them unchanged.
pub use autumn_fs::lease_tasks::{spawn_lease_background_tasks, InodeInvalidator};

/// Initialize the root inode if it doesn't exist yet.
pub async fn init_root(state: &mut FsState) -> Result<()> {
    // Root creation is the shared core primitive (`meta::ensure_root`, used by
    // the PyO3 `autumn.Fs` binding too — M2); the fuse mount adds
    // its legacy pre-manager batch seed on a fresh filesystem only.
    if !ensure_root(state).await? {
        tracing::info!("root inode already exists");
        return Ok(());
    }
    tracing::info!("created root inode");
    // No local inode batch: the first `alloc_inode` takes one from the tree's
    // counter, like every other client of the tree.
    Ok(())
}

/// Process a single FsRequest. Returns false if the loop should exit (Destroy).
/// `pool`, when present, is where a prepared read goes instead of this thread's
/// runtime — see `read_pool`. `None` keeps every read on the dispatcher, which
/// is what the lease tests and any non-mount driver want.
/// How a change of a name ended.
enum Changed {
    /// Done: what the name holds now.
    To(Option<DirentValue>),
    /// Refused: nothing written.
    Not,
    /// Failed, perhaps after writing.
    Unsure,
}

fn changed<T>(r: &Result<T>, to: impl FnOnce(&T) -> Option<DirentValue>) -> Changed {
    match r {
        Ok(v) => Changed::To(to(v)),
        Err(e) if autumn_fs::dir_lease::not_written(e) => Changed::Not,
        Err(_) => Changed::Unsure,
    }
}

/// What `dir/name` holds as stored, after a change of it (`None` when
/// `dir` is neither delegated nor asked for, or on a read error, which then
/// drops the set).
async fn stored_name(state: &mut FsState, peers: Option<&Peers>, dir: u64, name: &std::ffi::OsStr) -> Changed {
    match peers {
        // Asked for: only the name is logged, and read once the names are.
        Some(p) if p.deleg.is_on(dir) && !p.deleg.held(dir) => Changed::To(None),
        Some(p) if p.deleg.held(dir) => match dir::entry(state, dir, name).await {
            Ok(e) => Changed::To(e.and_then(|e| autumn_fs::schema::decode_dirent(&e.raw).ok())),
            Err(_) => Changed::Unsure,
        },
        _ => Changed::Not,
    }
}

/// A name of `parent` this mount changed: a delegated directory's set
/// follows, is dropped when the change may have landed unseen, and is
/// dropped when the write went out under anything but the delegation
/// (`deleg.rs`).
fn note_name(state: &FsState, peers: Option<&Peers>, parent: u64, name: &std::ffi::OsStr, done: Changed) {
    let Some(peers) = peers else { return };
    match done {
        Changed::To(value) => peers.deleg.changed(parent, name, value),
        Changed::Not => {}
        Changed::Unsure => peers.deleg.unsure(parent),
    }
    peers.deleg.check(state, parent);
}

/// A rename of this mount: both names as stored after it (a rename that
/// changed nothing included), for a directory delegated or asked for.
async fn note_renamed(
    state: &mut FsState,
    peers: Option<&Peers>,
    old_parent: u64,
    old_name: &std::ffi::OsStr,
    new_parent: u64,
    new_name: &std::ffi::OsStr,
    result: &Result<()>,
) {
    for (dir, name) in [(old_parent, old_name), (new_parent, new_name)] {
        let done = match changed(result, |_| None) {
            Changed::To(_) => stored_name(state, peers, dir, name).await,
            other => other,
        };
        note_name(state, peers, dir, name, done);
    }
}

fn autumn_fuse_deleg_on() -> bool {
    crate::params().dir_delegation.get()
}

fn dirent(ino: u64, kind: u8) -> Option<DirentValue> {
    Some(DirentValue { child_inode: ino, file_type: kind })
}

/// How long a blocking `flock` waits before asking again, and the ceiling it
/// backs off to: each ask is a lease round trip, and a compile holds its lock
/// for minutes.
const FLOCK_RETRY: Duration = Duration::from_millis(50);
const FLOCK_RETRY_MAX: Duration = Duration::from_millis(500);

/// One `flock` request (`file_lock`). Every table change and every lease call
/// for an inode is made here, on its shard's serial loop: parked on a task of
/// its own, a waiting request's grant could be given back by an unlock
/// running beside it. So a blocking request that cannot have the lock yet is
/// re-enqueued on its own shard after a pause, carrying its deadline; with no
/// queue to come back on (the tests, the binding) it waits in the loop.
async fn set_lk(
    state: &FsState,
    peers: Option<&Peers>,
    ino: u64,
    owner: u64,
    kind: Option<autumn_fs::file_lock::Kind>,
    deadline: Option<std::time::Instant>,
    wait: Duration,
    reply: Reply<()>,
) {
    use autumn_fs::file_lock::{self, Outcome};
    // 0 (what a fresh request carries) is the first pause.
    let mut wait = wait.max(FLOCK_RETRY);
    let cx = file_lock::Ctx::of(state);
    let Some(kind) = kind else {
        file_lock::unlock(&cx, ino, owner).await;
        reply.send(Ok(()));
        return;
    };
    loop {
        let why = match file_lock::lock(&cx, ino, owner, kind).await {
            Ok(Outcome::Granted) => {
                reply.send(Ok(()));
                return;
            }
            Ok(Outcome::WouldBlock { why }) => why,
            Err(e) => {
                reply.send(Err(e));
                return;
            }
        };
        let Some(at) = deadline else {
            reply.send(Err(anyhow!("EWOULDBLOCK: {why}")));
            return;
        };
        if std::time::Instant::now() >= at {
            reply.send(Err(anyhow!("EWOULDBLOCK: waited for a lock held elsewhere: {why}")));
            return;
        }
        let next = (wait * 2).min(FLOCK_RETRY_MAX);
        match peers.map(|p| p.own_queue().clone()) {
            Some(tx) => {
                let req = FsRequest::SetLk { ino, owner, kind: Some(kind), deadline: Some(at), wait: next, reply };
                compio::runtime::spawn(async move {
                    compio::time::sleep(wait).await;
                    crate::shard::forward(&tx, req);
                })
                .detach();
                return;
            }
            None => {
                compio::time::sleep(wait).await;
                wait = next;
            }
        }
    }
}

pub async fn handle_request(
    state: &mut FsState,
    req: FsRequest,
    pool: Option<&ReadPool>,
) -> bool {
    handle_request_in(state, req, pool, None).await
}

/// `handle_request` on one of a mount's shards: `peers` is where the part of
/// a name operation that belongs to another shard's inode goes (`shard.rs`).
pub async fn handle_request_in(
    state: &mut FsState,
    req: FsRequest,
    pool: Option<&ReadPool>,
    peers: Option<&Peers>,
) -> bool {
    // A delegated directory's local changes and its files not written yet
    // (`local.rs`).
    let req = match peers {
        Some(p) if autumn_fuse_deleg_on() => match crate::local::local(state, req, p).await {
            Some(req) => req,
            None => return true,
        },
        _ => req,
    };
    // One place for the MOUNT, so no handler here can forget. A pipelined
    // append flush leaves the inode's extent map missing its extents and its
    // bytes not yet durable, and only a contiguous write to that same inode may
    // proceed on that view (`write::write` plans purely from the buffer's own
    // offset and drains itself for every other shape). Everything else — reads,
    // stat, rename, unlink, fsync, readdir — waits here for a complete picture.
    //
    // This funnel is why `FsState::pipelined_writes` is set by the mount and
    // nothing else: the PyO3 `autumn.Fs` worker calls the core ops directly and
    // never passes through here, so a pipelined flush would be invisible to its
    // reads.
    //
    // Logging the error here is NOT how it gets reported — this drain runs
    // ahead of the fsync handler and would otherwise consume the only copy.
    // `drain_pending` sticks the failure to the inode. Until it is retired,
    // every `flush_inode` fails on it; only one marked `ToApplication` — FLUSH
    // (which the kernel sends on every `close()`) or FSYNC — retires it, while
    // the `BestEffort` callers, truncate among them, fail and leave it standing.
    // RELEASE is deliberately `BestEffort`: fuser drops a release error before
    // it reaches `close()`, so it may report but never consume.
    // A sweep touches only an inode this mount does not have open, which has
    // no pending flush; draining would only stall this shard's writers. A lock
    // reads and writes no inode state at all — not the extent map, not the
    // size — and a blocking one comes back here every retry, so draining for
    // it would stall every writer on this shard for as long as someone waits
    // for a lock.
    if !matches!(
        req,
        FsRequest::Write { .. } | FsRequest::Sweep { .. } | FsRequest::SetLk { .. } | FsRequest::RegainLk { .. }
    ) {
        if let Err(e) = write::drain_all_pending(state).await {
            tracing::warn!(error = %e, "pending append flush failed (fsync will report it)");
        }
    }
    match req {
        FsRequest::Init { reply } => {
            let result = init_root(state).await;
            // UNLINK-1: replay any unlink interrupted by a crash —
            // tombstoned inodes are unreachable by invariant, so the
            // sweep can delete their data unconditionally. Best-effort:
            // a failed sweep retries at the next mount.
            match autumn_fs::extent::sweep_unlink_tombstones(state).await {
                Ok(0) => {}
                Ok(n) => tracing::info!(reaped = n, "unlink tombstone sweep"),
                Err(e) => tracing::warn!("unlink tombstone sweep failed: {e}"),
            }
            let _ = reply.send(result);
        }
        FsRequest::Destroy => {
            // Delegated directories' batches first.
            if let Some(p) = peers {
                for dir in p.deleg.held_on(state.shard_of.map_or(0, |(_, me)| me)) {
                    if let Err(e) = crate::local::write_all(state, &p.deleg, dir).await {
                        tracing::warn!(dir, error = %format_args!("{e:#}"), "destroy: delegated batch");
                    }
                }
            }
            // Flush all dirty inodes before shutting down
            let dirty: Vec<u64> = state.dirty_inodes.iter().copied().collect();
            for ino in dirty {
                // Best-effort: this only logs, so it must not consume the
                // sticky record (`FlushReport`).
                if let Err(e) =
                    write::flush_inode(state, ino, write::FlushReport::BestEffort).await
                {
                    tracing::warn!(ino, error = %e, "destroy: flush failed");
                }
            }
            // A clean unmount gives its locks back, so another mount is not
            // refused for the rest of a TTL.
            autumn_fs::file_lock::give_back_all(&autumn_fs::file_lock::Ctx::of(state), |ino| state.owns(ino)).await;
            return false;
        }
        FsRequest::Lookup {
            parent,
            name,
            reply,
        } => {
            let found = match peers.and_then(|p| p.deleg.lookup(state, parent, &name)) {
                Some(local) => Ok(local.map(|d| d.child_inode)),
                None => dir::child(state, parent, &name).await,
            };
            match found {
                Ok(Some(ino)) => match peers.and_then(|p| p.owner_of(ino)) {
                    Some(owner) => shard::forward(owner, FsRequest::LookupInode { ino, reply }),
                    None => {
                        let result = dir::lookup_inode(state, ino).await.map(|meta| (inode_to_attr(ino, &meta), ino));
                        let _ = reply.send(result);
                    }
                },
                Ok(None) => {
                    let _ = reply.send(Err(anyhow!("ENOENT")));
                }
                Err(e) => {
                    let _ = reply.send(Err(e));
                }
            }
        }
        FsRequest::LookupInode { ino, reply } => {
            let result = dir::lookup_inode(state, ino).await.map(|meta| (inode_to_attr(ino, &meta), ino));
            let _ = reply.send(result);
        }
        FsRequest::Forget { ino, nlookup } => {
            if let Some(count) = state.lookup_count.get_mut(&ino) {
                *count = count.saturating_sub(nlookup);
                if *count == 0 {
                    state.lookup_count.remove(&ino);
                    // The kernel inode, and its pages, are gone.
                    state.page_cache_generation.remove(&ino);
                    state.meta_invalidated.borrow_mut().remove(&ino);
                    if let Some(pool) = pool {
                        pool.forget(ino);
                    }
                    // Evict from cache if not open
                    if let Some(is) = state.inodes.get(&ino) {
                        if is.open_count == 0 && !is.dirty {
                            state.inodes.remove(&ino);
                        }
                    }
                }
            }
        }
        FsRequest::GetAttr { ino, reply } => {
            let result = async {
                let meta = get_inode(state, ino).await?;
                Ok(inode_to_attr(ino, &meta))
            }
            .await;
            let _ = reply.send(result);
        }
        FsRequest::SetAttr {
            ino,
            mode,
            uid,
            gid,
            size,
            atime,
            mtime,
            reply,
        } => {
            // A size change of a segmented file this mount holds nothing on
            // (`open(O_TRUNC)` arrives as this SETATTR before the OPEN, and
            // `truncate(2)` never opens) runs under a WRITE lease taken for
            // the whole request, so the trailing inode put below is fenced
            // too, not only the truncate's own.
            let transient = match size {
                Some(_) => autumn_fs::segment::needs_transient_write(state, ino).await,
                None => Ok(false),
            };
            let transient = match transient {
                Ok(t) => t,
                Err(e) => {
                    let _ = reply.send(Err(e));
                    return true;
                }
            };
            if transient {
                if let Err(e) = autumn_fs::segment::hold_transient_write(state, ino).await {
                    let _ = reply.send(Err(e));
                    return true;
                }
            }
            let result = async {
                // Size first: the truncate writes its own meta, and the edits
                // below apply to the result rather than being overwritten by it.
                if let Some(s) = size {
                    write::truncate(state, ino, s).await?;
                }
                // Resolve a SetAttr time (explicit timestamp or "now").
                let time = |t: fuser::TimeOrNow| match t {
                    fuser::TimeOrNow::SpecificTime(st) => {
                        let d = st.duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
                        (d.as_secs() as i64, d.subsec_nanos())
                    }
                    fuser::TimeOrNow::Now => now_ts(),
                };
                let change = AttrChange { mode, uid, gid, atime: atime.map(time), mtime: mtime.map(time) };
                // A size change may hold a lease only for this request
                // (`transient`), so its other edits are written now.
                let meta = set_attr(state, ino, &change, size.is_none()).await?;
                Ok(inode_to_attr(ino, &meta))
            }
            .await;
            if transient {
                if result.is_err() {
                    // The cached map may name pages no put published, which
                    // the reclaim in the release is about to delete.
                    state.inodes.remove(&ino);
                    state.dirty_inodes.remove(&ino);
                }
                autumn_fs::segment::drop_transient_write(state, ino).await;
            }
            let _ = reply.send(result);
        }
        FsRequest::Mkdir {
            parent,
            name,
            mode,
            by,
            reply,
        } => {
            let made = dir::mkdir_by(state, parent, &name, mode, by).await;
            note_name(state, peers, parent, &name, changed(&made, |(ino, _)| dirent(*ino, DT_DIR)));
            let _ = reply.send(made.map(|(ino, meta)| inode_to_attr(ino, &meta)));
        }
        FsRequest::Rmdir {
            parent,
            name,
            reply,
        } => {
            // A removed directory delegated here is no longer answered for.
            if let Some(Some(child)) = peers.and_then(|p| p.deleg.lookup(state, parent, &name)) {
                if let Some(p) = peers {
                    crate::deleg::undelegate(state, child.child_inode, false, &p.deleg).await;
                }
            }
            let result = dir::rmdir(state, parent, &name).await;
            note_name(state, peers, parent, &name, changed(&result, |_| None));
            let _ = reply.send(result);
        }
        FsRequest::Readdir { ino, offset, reply } => {
            // One kernel reply buffer holds roughly a hundred entries; the
            // kernel asks again from the last offset for the rest.
            let result = match peers.and_then(|p| p.deleg.readdir(state, ino, offset, READDIR_BATCH)) {
                Some(local) => Ok(local),
                None => dir::readdir_bounded(state, ino, offset, READDIR_BATCH).await,
            };
            let _ = reply.send(result);
        }
        FsRequest::Rename {
            old_parent,
            old_name,
            new_parent,
            new_name,
            reply,
        } => {
            // A move out of or into another directory gives up the
            // delegations it touches: their sets live on other shards.
            if let Some(p) = peers.filter(|_| old_parent != new_parent) {
                for d in [old_parent, new_parent] {
                    if p.deleg.is_on(d) {
                        crate::deleg::undelegate(state, d, true, &p.deleg).await;
                    }
                }
            }
            // A replaced file loses a link: that belongs to its owner.
            if let Some(peers) = peers {
                let target = match peers.deleg.lookup(state, new_parent, &new_name) {
                    Some(local) => Ok(local.map(|d| d.child_inode)),
                    None => dir::child(state, new_parent, &new_name).await,
                };
                match target {
                    Ok(Some(t)) => {
                        if let Some(owner) = peers.owner_of(t) {
                            let req = FsRequest::RenameOwned { target: t, old_parent, old_name, new_parent, new_name, reply };
                            shard::forward(owner, req);
                            return true;
                        }
                    }
                    Ok(None) => {}
                    Err(e) => {
                        let _ = reply.send(Err(e));
                        return true;
                    }
                }
            }
            let result = dir::rename(state, old_parent, &old_name, new_parent, &new_name).await;
            note_renamed(state, peers, old_parent, &old_name, new_parent, &new_name, &result).await;
            let _ = reply.send(result);
        }
        FsRequest::RenameOwned {
            target: _,
            old_parent,
            old_name,
            new_parent,
            new_name,
            reply,
        } => {
            let result = dir::rename(state, old_parent, &old_name, new_parent, &new_name).await;
            note_renamed(state, peers, old_parent, &old_name, new_parent, &new_name, &result).await;
            let _ = reply.send(result);
        }
        FsRequest::Create {
            parent,
            name,
            mode,
            flags,
            by,
            reply,
        } => {
            let result = async {
                // The file-create KV steps live in the shared core
                // (`dir::create_at`); the lease, the `InodeState` cache and
                // the reply stay at the FUSE boundary. Create produces a
                // writable fd like Open, so it takes the write lease — beside
                // the create, not after it: the lease is an etcd write at the
                // manager, the create two PS writes, and nothing orders them
                // (a fresh inode, nobody else can ask for it). The name may
                // still publish before the grant, as it always did.
                let ino = alloc_inode(state).await?;
                let req_mode = lease_mode_for_open(flags);
                use lease::AcquireResult;
                let cluster = state.client.clone();
                let id = state.client_id.clone();
                let (created, acquired) = futures::join!(
                    dir::create_at_by(state, parent, &name, mode, ino, by),
                    lease::acquire(&cluster, &id, ino, req_mode)
                );
                let meta = match created {
                    Ok(meta) => meta,
                    Err(e) => {
                        if let Ok(AcquireResult::Granted(_)) = acquired {
                            if let Err(re) = lease::release(&cluster, &id, ino).await {
                                tracing::warn!(ino, error = %re, "create failed; releasing its lease failed, TTL revoke is the backstop");
                            }
                        }
                        return Err(e);
                    }
                };
                let acquired_version = match acquired {
                    Ok(AcquireResult::Granted(info)) => {
                        let mut slot = FuseLease {
                            writer_refs: 0,
                            reader_refs: 0,
                            mode: req_mode,
                            lease_epoch: info.version,
                            revoked: false,
                        };
                        slot.add_ref(req_mode);
                        state.held_leases.borrow_mut().insert(ino, slot);
                        info.version
                    }
                    // Not expected for a fresh inode; surfaced rather than
                    // owning a leaseless fd.
                    Ok(AcquireResult::Conflict { message }) => {
                        return Err(anyhow!("EBUSY: lease conflict on fresh ino {ino}: {message}"));
                    }
                    Ok(AcquireResult::RevokePending { eta }) => {
                        return Err(anyhow!("EBUSY: lease on fresh ino {ino} still pending after the wait ({eta:?})"));
                    }
                    Ok(AcquireResult::NotFound) => unreachable!("asked without the value"),
                    Err(e) => return Err(anyhow!("AcquireLease ino {}: {}", ino, e)),
                };
                // Cache the inode. Seed `cached_version`
                // with the just-acquired lease version so the next
                // Open(ino) on this mount's restart can detect a
                // cross-mount version bump.
                state.inodes.insert(
                    ino,
                    InodeState {
                        meta: meta.clone(),
                        write_epoch: 0,
                        write_buf: None,
                        pending_flushes: std::collections::VecDeque::new(),
                        flush_error: None,
                        dirty: false,
                        open_count: 1,
                        // A new file has no data yet: its first flush need not look.
                        extents: Some(Vec::new()),
                        cached_version: acquired_version,
                    },
                );
                state.note_open(ino, 1);
                // NOTE: `dir::create` already bumped `lookup_count[ino]`.
                let attr = inode_to_attr(ino, &meta);
                Ok((attr, ino)) // fh = ino for simplicity
            }
            .await;
            note_name(state, peers, parent, &name, changed(&result, |(_, ino)| dirent(*ino, DT_REG)));
            let _ = reply.send(result);
        }
        FsRequest::Link { ino, parent, name, reply } => {
            let result = dir::link(state, ino, parent, &name).await
                .map(|meta| inode_to_attr(ino, &meta));
            note_name(state, peers, parent, &name, changed(&result, |_| dirent(ino, DT_REG)));
            let _ = reply.send(result);
        }
        FsRequest::Symlink { parent, name, target, by, reply } => {
            let made = dir::symlink_by(state, parent, &name, &target, by).await;
            note_name(state, peers, parent, &name, changed(&made, |(ino, _)| dirent(*ino, DT_LNK)));
            let _ = reply.send(made.map(|(ino, meta)| inode_to_attr(ino, &meta)));
        }
        FsRequest::Readlink { ino, reply } => {
            let _ = reply.send(dir::readlink(state, ino).await);
        }
        FsRequest::Unlink {
            parent,
            name,
            reply,
        } => {
            // The link count, and the data if it was the last name, belong
            // to the inode's owner.
            if let Some(peers) = peers {
                let entry = match peers.deleg.lookup(state, parent, &name) {
                    Some(local) => Ok(local.map(|d| dir::Entry { ino: d.child_inode, raw: autumn_fs::schema::encode_dirent(&d) })),
                    None => dir::entry(state, parent, &name).await,
                };
                match entry {
                    Ok(Some(e)) => {
                        if let Some(owner) = peers.owner_of(e.ino) {
                            shard::forward(owner, FsRequest::UnlinkOwned { parent, name, entry: e, reply });
                        } else {
                            let result = dir::unlink_read(state, parent, &name, Some(e)).await;
                            note_name(state, Some(peers), parent, &name, changed(&result, |_| None));
                            let _ = reply.send(result);
                        }
                        return true;
                    }
                    Ok(None) => {
                        let _ = reply.send(Err(anyhow!("ENOENT")));
                        return true;
                    }
                    Err(e) => {
                        let _ = reply.send(Err(e));
                        return true;
                    }
                }
            }
            // M2: shared core owns the file-unlink KV steps
            // (dirent delete + nlink decrement + tombstoned data reap).
            let result = dir::unlink(state, parent, &name).await;
            let _ = reply.send(result);
        }
        FsRequest::UnlinkOwned { parent, name, entry, reply } => {
            let result = dir::unlink_read(state, parent, &name, Some(entry)).await;
            note_name(state, peers, parent, &name, changed(&result, |_| None));
            let _ = reply.send(result);
        }
        FsRequest::Sweep { ino, what } => {
            shard::sweep_one(state, ino, what).await;
        }
        FsRequest::Delegate { dir, ready } => {
            if let Some(p) = peers {
                crate::deleg::delegate(state, dir, ready, &p.deleg).await;
            }
        }
        FsRequest::Undelegate { dir, recalled } => {
            if let Some(p) = peers {
                crate::deleg::undelegate(state, dir, recalled, &p.deleg).await;
            }
        }
        FsRequest::DelegIdle { dir } => {
            if let Some(p) = peers {
                crate::deleg::idle(state, dir, &p.deleg).await;
            }
        }
        FsRequest::Barrier { reply } => {
            let _ = reply.send(Ok(()));
        }
        FsRequest::Adopt { ino, lookups, open } => {
            if lookups > 0 {
                *state.lookup_count.entry(ino).or_insert(0) += lookups;
            }
            if let Some(o) = open {
                state.inodes.insert(ino, crate::local::adopted_state(o));
            }
        }
        FsRequest::DelegCommit { dir, wait } => {
            if let Some(p) = peers {
                let r = match wait {
                    true => crate::local::write_all(state, &p.deleg, dir).await,
                    false => crate::local::start_batch(state, &p.deleg, dir, false),
                };
                if let Err(e) = r {
                    tracing::warn!(dir, error = %format_args!("{e:#}"), "delegated batch");
                }
            }
        }
        FsRequest::BatchDone { dir } => {
            if let Some(p) = peers {
                if let Err(e) = crate::local::finish_batch(state, &p.deleg, dir).await {
                    tracing::warn!(dir, error = %format_args!("{e:#}"), "delegated batch");
                }
            }
        }
        FsRequest::Open { ino, flags, reply } => {
            let result = async {
                // Fail-closed on
                // stale `notify_inval_inode`. If the most recent
                // kernel notify for this ino FAILED (sticky set
                // populated from the invalidation thread's outcomes),
                // drop any cached InodeState BEFORE the get_inode
                // reload so this Open's bookkeeping is built on fresh
                // attrs, and queue the kernel notify again. Its
                // outcome clears or keeps the sticky entry later; the
                // Open does not wait for it — waiting would hold this
                // loop while the notify waits on a read only this loop
                // can answer (`inval.rs`). Without this a transient
                // kernel EINVAL/EAGAIN strands the kernel page cache
                // on stale bytes despite our user-space lease state
                // being correct.
                let sticky_failed = {
                    let s = state.notify_inval_failed.borrow();
                    notify_inval_inode_failed_for(&s, ino)
                };
                if sticky_failed {
                    state.inodes.remove(&ino);
                    let invalidator = state.kernel_invalidator.borrow().clone();
                    if let Some(invalidator) = invalidator {
                        invalidator(ino);
                    }
                }
                // Ensure inode exists. A gone one is a stale handle, not a
                // missing path (`stale_handle`); anything else is itself.
                let open_meta = match get_inode(state, ino).await {
                    Ok(m) => m,
                    Err(e) => {
                        return Err(if record_is_absent(state, ino).await { stale_handle(ino) } else { e })
                    }
                };
                // It exists but no name leads to it, and no fd of ours does
                // either: a stale entry again (`nameless_inode`).
                if open_meta.nlink == 0 && !state.open_here.borrow().contains_key(&ino) {
                    return Err(nameless_inode(ino));
                }

                // AcquireLease BEFORE bumping the
                // local open_count so a conflicting writer surfaces
                // as `EBUSY` (mapped to ErrorKind::Other in
                // `err_to_errno`). Refcount the lease per-mount.
                let req_mode = lease_mode_for_open(flags);
                // What this Open must ask the manager for, if anything:
                //   - nothing, when this mount already holds a lease at least
                //     as strong as `req_mode` — including a READ open while
                //     this mount holds the WRITE lease. That pair is the
                //     ffmpeg-faststart shape (write fd held, same file reopened
                //     O_RDONLY to move the moov atom) and it used to be
                //     refused with EBUSY. Nothing needs saying: the manager
                //     lets readers coexist with a writer, and within one mount
                //     the write path keeps its own cache coherent.
                //   - an UPGRADE to WRITE, when read fds are open and the first
                //     write fd arrives. Same-client `acquire(WRITE)` is
                //     idempotent at the manager, so this is one round trip that
                //     either grants (bumping our epoch) or reports another
                //     client's writer as a conflict, exactly as a fresh open would.
                let mut needs_acquire = false;
                let lease_was_held;
                {
                    let mut m = state.held_leases.borrow_mut();
                    lease_was_held = m.get(&ino).is_some_and(|slot| !slot.revoked);
                    match m.get_mut(&ino) {
                        Some(slot) if slot.revoked => {
                            // The prior lease was revoked
                            // server-side; drop the stale entry and
                            // re-acquire. The client picks up a
                            // fresh `version` (and a fresh server-
                            // side epoch once lease_epoch is
                            // exposed to the SDK).
                            m.remove(&ino);
                            needs_acquire = true;
                        }
                        Some(slot) if req_mode == LEASE_MODE_WRITE && slot.writer_refs == 0 => {
                            // Upgrade: readers are open, this is the first
                            // writer. Count the fd only once the manager has
                            // granted, below.
                            needs_acquire = true;
                        }
                        Some(slot) => {
                            slot.add_ref(req_mode);
                        }
                        None => {
                            needs_acquire = true;
                        }
                    }
                }
                // Capture the post-acquire lease
                // version so the per-inode-cache branch below can
                // compare it against `InodeState.cached_version` and
                // force a reload on mismatch. `0` is the "no fresh
                // acquire happened this Open" sentinel — we keep the
                // cached InodeState untouched in that case (matching
                // pre-fix behavior; the version-mismatch check needs
                // a known-current version, which only the acquire
                // round-trip can produce).
                // The grant carries the inode as stored (`with_value`): read
                // after the grant, so a writer that closes later invalidates
                // this mount and one that closed earlier has published its
                // generation.
                let mut granted_meta = None;
                let acquired_version: u64 = if needs_acquire {
                    use lease::AcquireResult;
                    let cluster = state.client.clone();
                    let id = state.client_id.clone();
                    match lease::acquire_with_value(&cluster, &id, ino, req_mode).await {
                        Ok(AcquireResult::Granted(info)) => {
                            granted_meta = info.value.as_deref().map(autumn_fs::schema::decode_inode_meta);
                            // `entry`, not `insert`: on the upgrade path the
                            // slot already carries this mount's open read fds,
                            // and overwriting it would forget them — their
                            // RELEASEs would then underflow to zero and drop
                            // the lease while fds are still open.
                            let mut held = state.held_leases.borrow_mut();
                            let slot = held.entry(ino).or_insert(FuseLease {
                                writer_refs: 0,
                                reader_refs: 0,
                                mode: req_mode,
                                lease_epoch: info.version,
                                revoked: false,
                            });
                            slot.mode = req_mode;
                            slot.lease_epoch = info.version;
                            slot.revoked = false;
                            slot.add_ref(req_mode);
                            info.version
                        }
                        // Refused the writer slot: open anyway, under a read
                        // lease, and leave the write lease to the first byte.
                        Ok(AcquireResult::Conflict { message }) => {
                            let (version, value) =
                                defer_write_lease(state, ino, lease_was_held, &message).await?;
                            granted_meta = value.as_deref().map(autumn_fs::schema::decode_inode_meta);
                            version
                        }
                        Ok(AcquireResult::RevokePending { eta }) => {
                            let (version, value) = defer_write_lease(
                                state,
                                ino,
                                lease_was_held,
                                &format!("still pending after the wait ({eta:?})"),
                            )
                            .await?;
                            granted_meta = value.as_deref().map(autumn_fs::schema::decode_inode_meta);
                            version
                        }
                        // Deleted since this handle was looked up: no lease.
                        Ok(AcquireResult::NotFound) => return Err(stale_handle(ino)),
                        Err(e) => return Err(anyhow!("AcquireLease ino {}: {}", ino, e)),
                    }
                } else {
                    // Same mount, same fd-family reopen: we kept the
                    // refcount and the lease version is still in
                    // `held_leases[ino]`. Read it back so the
                    // cached-version check below works on EVERY
                    // Open, not just the AcquireLease path. Stale
                    // entries are revoked-checked above, so this
                    // version reflects the current grant.
                    state
                        .held_leases
                        .borrow()
                        .get(&ino)
                        .map(|s| s.lease_epoch)
                        .unwrap_or(0)
                };

                // A failed decode only costs the cached pages.
                let fresh_meta = match (lease_was_held, granted_meta) {
                    (false, Some(Ok(m))) => Some(m),
                    (false, Some(Err(e))) => {
                        tracing::warn!(ino, error = %e, "open: inode undecodable; dropping the page cache");
                        None
                    }
                    _ => None,
                };
                let fresh_generation = fresh_meta.as_ref().map(|m| m.generation);
                let keep_cache = open_keeps_page_cache(
                    sticky_failed,
                    lease_was_held,
                    state.page_cache_generation.get(&ino).copied(),
                    fresh_generation,
                );
                match fresh_generation {
                    Some(g) => {
                        state.page_cache_generation.insert(ino, g);
                    }
                    None if !lease_was_held => {
                        state.page_cache_generation.remove(&ino);
                    }
                    None => {}
                }

                // Now publish to the per-inode cache.
                // If a cached entry exists AND its `cached_version`
                // is older than the freshly-acquired lease version,
                // a different writer (likely a different mount) has
                // closed since this mount last cached the inode —
                // the cached `meta` / `extents` are stale; rebuild
                // them. `acquired_version == 0` means no fresh
                // acquire was issued this call (refcount > 1, no
                // revoke); keep the cached entry as-is in that
                // case (matches pre-fix behavior).
                let needs_reload = state
                    .inodes
                    .get(&ino)
                    .map(|is| inode_cache_needs_reload(is.cached_version, acquired_version))
                    .unwrap_or(false);
                if needs_reload {
                    tracing::info!(
                        ino,
                        cached = state.inodes.get(&ino).map(|is| is.cached_version).unwrap_or(0),
                        acquired = acquired_version,
                        "BUG-LEASE-7: stale cached InodeState; reloading"
                    );
                    state.inodes.remove(&ino);
                }
                if let Some(is) = state.inodes.get_mut(&ino) {
                    is.open_count += 1;
                    // Bump cached_version forward — if we entered
                    // this branch with `is.cached_version <
                    // acquired_version`, `needs_reload` would have
                    // dropped the entry. The remaining case is
                    // `cached_version >= acquired_version` (same
                    // mount, same generation, or transient acquire-
                    // skip path). Either way, take the max so a
                    // future Open's cached version is at least the
                    // version we've now committed to.
                    if acquired_version > is.cached_version {
                        is.cached_version = acquired_version;
                    }
                    // `fresh_meta` is the inode as the cluster has it now. A
                    // clean cached copy yields to it: the version rule above
                    // cannot see a change made under a manager that restarted
                    // (its versions start over), and this mount held no lease,
                    // so no writer close was pushed to it either.
                    if let (Some(m), false) = (fresh_meta, is.dirty) {
                        is.meta = m;
                        is.extents = None;
                    }
                } else {
                    let meta = match fresh_meta {
                        Some(m) => m,
                        None => get_inode(state, ino).await?,
                    };
                    state.inodes.insert(
                        ino,
                        InodeState {
                            meta,
                            write_epoch: 0,
                            write_buf: None,
                            pending_flushes: std::collections::VecDeque::new(),
                            flush_error: None,
                            dirty: false,
                            open_count: 1,
                            extents: None,
                            cached_version: acquired_version,
                        },
                    );
                }
                state.note_open(ino, 1);
                // ino is the file handle.
                Ok((ino, if keep_cache { FOPEN_KEEP_CACHE } else { 0 }))
            }
            .await;
            let _ = reply.send(result);
        }
        FsRequest::Read {
            ino,
            offset,
            size,
            fuse_reply,
        } => {
            // Two-phase, async-reply read:
            // - `prepare` under the dispatcher's `&mut state` (cheap routing
            //   lookups + inode cache hit, no real I/O);
            // - the plan goes to a read-pool worker thread when one exists, or
            //   to this runtime when none does;
            // - whoever executes it replies to fuser DIRECTLY via the shipped
            //   `ReplyData`, bypassing the std::mpsc reply hop.
            // The fuser kernel-channel reader thread is then free to read the
            // next /dev/fuse request immediately, so concurrent FUSE reads can
            // actually overlap.
            match read::prepare(state, ino, offset, size).await {
                Ok(plan) => {
                    // Inline data / EOF is already the answer. Handing it to a
                    // worker would buy a thread hop for a memcpy.
                    if let Some(inline) = plan.inline_result {
                        fuse_reply.data(&inline);
                        return true;
                    }
                    let actual_size = plan.actual_size;
                    // `prepare` just read the meta through `get_inode`, so this
                    // is the generation the prefetched blocks must match.
                    let generation = state.inodes.get(&ino).map(|is| is.meta.generation);
                    let prefetch_key = match (pool.and_then(|p| p.prefetch()), generation) {
                        (Some(_), Some(generation)) => Some((ino, generation, offset as u64)),
                        _ => None,
                    };
                    let job = ReadJob {
                        chunks: plan.chunks,
                        actual_size,
                        direct_read: plan.direct_read,
                        reply: fuse_reply,
                        prefetch_key,
                    };
                    // Back on this runtime when there is no pool, or when every
                    // worker's channel is closed (a dead thread). The job is
                    // handed back rather than dropped, so no read is answered
                    // EIO just because the pool would not take it.
                    let job = match pool {
                        Some(p) => p.submit(job).err(),
                        None => Some(job),
                    };
                    if let Some(job) = job {
                        let plan = read::ReadPlan {
                            inline_result: None,
                            actual_size: job.actual_size,
                            client: state.client.clone(),
                            chunks: job.chunks,
                            direct_read: job.direct_read,
                        };
                        let fuse_reply = job.reply;
                        compio::runtime::spawn(async move {
                            // BOUNDED. A READ answers the kernel through its own
                            // `ReplyData`, outside the `bridge::Deadlines` that
                            // bound every other op, so nothing else ends a
                            // fetch the cluster never answers.
                            //
                            // FUSE has no timeout of its own. A read that never
                            // answers parks its caller in uninterruptible sleep
                            // permanently — unkillable, holding whatever locks it
                            // held — and if that caller is a container runtime
                            // thread stat-ing a path, the whole node stops being
                            // able to start containers. An unreachable manager or
                            // a stalled extent read must degrade to EIO, not to a
                            // wedged node.
                            match compio::time::timeout(reply_timeout(), read::execute(plan)).await {
                                Ok(Ok(data)) => fuse_reply.data(&data),
                                Ok(Err(e)) => {
                                    tracing::warn!(error = %e, "fuse read execute failed");
                                    fuse_reply.error(libc::EIO);
                                }
                                Err(_) => {
                                    tracing::warn!(
                                        timeout_secs = reply_timeout().as_secs(),
                                        "fuse read timed out — replying EIO"
                                    );
                                    fuse_reply.error(libc::EIO);
                                }
                            }
                        })
                        .detach();
                    }
                    // After the READ is on its way, so planning never delays it.
                    if let Some(pool) = pool {
                        prefetch_ahead(state, pool, ino, offset as u64, actual_size as u64).await;
                    }
                }
                Err(e) => {
                    let errno = if e.to_string().contains("not found") {
                        libc::ENOENT
                    } else {
                        libc::EIO
                    };
                    fuse_reply.error(errno);
                }
            }
        }
        FsRequest::Write {
            ino,
            offset,
            data,
            reply,
        } => {
            // Refuse writes whose lease its
            // partition has already revoked (sticky `revoked` flag on
            // `FuseLease`, set by the per-mount invalidation poll
            // loop at the moment the LeaseRevoked event was
            // observed — see `evict_revoked_held_leases`). Without
            // it the Write arm drops through unconditionally, so the
            // stale fd's bytes race past the revoke and co-mingle
            // with the new writer's view. The partitions' lease
            // check on every write is what makes the same guard
            // hold on the PS side; this is the client-side
            // fail-fast.
            let lease_check = {
                let held = state.held_leases.borrow();
                check_write_allowed(&held, ino)
            };
            let result = match lease_check {
                Ok(()) => write::write(state, ino, offset, &data).await,
                // The open was refused the writer slot and holds a read lease
                // and nothing more. This is the first byte, so take the write
                // lease now; the refusal it can return is the EBUSY that used
                // to come out of `open`, where a lock file could not survive it.
                Err(NO_WRITE_LEASE) => {
                    async {
                        write::ensure_write_lease(state, ino).await?;
                        write::write(state, ino, offset, &data).await
                    }
                    .await
                }
                Err(reason) => Err(anyhow!(
                    "EIO: write refused on ino {}: lease {}",
                    ino,
                    reason
                )),
            };
            let _ = reply.send(result);
        }
        FsRequest::Flush { ino, reply } => {
            let result = write::flush_inode(state, ino, write::FlushReport::ToApplication).await;
            let _ = reply.send(result);
        }
        FsRequest::SetLk { ino, owner, kind, deadline, wait, reply } => {
            set_lk(state, peers, ino, owner, kind, deadline, wait, reply).await;
        }
        FsRequest::RegainLk { ino } => {
            autumn_fs::file_lock::regain(&autumn_fs::file_lock::Ctx::of(state), ino).await;
        }
        FsRequest::Release {
            ino,
            flags,
            flush,
            reply,
        } => {
            let result = async {
                // Writer-release MUST happen AFTER dirty data is
                // flushed. The kernel's `flush: bool` argument is
                // unreliable — close-with-error paths and some
                // app patterns pass false even when buffers are
                // dirty.
                //
                // When the lease was
                // server-side revoked (sticky `revoked` flag),
                // we ALSO must flush even with kernel `flush=false`
                // AND refcount > 1, because the entry is going
                // away regardless (we drop revoked entries
                // unconditionally so a subsequent Open re-acquires
                // a fresh lease). Dropping the entry without
                // flushing silently loses the dirty buffer.
                // `compute_release_action` is the pure-fn that
                // captures all three signals (kernel_flush /
                // refcount-1 / revoked) into one decision tuple;
                // see its doc for the `propagate_flush_err` nuance.
                // The kernel echoes the fd's open flags on RELEASE, which is
                // what says whether this close ends a writer or a reader.
                let role = lease_mode_for_open(flags);
                // The mount's last fd of the file, whatever its lease slot
                // says (`FsState::open_here`).
                let last_close = state.note_close(ino);
                let action = {
                    let held = state.held_leases.borrow();
                    compute_release_action(&held, ino, flush, role)
                };
                // A flush error bound for the kernel is DEFERRED to the end of
                // this block, not returned from the middle of it. An early
                // return skips the `open_count` decrement, the cache eviction,
                // the `held_leases` refcount and `lease::release` below — and
                // fuser sends exactly ONE release per open, so nothing ever
                // comes back to finish the job: the write lease keeps being
                // heartbeated and every other writer gets `WriteConflict` for
                // the life of the mount.
                //
                // The skip predates this change, and it was never self-healing:
                // `compute_release_action` derives `must_drop_entry` from
                // `slot.refcount <= 1` taken BEFORE the decrement, and the
                // decrement is itself inside the skipped teardown. So one
                // skipped release offsets the refcount by one permanently —
                // the next Open takes it to 2, that release to 1, and
                // `must_drop_entry` is never true again, so `lease::release`
                // is never called for the life of the mount. What this change
                // alters is only how often the skip is reached: RELEASE used to
                // CONSUME the record, so a later release found nothing and took
                // the normal path; now the record stands by design.
                let mut deferred_flush_err: Option<anyhow::Error> = None;
                // Revoked or not: a failed flush leaves a cached map no put
                // published, which matters below once the lease is gone.
                let mut flush_failed = false;
                if action.must_flush {
                    // ALWAYS BestEffort — including when `propagate_flush_err`
                    // is set. RELEASE does reply with an error, but fuser's
                    // contract is explicit that "error values are not returned
                    // to close() or munmap() which triggered the release": the
                    // kernel drops it, nobody is told, so this site has no
                    // right to consume the sticky record.
                    //
                    // FUSE_FLUSH is the caller that can deliver it (it runs on
                    // every close(), and per fuser one reason it exists is "if
                    // the filesystem wants to return write errors"). But that
                    // is not a guarantee to lean on — the same doc warns
                    // filesystems "shouldn't assume that flush will always be
                    // called after some writes, or that it will be called at
                    // all". Consuming here on the strength of that assumption
                    // is precisely the hole this record exists to close.
                    if let Err(e) =
                        write::flush_inode(state, ino, write::FlushReport::BestEffort).await
                    {
                        flush_failed = true;
                        if action.propagate_flush_err {
                            deferred_flush_err = Some(e);
                        } else {
                            // Revoked-flush is best-effort: log and
                            // continue so we still drop the held_lease
                            // entry. The bytes fence at the PS via
                            // lease epoch stamping; surfacing EIO here would
                            // confuse a legit next-Open + retry.
                            tracing::warn!(
                                ino,
                                error = %e,
                                "R2-P0 #2: revoked-flush failed; continuing to drop entry"
                            );
                        }
                    }
                }
                // A write fd closing after a clean flush: the kernel's pages
                // hold what this mount wrote under its write lease, and the
                // generation it just published names that content — so the
                // next lease-less Open can keep them.
                if role == LEASE_MODE_WRITE && !flush_failed {
                    if let Some(is) = state.inodes.get(&ino).filter(|is| !is.dirty) {
                        state.page_cache_generation.insert(ino, is.meta.generation);
                    }
                }
                if let Some(is) = state.inodes.get_mut(&ino) {
                    is.open_count = is.open_count.saturating_sub(1);
                    // Nobody reads through this mount any more (an mmap holds
                    // its file, so RELEASE comes after the munmap).
                    if is.open_count == 0 {
                        if let Some(pool) = pool {
                            pool.forget(ino);
                        }
                    }
                    // Evict from cache if no longer open and not dirty
                    if is.open_count == 0
                        && !is.dirty
                        && state.lookup_count.get(&ino).copied().unwrap_or(0) == 0
                    {
                        state.inodes.remove(&ino);
                    }
                }
                // Refcount the lease; only the 1→0 transition
                // OR a revoked entry fires ReleaseLease.
                // Best-effort — a failed release is recovered by
                // the partition's lease TTL (≤ 30s window).
                let release_now = {
                    let mut m = state.held_leases.borrow_mut();
                    match m.get_mut(&ino) {
                        Some(slot) => {
                            slot.drop_ref(role);
                            // Drop the entry on 1→0 OR if revoked
                            // (revoked entries are not recoverable
                            // — the partition already gave the
                            // lease to someone else).
                            if action.must_drop_entry {
                                m.remove(&ino);
                                true
                            } else {
                                false
                            }
                        }
                        None => false,
                    }
                };
                // Last write fd closed, read fds still open: hand the writer
                // slot back and re-register as a reader. The manager keeps ONE
                // writer per inode, so holding it for a `tail -f` that outlives
                // the writing process would block every other mount's writer
                // until that reader closed.
                //
                // ONLY when the flush above actually succeeded. The write lease
                // is what makes this mount's leftover state safe to retry, and
                // a failed flush leaves plenty: `flush_inode` zeroes the write
                // buffer's length BEFORE `write_region`, so the bytes are gone
                // while `dirty` stays set and `meta.size` still covers them —
                // and every later flush (periodic sync, the reader fd's own
                // FLUSH and RELEASE) will put that size again. Hand the slot
                // back with that pending, and another mount can take the
                // writer, append, and then have this mount's stale size land on
                // top of its work — after which the next grow's
                // `clean_beyond_eof` deletes the extents past it. So a failed
                // flush KEEPS the write lease (pre-change behaviour): the slot
                // goes back when the last read fd closes, whose RELEASE flushes
                // again, and until then `mode` stays WRITE so the retry is
                // fence-stamped instead of ANON.
                if action.downgrade_to_read && !release_now && deferred_flush_err.is_none() {
                    let cluster = state.client.clone();
                    let id = state.client_id.clone();
                    match lease::release(&cluster, &id, ino).await {
                        Ok(_) => {
                            // The manager has taken the writer slot back, so
                            // this mount must stop claiming it IMMEDIATELY —
                            // `write_lease_for` reads `mode`, and a stale WRITE
                            // here would stamp a fencing epoch the mount no
                            // longer owns. Done before the re-acquire so the
                            // re-acquire failing cannot leave the claim behind.
                            if let Some(slot) = state.held_leases.borrow_mut().get_mut(&ino) {
                                slot.mode = LEASE_MODE_READ;
                            }
                        }
                        Err(e) => tracing::warn!(
                            ino,
                            error = %e,
                            "lease downgrade: release failed; this mount keeps the writer slot \
                             until its last read fd closes"
                        ),
                    }
                    match lease::acquire(&cluster, &id, ino, LEASE_MODE_READ).await {
                        Ok(lease::AcquireResult::Granted(info)) => {
                            if let Some(slot) = state.held_leases.borrow_mut().get_mut(&ino) {
                                slot.mode = LEASE_MODE_READ;
                                slot.lease_epoch = info.version;
                            }
                            tracing::info!(
                                ino,
                                lease_epoch = info.version,
                                "lease downgrade: writer slot released, read lease kept"
                            );
                        }
                        // The read lease is a coherence courtesy, not a
                        // correctness gate: reads are served fresh and the
                        // writer slot — the part that matters — is already
                        // handed back. Leave the entry's refcounts alone so
                        // the remaining fds still release cleanly.
                        Ok(other) => tracing::warn!(
                            ino,
                            ?other,
                            "lease downgrade: re-acquire as reader not granted"
                        ),
                        Err(e) => tracing::warn!(
                            ino,
                            error = %e,
                            "lease downgrade: re-acquire as reader failed"
                        ),
                    }
                }
                if release_now {
                    let cluster = state.client.clone();
                    let id = state.client_id.clone();
                    if let Err(e) = lease::release(&cluster, &id, ino).await {
                        tracing::warn!(
                            ino,
                            error = %e,
                            "ReleaseLease failed; TTL revoke is the backstop"
                        );
                    }
                    // A segmented change is published only under the WRITE
                    // lease that covered its new objects, and that lease is
                    // gone now. A cached map the failed flush never published
                    // names objects the reclaim below deletes: drop it, so the
                    // next open reads the map from KV.
                    if flush_failed
                        && state.inodes.get(&ino).is_some_and(|is| is.meta.segments.is_some())
                    {
                        state.inodes.remove(&ino);
                        state.dirty_inodes.remove(&ino);
                    }
                    if last_close && state.segment_garbage.contains(&ino) && !state.unlinked_open.borrow().contains(&ino) {
                        if let Err(e) = autumn_fs::segment::reclaim_live(state, ino).await {
                            tracing::warn!(ino, error = %e, "segment reclaim at last close failed; the sweep retries");
                        }
                    }
                }
                // The mount's last close of a file unlinked while open: its
                // data can go now, unless another client still holds it — then
                // the tombstone stays for the periodic sweep. By the open
                // count, not the lease slot, which can be gone before (a lost
                // poll) or at an earlier close (revoked).
                if last_close && state.unlinked_open.borrow_mut().remove(&ino) {
                    if let Err(e) = autumn_fs::extent::reclaim_unreachable(state, ino).await {
                        tracing::warn!(ino, error = %e, "reclaim at last close failed; the sweep retries");
                    }
                }
                // Now that every teardown step above has run, hand the kernel
                // the flush error if there was one.
                match deferred_flush_err {
                    Some(e) => Err(e),
                    None => Ok(()),
                }
            }
            .await;
            let _ = reply.send(result);
        }
        // Name changes are written before they are answered, but those of
        // a delegated directory (`local.rs`).
        FsRequest::FsyncDir { reply, .. } => {
            let _ = reply.send(Ok(()));
        }
        FsRequest::Fsync {
            ino,
            datasync: _,
            reply,
        } => {
            let result = write::flush_inode(state, ino, write::FlushReport::ToApplication).await;
            let _ = reply.send(result);
        }
        FsRequest::Statfs { reply } => {
            // statfs is rare (a `df` invocation), so an inline manager call is
            // fine — but BOUND it so a slow or down manager cannot hang the
            // syscall. What the answer is mapped to, and why the factor is
            // measured rather than assumed, is in `statfs.rs`; an answer that
            // does not arrive repeats the last one that did.
            let data = match compio::time::timeout(
                std::time::Duration::from_secs(2),
                state.client.cluster_df(),
            )
            .await
            {
                Ok(Ok(r)) => crate::statfs::map(&r),
                _ => crate::statfs::recall(),
            };
            let _ = reply.send(Ok(data));
        }
    }
    true // continue processing
}

#[cfg(test)]
mod page_cache_tests {
    use super::open_keeps_page_cache;

    /// The decision table without a cluster; `fuse_page_cache.rs` drives it
    /// end to end.
    #[test]
    fn keep_only_what_a_lease_or_a_matching_generation_vouches_for() {
        // (sticky, held, recorded, fresh) -> keep
        let table = [
            (false, true, None, None, true),
            (true, true, Some(3), None, false),
            (false, false, Some(3), Some(3), true),
            (false, false, Some(3), Some(4), false),
            (false, false, None, Some(3), false),
            (false, false, Some(3), None, false), // generation unreadable
            (true, false, Some(3), Some(3), false),
        ];
        for (sticky, held, recorded, fresh, want) in table {
            assert_eq!(
                open_keeps_page_cache(sticky, held, recorded, fresh),
                want,
                "sticky={sticky} held={held} recorded={recorded:?} fresh={fresh:?}"
            );
        }
    }
}

#[cfg(test)]
mod r2_p0_2_3_lease_check_tests {
    //! Pure-fn reproductions for the
    //! Write/Release lease-revoke checks.

    use super::{check_write_allowed, compute_release_action, ReleaseAction};
    use autumn_fs::state::FuseLease;
    use autumn_rpc::lease_rpc::{MODE_READ as LEASE_MODE_READ, MODE_WRITE as LEASE_MODE_WRITE};
    use std::collections::HashMap;

    /// `refcount` fds, all in `mode`'s role — the single-role shape the
    /// pre-split tests described. Mixed-role cases build the struct directly.
    fn lease(mode: u8, refcount: u32, revoked: bool) -> FuseLease {
        let writer = mode == LEASE_MODE_WRITE;
        FuseLease {
            writer_refs: if writer { refcount } else { 0 },
            reader_refs: if writer { 0 } else { refcount },
            mode,
            lease_epoch: 1,
            revoked,
        }
    }

    // ── check_write_allowed ────────────────────────────────────

    #[test]
    fn write_with_active_writer_lease_is_allowed() {
        let mut held = HashMap::new();
        held.insert(7, lease(LEASE_MODE_WRITE, 1, false));
        assert_eq!(check_write_allowed(&held, 7), Ok(()));
    }

    #[test]
    fn write_with_revoked_lease_is_refused() {
        // KEY ASSERTION: a held entry whose lease was
        // revoked server-side must NOT let writes through.
        let mut held = HashMap::new();
        held.insert(7, lease(LEASE_MODE_WRITE, 1, true));
        assert_eq!(check_write_allowed(&held, 7), Err("revoked"));
    }

    #[test]
    fn write_with_read_only_lease_is_refused() {
        let mut held = HashMap::new();
        held.insert(7, lease(LEASE_MODE_READ, 1, false));
        assert_eq!(check_write_allowed(&held, 7), Err("wrong mode"));
    }

    #[test]
    fn write_without_any_lease_is_refused() {
        let held = HashMap::new();
        assert_eq!(check_write_allowed(&held, 7), Err("no lease"));
    }

    // ── dual-open (writer + reader on the same inode) ──────────

    /// One process holding a write fd and a read fd on the same file is
    /// ffmpeg's MP4 faststart, and it must be a permitted state, not EBUSY.
    /// A read fd opened alongside the writer does not touch `writer_refs`, so
    /// writes keep flowing on the write fd.
    #[test]
    fn a_reader_opened_alongside_a_writer_does_not_disturb_the_write_path() {
        let mut held = HashMap::new();
        let mut slot = lease(LEASE_MODE_WRITE, 1, false);
        slot.add_ref(LEASE_MODE_READ); // the faststart reopen
        assert_eq!((slot.writer_refs, slot.reader_refs), (1, 1));
        held.insert(7, slot);
        assert_eq!(check_write_allowed(&held, 7), Ok(()));
    }

    /// Closing the read fd of a writer+reader pair is an ordinary release:
    /// the writer is untouched, nothing is flushed on its behalf, and the
    /// lease stays exactly as it was.
    #[test]
    fn closing_the_reader_of_a_dual_open_leaves_the_writer_alone() {
        let mut held = HashMap::new();
        let mut slot = lease(LEASE_MODE_WRITE, 1, false);
        slot.add_ref(LEASE_MODE_READ);
        held.insert(7, slot);
        let action = compute_release_action(&held, 7, false, LEASE_MODE_READ);
        assert_eq!(
            action,
            ReleaseAction {
                must_flush: false,
                must_drop_entry: false,
                downgrade_to_read: false,
                propagate_flush_err: true,
            }
        );
    }

    /// Closing the WRITE fd while a read fd remains must flush first and then
    /// downgrade. Flush, because after the downgrade this mount may no longer
    /// write; downgrade, because the manager keeps ONE writer per inode and a
    /// surviving reader (`tail -f`) would otherwise hold that slot against
    /// every other mount's writer.
    #[test]
    fn closing_the_writer_of_a_dual_open_flushes_then_downgrades() {
        let mut held = HashMap::new();
        let mut slot = lease(LEASE_MODE_WRITE, 1, false);
        slot.add_ref(LEASE_MODE_READ);
        held.insert(7, slot);
        let action = compute_release_action(&held, 7, false, LEASE_MODE_WRITE);
        assert_eq!(
            action,
            ReleaseAction {
                must_flush: true,
                must_drop_entry: false,
                downgrade_to_read: true,
                propagate_flush_err: true,
            }
        );
    }

    /// A write fd opened while another client held the writer slot sits on a
    /// READ lease until its first byte. The write path must name that state
    /// rather than let it reach `write_lease_for`, which with `mode` not WRITE
    /// stamps ANON and tells the partition to skip fencing.
    #[test]
    fn a_write_fd_with_no_write_lease_is_refused() {
        let mut held = HashMap::new();
        let mut slot = lease(LEASE_MODE_READ, 0, false);
        slot.add_ref(LEASE_MODE_WRITE); // open(O_RDWR), writer slot refused
        assert_eq!((slot.writer_refs, slot.reader_refs, slot.mode), (1, 0, LEASE_MODE_READ));
        assert_eq!(check_write_allowed(&held, 7), Err("no lease"));
        held.insert(7, slot);
        assert_eq!(check_write_allowed(&held, 7), Err("no write lease"));
    }

    /// Once the first byte takes the write lease, the same slot writes.
    #[test]
    fn the_deferred_slot_writes_once_it_holds_the_lease() {
        let mut held = HashMap::new();
        let mut slot = lease(LEASE_MODE_READ, 0, false);
        slot.add_ref(LEASE_MODE_WRITE);
        slot.mode = LEASE_MODE_WRITE; // what `ensure_write_lease` does
        slot.lease_epoch = 9;
        held.insert(7, slot);
        assert_eq!(check_write_allowed(&held, 7), Ok(()));
    }

    /// Closing a deferred write fd with readers left must NOT downgrade: there
    /// is no writer slot to hand back, and the release + re-acquire would drop
    /// the readers' own lease and ask for it again for nothing.
    #[test]
    fn closing_a_deferred_writer_does_not_downgrade() {
        let mut held = HashMap::new();
        let mut slot = lease(LEASE_MODE_READ, 1, false); // a read fd
        slot.add_ref(LEASE_MODE_WRITE); // the deferred write fd
        held.insert(7, slot);
        let action = compute_release_action(&held, 7, false, LEASE_MODE_WRITE);
        assert_eq!(
            action,
            ReleaseAction {
                // Still flushed: `last_writer` does not depend on the lease.
                must_flush: true,
                must_drop_entry: false,
                downgrade_to_read: false,
                propagate_flush_err: true,
            }
        );
    }

    /// A revoked lease is dropped whole, never downgraded: its partition has
    /// already handed the inode to someone else, so re-acquiring a read lease
    /// here would resurrect state that no longer exists.
    #[test]
    fn a_revoked_dual_open_drops_instead_of_downgrading() {
        let mut held = HashMap::new();
        let mut slot = lease(LEASE_MODE_WRITE, 1, true);
        slot.add_ref(LEASE_MODE_READ);
        held.insert(7, slot);
        let action = compute_release_action(&held, 7, false, LEASE_MODE_WRITE);
        assert!(action.must_flush);
        assert!(action.must_drop_entry);
        assert!(!action.downgrade_to_read);
    }

    /// After the downgrade the mount holds only read fds, so a stray write on
    /// the closed fd must be refused rather than ride the read lease.
    #[test]
    fn after_a_downgrade_writes_are_refused() {
        let mut held = HashMap::new();
        let mut slot = lease(LEASE_MODE_WRITE, 1, false);
        slot.add_ref(LEASE_MODE_READ);
        slot.drop_ref(LEASE_MODE_WRITE);
        slot.mode = LEASE_MODE_READ;
        held.insert(7, slot);
        assert_eq!(check_write_allowed(&held, 7), Err("wrong mode"));
    }

    /// The full faststart sequence: open(W), open(R), close(R), close(W).
    /// Every step's decision is pinned, because the bug was that step two was
    /// refused outright.
    #[test]
    fn the_faststart_open_close_sequence_holds_its_refcounts() {
        let mut slot = FuseLease {
            writer_refs: 0,
            reader_refs: 0,
            mode: LEASE_MODE_WRITE,
            lease_epoch: 1,
            revoked: false,
        };
        slot.add_ref(LEASE_MODE_WRITE); // open(W)
        slot.add_ref(LEASE_MODE_READ); // open(R) — used to be EBUSY
        assert_eq!((slot.writer_refs, slot.reader_refs, slot.total_refs()), (1, 1, 2));

        let mut held = HashMap::new();
        held.insert(7, slot);
        // close(R): ordinary, nothing to tell the manager.
        let a = compute_release_action(&held, 7, false, LEASE_MODE_READ);
        assert!(!a.must_drop_entry && !a.downgrade_to_read);
        held.get_mut(&7).unwrap().drop_ref(LEASE_MODE_READ);

        // close(W): last fd of any kind — flush and release the lease.
        let b = compute_release_action(&held, 7, false, LEASE_MODE_WRITE);
        assert_eq!(
            b,
            ReleaseAction {
                must_flush: true,
                must_drop_entry: true,
                downgrade_to_read: false,
                propagate_flush_err: true,
            }
        );
        held.get_mut(&7).unwrap().drop_ref(LEASE_MODE_WRITE);
        assert_eq!(held.get(&7).unwrap().total_refs(), 0);
    }

    // ── compute_release_action ─────────────────────────────────

    #[test]
    fn release_normal_last_refcount_flushes_and_drops() {
        let mut held = HashMap::new();
        held.insert(7, lease(LEASE_MODE_WRITE, 1, false));
        let action = compute_release_action(&held, 7, false, LEASE_MODE_WRITE);
        assert_eq!(action, ReleaseAction {
            must_flush: true,
            must_drop_entry: true,
            // Nothing is left to downgrade to — the entry goes away whole.
            downgrade_to_read: false,
            propagate_flush_err: true,
        });
    }

    #[test]
    fn release_normal_non_last_refcount_no_flush() {
        let mut held = HashMap::new();
        held.insert(7, lease(LEASE_MODE_WRITE, 3, false));
        let action = compute_release_action(&held, 7, false, LEASE_MODE_WRITE);
        assert_eq!(action, ReleaseAction {
            must_flush: false,
            must_drop_entry: false,
            downgrade_to_read: false,
            propagate_flush_err: true,
        });
    }

    #[test]
    fn release_kernel_flush_true_always_flushes() {
        let mut held = HashMap::new();
        held.insert(7, lease(LEASE_MODE_WRITE, 3, false));
        let action = compute_release_action(&held, 7, true, LEASE_MODE_WRITE);
        assert!(action.must_flush);
        assert!(!action.must_drop_entry, "kernel-flush alone doesn't drop the entry");
    }

    #[test]
    fn release_revoked_entry_flushes_and_drops_even_at_high_refcount() {
        // KEY ASSERTION: a revoked entry MUST flush
        // before drop even when refcount > 1 and kernel flush=false.
        // Pre-fix the original "release_now_pred = refcount==1"
        // would skip the flush and the dirty buffer would be lost
        // on the eventual drop.
        let mut held = HashMap::new();
        held.insert(7, lease(LEASE_MODE_WRITE, 3, true));
        let action = compute_release_action(&held, 7, false, LEASE_MODE_WRITE);
        assert_eq!(action, ReleaseAction {
            must_flush: true,
            must_drop_entry: true,
            // A revoked entry is dropped whole; re-acquiring a read lease for
            // it would resurrect state the manager has already reassigned.
            downgrade_to_read: false,
            propagate_flush_err: false,
        });
    }

    #[test]
    fn release_revoked_flush_err_does_not_propagate() {
        // A revoked entry's flush is best-effort: the bytes will
        // fence at the PS via lease epoch stamping. Surfacing the err to the kernel would mask
        // the legit next-Open-after-revoke retry path.
        let mut held = HashMap::new();
        held.insert(7, lease(LEASE_MODE_WRITE, 1, true));
        let action = compute_release_action(&held, 7, false, LEASE_MODE_WRITE);
        assert!(!action.propagate_flush_err);
    }

    #[test]
    fn release_no_entry_honors_kernel_flush_only() {
        // Pre-Open Release (rare but possible on some kernel
        // close-with-error paths) — no entry to drop, no lease
        // bookkeeping; just honor kernel flush as before.
        let held = HashMap::new();
        let action = compute_release_action(&held, 7, true, LEASE_MODE_WRITE);
        assert_eq!(action, ReleaseAction {
            must_flush: true,
            must_drop_entry: false,
            downgrade_to_read: false,
            propagate_flush_err: true,
        });
        let action2 = compute_release_action(&held, 7, false, LEASE_MODE_WRITE);
        assert!(!action2.must_flush);
    }
}

#[cfg(test)]
mod bug_lease_6_notify_fail_closed_tests {
    //! The sticky-set predicate
    //! the Open arm checks. How notify outcomes mark and clear the
    //! set is tested in `inval.rs`.

    
    

}

#[cfg(test)]
mod bug_lease_7_open_cache_version_tests {
    //! Pure-fn / driving tests
    //! for `inode_cache_needs_reload`. The Open arm wires this
    //! against (cached_version, acquired_version) on every Open;
    //! a `true` return drops the cached InodeState and forces
    //! `get_inode` to repopulate. Mirror of ioring's
    //! lease-version staleness check.

    use super::inode_cache_needs_reload;

    #[test]
    fn equal_version_does_not_reload() {
        // Common Open path: same mount, same fd-family reopen,
        // version unchanged → keep the cached state.
        assert!(!inode_cache_needs_reload(7, 7));
    }

    #[test]
    fn higher_cache_does_not_reload() {
        // Shouldn't happen in practice (acquired is monotonic),
        // but be defensive: a cached version GREATER than the
        // acquired version is NOT stale (no version regression
        // implied — could be a stale read of held_leases on a
        // multi-step race). The strict `<` rule keeps the
        // helper from spuriously reloading.
        assert!(!inode_cache_needs_reload(10, 7));
    }

    #[test]
    fn lower_cache_with_nonzero_acquired_reloads() {
        // KEY ASSERTION: another mount wrote + closed, manager
        // bumped version 7 → 8, this mount's Open acquires
        // version 8 but its cached InodeState was last refetched
        // when version was 7. MUST reload.
        assert!(inode_cache_needs_reload(7, 8));
    }

    #[test]
    fn zero_acquired_does_not_reload() {
        // The Open arm's "I didn't observe a fresh version this
        // call" sentinel — same-mount Open without re-acquire
        // AND `held_leases[ino]` was absent. The helper returns
        // `false` so the existing cached entry stays untouched
        // (matches pre-fix behavior; never makes things worse).
        assert!(!inode_cache_needs_reload(5, 0));
        assert!(!inode_cache_needs_reload(0, 0));
    }
}
