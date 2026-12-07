//! Inode metadata operations: getattr, setattr, create, unlink.
//!
//! All functions run on the compio thread, accessing ClusterClient directly.

use autumn_client::WriteOptions;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};

use crate::key;
use crate::schema::{self, inode_alloc_batch, InodeMeta, ROOT_INO};
use crate::state::FsState;

// `libc::S_IF*` widths differ across libc targets — `u16` on some (e.g.
// CI's ubuntu-latest libc bindings), `u32` on others (glibc x86_64). Our
// `InodeMeta.mode` is `u32` everywhere, so normalise the libc constants
// once here and use these `u32` aliases from every call site (meta.rs +
// dispatch.rs). `#[allow]` covers the host where the cast is a no-op.
// `pub` (M1): these are the persisted `InodeMeta.mode` format
// bits — part of the core's public vocabulary (the fuse-gated `attr.rs`
// and the M2 PyO3 binding both classify inodes with them).
#[allow(clippy::unnecessary_cast)]
pub const S_IFMT: u32 = libc::S_IFMT as u32;
#[allow(clippy::unnecessary_cast)]
pub const S_IFDIR: u32 = libc::S_IFDIR as u32;
#[allow(clippy::unnecessary_cast)]
pub const S_IFLNK: u32 = libc::S_IFLNK as u32;
#[allow(clippy::unnecessary_cast)]
pub const S_IFREG: u32 = libc::S_IFREG as u32;

// M1: `inode_to_attr` / `mode_to_filetype` (the InodeMeta →
// fuser::FileAttr conversions) moved to `attr.rs` — the fuse-gated reply
// boundary. This module is part of the fuser-free FS core.

/// Current timestamp.
pub fn now_ts() -> (i64, u32) {
    let d = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let skew = NOW_TS_TEST_SKEW_SECS.load(std::sync::atomic::Ordering::Relaxed);
    (d.as_secs() as i64 + skew, d.subsec_nanos())
}

/// Test only: seconds added to `now_ts`, a client whose clock is off.
#[doc(hidden)]
pub static NOW_TS_TEST_SKEW_SECS: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// The ctime of a change of `m`'s link count: now, but after the stored
/// one, so every count change shows a new ctime even from a client whose
/// clock is behind (the settler of intent records relies on it).
pub fn link_ctime(m: &InodeMeta) -> (i64, u32) {
    link_ctime_at(m, now_ts())
}

/// Behind the stored ctime, the clock's own nanoseconds (under 1 ms) are
/// added past it: two clients behind it must not write the same bytes, or
/// `change_links` settling an unknown outcome would take the other's write
/// for its own.
fn link_ctime_at(m: &InodeMeta, now: (i64, u32)) -> (i64, u32) {
    let after = ctime_after(m);
    if now > after {
        return now;
    }
    let ns = after.1 as u64 + (now.1 % 1_000_000) as u64;
    (after.0 + (ns / 1_000_000_000) as i64, (ns % 1_000_000_000) as u32)
}

/// The smallest ctime after `m`'s: what a count change writes when it must
/// be reproducible (a retire's count, recomputed by its recovery).
pub fn ctime_after(m: &InodeMeta) -> (i64, u32) {
    link_ctime_after((m.ctime_secs, m.ctime_nsecs))
}

pub(crate) fn link_ctime_after((secs, nsecs): (i64, u32)) -> (i64, u32) {
    match nsecs {
        n if n >= 999_999_999 => (secs + 1, 0),
        n => (secs, n + 1),
    }
}

/// The content generation of a newly created file.
pub const FIRST_GENERATION: u64 = 1;

/// Who a new inode belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Creator {
    /// This process (the S3 gateway, `autumn.Fs`, `autumnfs`).
    Process,
    /// The caller of a mount's request.
    Caller { uid: u32, gid: u32 },
}

/// The owner, group and permission bits of a new inode made in `parent`
/// (Linux's `inode_init_owner`): a caller owns it; in a set-group-ID
/// directory it takes the directory's group, a new directory keeps the bit,
/// and a group-executable file made by a non-member (not root) loses it.
/// The request carries no supplementary groups, so a member only through
/// one loses it too. Only a caller reads `parent`, from the directory cache.
pub async fn new_owner(state: &mut FsState, parent: u64, by: Creator, mode: u32, is_dir: bool) -> Result<(u32, u32, u32)> {
    let (uid, gid) = match by {
        Creator::Process => return Ok((unsafe { libc::getuid() }, unsafe { libc::getgid() }, mode)),
        Creator::Caller { uid, gid } => (uid, gid),
    };
    let p = get_inode(state, parent).await?;
    Ok(owner_in(&p, uid, gid, mode, is_dir))
}

fn owner_in(parent: &InodeMeta, uid: u32, gid: u32, mode: u32, is_dir: bool) -> (u32, u32, u32) {
    let setgid = libc::S_ISGID as u32;
    if parent.mode & setgid == 0 {
        return (uid, gid, mode);
    }
    let group = parent.gid;
    let mode = if is_dir {
        mode | setgid
    } else if mode & (setgid | libc::S_IXGRP as u32) == setgid | libc::S_IXGRP as u32 && group != gid && uid != 0 {
        mode & !setgid
    } else {
        mode
    };
    (uid, group, mode)
}

/// Create a new regular file inode.
pub fn new_file_meta(mode: u32, uid: u32, gid: u32) -> InodeMeta {
    let (secs, nsecs) = now_ts();
    InodeMeta {
        mode: S_IFREG | (mode & 0o7777),
        uid,
        gid,
        size: 0,
        nlink: 1,
        atime_secs: secs,
        atime_nsecs: nsecs,
        mtime_secs: secs,
        mtime_nsecs: nsecs,
        ctime_secs: secs,
        ctime_nsecs: nsecs,
        inline_data: None,
        symlink_target: None,
        stripe: None,
        generation: FIRST_GENERATION,
        segments: None,
    }
}

/// Create a new symbolic link inode. Its size is the target's length, as
/// `lstat` reports it.
pub fn new_symlink_meta(target: &[u8], uid: u32, gid: u32) -> InodeMeta {
    let mut m = new_file_meta(0, uid, gid);
    m.mode = S_IFLNK | 0o777;
    m.size = target.len() as u64;
    m.symlink_target = Some(target.to_vec());
    m
}

/// Create a new directory inode.
pub fn new_dir_meta(mode: u32, uid: u32, gid: u32) -> InodeMeta {
    let (secs, nsecs) = now_ts();
    InodeMeta {
        mode: S_IFDIR | (mode & 0o7777),
        uid,
        gid,
        size: 0,
        nlink: 2, // . and parent link
        atime_secs: secs,
        atime_nsecs: nsecs,
        mtime_secs: secs,
        mtime_nsecs: nsecs,
        ctime_secs: secs,
        ctime_nsecs: nsecs,
        inline_data: None,
        symlink_target: None,
        stripe: None,
        generation: 1,
        segments: None,
    }
}

/// Create the root directory inode (`ROOT_INO`) if it does not exist yet.
/// Returns `true` iff it created the root (the filesystem was fresh).
///
/// Idempotent + fail-loud: a genuinely-absent root is created; a hard KV
/// error PROPAGATES (never silently recreates the root over a transient
/// failure via `kv_get`'s absent-vs-error conflation). Takes no inode
/// numbers: those come from the tree's counter (`take_inodes`), so this is
/// safe for any co-equal writer.
pub async fn ensure_root(state: &mut FsState) -> Result<bool> {
    // SD-3: verify/stamp the volume's layout version BEFORE any
    // root read/write, so an incompatible layout refuses to mount up front.
    ensure_schema_version(state).await?;
    crate::geom::declared(state).await?;
    let root_key = key::inode_key(ROOT_INO);
    if state.kv_get_opt(&root_key).await?.is_some() {
        return Ok(false);
    }
    let root_meta = new_dir_meta(0o755, unsafe { libc::getuid() }, unsafe { libc::getgid() });
    put_new_inode(state, ROOT_INO, &root_meta).await?;
    Ok(true)
}

/// verify (or stamp) this filesystem's on-disk layout version, kept at
/// `fs/[0x04]schema_version`.
///
/// - **absent** → a fresh volume: stamp the current `SCHEMA_VERSION`.
/// - **present, matches** → OK.
/// - **present, differs (or malformed)** → FAIL LOUD: refuse to mount a layout
///   this binary can't interpret rather than silently reading/writing garbage.
///
/// Fail-loud on a transient KV error too — `kv_get_opt` propagates hard errors
/// (never conflates "absent" with "unreachable", which would re-stamp a real
/// volume as fresh).
pub async fn ensure_schema_version(state: &mut FsState) -> Result<()> {
    let k = key::schema_version_key();
    match state.kv_get_opt(&k).await? {
        None => state
            .kv_put(&k, &schema::SCHEMA_VERSION.to_be_bytes())
            .await
            .context("stamp schema_version on fresh filesystem"),
        Some(v) => {
            let found: u64 = v
                .as_slice()
                .try_into()
                .map(u64::from_be_bytes)
                .map_err(|_| {
                    anyhow!(
                        "schema_version holds {} bytes, want 8 (BE u64) — refusing to mount",
                        v.len()
                    )
                })?;
            if found == schema::SCHEMA_VERSION {
                Ok(())
            } else if found == crate::convert_v7::CONVERTING {
                Err(anyhow!("a schema 5 -> 7 conversion has not finished — refusing to mount (run `autumn-convert fs-v7` again)"))
            } else {
                Err(anyhow!(
                    "on-disk fs schema version {} != supported {} — refusing to mount \
                     (version 5 converts with `autumn-convert fs-v7`; otherwise use a matching build)",
                    found,
                    schema::SCHEMA_VERSION
                ))
            }
        }
    }
}

/// Fetch inode metadata from the cache, or from KV when it is not cached, when
/// this session holds no lease on it, or when an invalidation has overtaken
/// the cached copy (`FsState::meta_invalidated`).
///
/// Writes elsewhere reach this session only while it holds a lease on the
/// inode (an open fd), so without one the cached copy is whatever the last
/// open saw, kept until the kernel forgets the inode.
///
/// The cached copy stays authoritative while this session holds the inode's
/// write lease (not revoked) or has it dirty: nobody else can change the file
/// then, so a mark (a `WillRevokeIn` to us) says nothing about its content —
/// and this session's size may be ahead of KV's (`dirty` clears only once the
/// flush's put landed). Adopting KV's smaller size there
/// is the data loss `get_inode_uncached` describes. The mark is taken BEFORE
/// the read, so an event arriving during it marks the inode again; a failed
/// read puts it back and returns the error.
pub async fn get_inode(state: &mut FsState, ino: u64) -> Result<InodeMeta> {
    if cache_trusted(state, ino) {
        return Ok(state.inodes[&ino].meta.clone());
    }
    // Only directories enter this cache.
    if let Some(a) = state.dir_attrs.as_ref().and_then(|d| d.borrow().get(ino)) {
        return Ok(a.meta);
    }
    let marked = state.meta_invalidated.borrow_mut().remove(&ino);
    let fresh = match fetch_inode(state, ino).await {
        Ok(m) => m,
        Err(e) => {
            if marked {
                state.meta_invalidated.borrow_mut().insert(ino);
            }
            return Err(e);
        }
    };
    if let Some(is) = state.inodes.get_mut(&ino) {
        // The extent map follows the content: keep it while it is unchanged.
        if (is.meta.size, is.meta.generation) != (fresh.size, fresh.generation) {
            is.extents = None;
        }
        is.meta = fresh.clone();
    }
    Ok(fresh)
}

/// Whether the cached meta of `ino` may be answered without a KV read (the
/// rule `get_inode` describes). False when it is not cached.
pub(crate) fn cache_trusted(state: &FsState, ino: u64) -> bool {
    let Some(is) = state.inodes.get(&ino) else {
        return false;
    };
    // A directory lease says nothing about the directory's attributes.
    let held = state
        .held_leases
        .borrow()
        .get(&ino)
        .filter(|l| !l.revoked && !matches!(l.mode, autumn_rpc::lease_rpc::MODE_DIR_MUTATE | autumn_rpc::lease_rpc::MODE_DIR_DELEG))
        .map(|l| l.mode);
    is.dirty
        || held == Some(autumn_rpc::lease_rpc::MODE_WRITE)
        || (held.is_some() && !state.meta_invalidated.borrow().contains(&ino))
}

/// Read inode metadata from KV, past the inode cache. Notes the bytes read
/// (`stored_inodes`, and `dir_attrs` for a directory).
pub async fn fetch_inode(state: &mut FsState, ino: u64) -> Result<InodeMeta> {
    let read_at = std::time::Instant::now();
    let value = state.kv_get(&key::inode_key(ino)).await?;
    let meta = schema::decode_inode_meta(&value)
        .map_err(|e| anyhow!("decode InodeMeta for ino {}: {}", ino, e))?;
    if meta.mode & S_IFMT == S_IFDIR {
        if let Some(d) = &state.dir_attrs {
            d.borrow_mut().put_read_at(ino, meta.clone(), value.clone(), read_at);
        }
    }
    remember_stored(state, ino, value);
    Ok(meta)
}

/// Note `bytes` as what inode `ino`'s key holds (`FsState::stored_inodes`).
/// The baseline pays off within moments (a create's flush, a lookup's
/// unlink), so the table is small, and a large value (inline data) is left out.
pub(crate) fn remember_stored(state: &mut FsState, ino: u64, bytes: Vec<u8>) {
    const CAP: usize = 4096;
    const MAX_BYTES: usize = 1024;
    if bytes.len() > MAX_BYTES {
        state.stored_inodes.remove(&ino);
        return;
    }
    if state.stored_inodes.len() >= CAP {
        state.stored_inodes.clear();
    }
    state.stored_inodes.insert(ino, bytes);
}

/// After this session wrote `bytes` (decoding to `meta`) to inode `ino`.
pub(crate) fn note_written(state: &mut FsState, ino: u64, meta: &InodeMeta, bytes: Vec<u8>) {
    if meta.mode & S_IFMT == S_IFDIR {
        if let Some(d) = &state.dir_attrs {
            d.borrow_mut().put(ino, meta.clone(), bytes.clone());
        }
    }
    remember_stored(state, ino, bytes);
}

/// Re-read inode metadata from KV, BYPASSING the cache, and refresh the cached
/// copy ONLY when KV is LARGER.
///
/// The cache is pinned across opens by the kernel's dentry refcount, so a meta
/// captured once — mid-upload, say — survives every reopen until the kernel
/// FORGETs the dentry. That is how a mount comes to believe a 5 GB file is
/// 64 MiB and serves clean EOF against it for twenty minutes. Callers use this
/// where believing a stale size CORRUPTS the answer rather than merely dating
/// it. Returns the fresh meta and whether the cache was refreshed — which is
/// only ever the grew-in-KV direction; see the comment on the check itself for
/// why the other direction must be refused.
pub async fn get_inode_uncached(state: &mut FsState, ino: u64) -> Result<(InodeMeta, bool)> {
    let fresh = fetch_inode(state, ino).await?;
    let mut changed = false;
    if let Some(is) = state.inodes.get_mut(&ino) {
        // ONLY adopt a LARGER size, and report only that as `changed`.
        //
        // This helper exists to catch a cache that is stale-SMALL — the shape
        // that makes `read` clamp a live file to a premature EOF — so that is
        // the one direction it may correct.
        //
        // The other direction is NOT "never stale": another mount truncating
        // the file leaves this cache genuinely, wrongly large. The asymmetry is
        // in the CONSEQUENCES, not in the evidence. A cache larger than KV is
        // also the ordinary state of a file being written through this mount,
        // because extents land long before the size covering them is published
        // (fsync / release) — so the two cases are indistinguishable here, and
        // the tie must break toward the one that cannot destroy anything.
        // Refusing a shrink costs a stale `getattr` while a lease is held
        // (without one the next `get_inode` reads KV), and cannot change what any read answers: the only
        // caller is the EOF confirm, which already established
        // `offset >= size`, so the clamp returns empty either way. Adopting a
        // shrink, by contrast, does this:
        //
        // Adopting the smaller KV size there does not just date this read, it
        // destroys data. The next write sees `cur_size < offset`, calls
        // `clean_beyond_eof`, and DELETES every extent this inode has already
        // landed; with no further write, `flush_inode` publishes the shrunken
        // size and the file closes at 0. Gating on `is.dirty` would not be
        // enough either — a size can be unpublished while the inode is
        // momentarily clean — so the guard is the direction itself.
        //
        // Scope, so this is not read as more than it is: it closes the SHRINK
        // direction only. The grow arm below still adopts `fresh` wholesale
        // onto a possibly-dirty inode, so if two mounts could ever grow the
        // same inode concurrently, this would publish the other's meta as
        // ours. Exclusive per-inode write leases are what make that
        // unreachable — not this check.
        if fresh.size > is.meta.size {
            changed = true;
            is.meta = fresh.clone();
            // The striped extent map is COMPUTED from size, so a stale size
            // yields a self-consistently stale map. Drop it with the meta.
            is.extents = None;
        }
    }
    Ok((fresh, changed))
}

/// Writes `meta` over inode `ino`'s stored metadata — every field but the
/// link count, which only `change_links` moves: the stored count is kept, by
/// a compare-and-set on the bytes read. A whole-inode write from a cached
/// copy (a flush, a truncate, a setattr) used to put back a count another
/// session had just changed, and an unlink then removed data a link still
/// named. An inode that is gone stays gone (ENOENT). Fenced like any write
/// under a held WRITE lease. Returns the inode as written.
pub async fn put_inode(state: &mut FsState, ino: u64, meta: &InodeMeta) -> Result<InodeMeta> {
    let r = put_inode_inner(state, ino, meta).await;
    if r.is_err() {
        // A try may have landed unseen.
        forget_dir_attrs(state, ino);
    }
    r
}

async fn put_inode_inner(state: &mut FsState, ino: u64, meta: &InodeMeta) -> Result<InodeMeta> {
    let k = key::inode_key(ino);
    let lease = state.write_lease_for(ino);
    // The first try compares against the bytes this session last saw, if it
    // has them; a change made elsewhere since fails it, and the next reads.
    let mut guess = state.stored_inodes.remove(&ino);
    for _ in 0..16 {
        let guessed = guess.is_some();
        let stored = match guess.take() {
            Some(b) => b,
            None => match state.kv_get_opt(&k).await? {
                Some(b) => b,
                None => return Err(anyhow!("ENOENT: inode {ino} is gone")),
            },
        };
        let current = schema::decode_inode_meta(&stored).map_err(|e| anyhow!("inode {ino}: {e}"))?;
        let mut next = meta.clone();
        next.nlink = current.nlink;
        // Never older than a link change made since the caller's copy.
        if (current.ctime_secs, current.ctime_nsecs) > (next.ctime_secs, next.ctime_nsecs) {
            next.ctime_secs = current.ctime_secs;
            next.ctime_nsecs = current.ctime_nsecs;
        }
        let bytes = schema::encode_inode_meta(&next);
        // An attempt whose outcome is unknown is settled by reading again:
        // these bytes read back means it landed, and an attempt still in
        // flight expected bytes that are then gone.
        // Equal to bytes just read: nothing to write. A guess may be stale,
        // so it is always compared.
        let written = (!guessed && bytes == stored)
            || match state.client.compare_put(&k, Some(&stored), Some(bytes::Bytes::copy_from_slice(&bytes)), WriteOptions::fenced(lease)).await {
                Ok(w) => w,
                Err(autumn_client::AutumnError::OutcomeUnknown(_)) => false,
                Err(e) => return Err(anyhow::Error::new(e).context("KV put")),
            };
        if written {
            if let Some(is) = state.inodes.get_mut(&ino) {
                is.meta = next.clone();
            }
            note_written(state, ino, &next, bytes);
            return Ok(next);
        }
    }
    Err(anyhow!("EBUSY: inode {ino} kept changing"))
}

/// What a SETATTR changes besides the size. Times are `(secs, nsecs)`.
#[derive(Clone, Copy, Debug, Default)]
pub struct AttrChange {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub atime: Option<(i64, u32)>,
    pub mtime: Option<(i64, u32)>,
}

impl AttrChange {
    fn is_empty(&self) -> bool {
        self.mode.is_none() && self.uid.is_none() && self.gid.is_none() && self.atime.is_none() && self.mtime.is_none()
    }

    fn apply(&self, m: &mut InodeMeta) {
        if let Some(mode) = self.mode {
            m.mode = (m.mode & S_IFMT) | (mode & 0o7777);
        }
        if let Some(uid) = self.uid {
            m.uid = uid;
        }
        if let Some(gid) = self.gid {
            m.gid = gid;
        }
        if let Some((s, ns)) = self.atime {
            (m.atime_secs, m.atime_nsecs) = (s, ns);
        }
        if let Some((s, ns)) = self.mtime {
            (m.mtime_secs, m.mtime_nsecs) = (s, ns);
        }
        (m.ctime_secs, m.ctime_nsecs) = now_ts();
    }
}

/// Apply `change` to inode `ino`; the inode as changed.
///
/// While this session has the file open for writing (a live WRITE lease, a
/// write fd) and `may_defer`, the change goes into the cached meta and out
/// with the next flush — the close or an fsync, which is when a local
/// filesystem makes it durable too — instead of a read and a compare-and-set
/// of its own: `cp -a` sets times and mode on every file it writes. Other
/// sessions see it at the close, as they see the bytes; nobody else can
/// write the file meanwhile. Otherwise it is written now.
pub async fn set_attr(state: &mut FsState, ino: u64, change: &AttrChange, may_defer: bool) -> Result<InodeMeta> {
    let writing = state.held_leases.borrow().get(&ino).is_some_and(|l| {
        !l.revoked && l.writer_refs > 0 && l.mode == autumn_rpc::lease_rpc::MODE_WRITE
    });
    if may_defer && writing && state.inodes.contains_key(&ino) {
        let epoch = state.write_lease_for(ino).lease_epoch;
        let is = state.inodes.get_mut(&ino).expect("checked above");
        change.apply(&mut is.meta);
        is.write_epoch = is.write_epoch.max(epoch);
        is.dirty = true;
        let meta = is.meta.clone();
        state.dirty_inodes.insert(ino);
        return Ok(meta);
    }
    if change.is_empty() {
        // A size-only SETATTR: the truncate wrote everything.
        return get_inode(state, ino).await;
    }
    apply_attr_now(state, ino, change).await
}

/// Write `change` onto the inode as stored now, by compare-and-set. The
/// change is a delta, so it lands on the stored attributes rather than on a
/// copy this session read earlier — a directory's comes from a cache up to a
/// TTL old, and writing it back whole would undo another mount's chmod. A
/// dirty cached meta (ahead of the store) takes the change too, so its next
/// flush does not undo it; any other takes the stored result.
async fn apply_attr_now(state: &mut FsState, ino: u64, change: &AttrChange) -> Result<InodeMeta> {
    let r = apply_attr_now_inner(state, ino, change).await;
    if r.is_err() {
        // A try may have landed unseen.
        forget_dir_attrs(state, ino);
    }
    r
}

async fn apply_attr_now_inner(state: &mut FsState, ino: u64, change: &AttrChange) -> Result<InodeMeta> {
    let k = key::inode_key(ino);
    let lease = state.write_lease_for(ino);
    let mut guess = state.stored_inodes.remove(&ino);
    for _ in 0..16 {
        let stored = match guess.take() {
            Some(b) => b,
            None => match state.kv_get_opt(&k).await? {
                Some(b) => b,
                None => return Err(anyhow!("ENOENT: inode {ino} is gone")),
            },
        };
        let mut next = schema::decode_inode_meta(&stored).map_err(|e| anyhow!("inode {ino}: {e}"))?;
        let stored_ctime = (next.ctime_secs, next.ctime_nsecs);
        change.apply(&mut next);
        // Never older than the stored ctime (clocks of clients differ).
        if stored_ctime > (next.ctime_secs, next.ctime_nsecs) {
            (next.ctime_secs, next.ctime_nsecs) = stored_ctime;
        }
        let bytes = schema::encode_inode_meta(&next);
        // The change is absolute values and a fresh ctime: one that landed
        // unseen is applied again harmlessly by the next try.
        let landed = match state.client.compare_put(&k, Some(&stored), Some(bytes::Bytes::copy_from_slice(&bytes)), WriteOptions::fenced(lease)).await {
            Ok(w) => w,
            Err(autumn_client::AutumnError::OutcomeUnknown(_)) => false,
            Err(e) => return Err(anyhow::Error::new(e).context("KV put")),
        };
        if !landed {
            continue;
        }
        // The cached meta is ahead of the store only while dirty (every
        // unpublished change sets it); otherwise the store is the authority.
        let vouched = state.inodes.get(&ino).is_some_and(|is| is.dirty);
        if let Some(is) = state.inodes.get_mut(&ino) {
            if vouched {
                change.apply(&mut is.meta);
                (is.meta.ctime_secs, is.meta.ctime_nsecs) = (next.ctime_secs, next.ctime_nsecs);
                is.meta.nlink = next.nlink;
            } else {
                if (is.meta.size, is.meta.generation) != (next.size, next.generation) {
                    is.extents = None;
                }
                is.meta = next.clone();
            }
        }
        note_written(state, ino, &next, bytes);
        return Ok(state.inodes.get(&ino).filter(|_| vouched).map(|is| is.meta.clone()).unwrap_or(next));
    }
    Err(anyhow!("EBUSY: inode {ino} kept changing"))
}

/// Raise `ino`'s stored stripe reach to at least `to`, before extents land
/// below it; the cached stripe follows. Only the reach changes in the store:
/// the cached size may be ahead of the extents that landed, and storing it here
/// would publish it early.
pub(crate) async fn raise_reach(state: &mut FsState, ino: u64, to: u64) -> Result<()> {
    let k = key::inode_key(ino);
    let lease = state.write_lease_for(ino);
    let mut guess = state.stored_inodes.remove(&ino);
    for _ in 0..16 {
        let guessed = guess.is_some();
        let stored = match guess.take() {
            Some(b) => b,
            None => match state.kv_get_opt(&k).await? {
                Some(b) => b,
                None => return Err(anyhow!("ENOENT: inode {ino} is gone")),
            },
        };
        let mut next = schema::decode_inode_meta(&stored).map_err(|e| anyhow!("inode {ino}: {e}"))?;
        let Some(s) = next.stripe.as_mut() else { return Err(anyhow!("inode {ino} is not striped")) };
        // "Already high enough" from a guess is not known: read it.
        if s.reach >= to && guessed {
            continue;
        }
        let landed = if s.reach >= to {
            remember_stored(state, ino, stored);
            true
        } else {
            s.reach = to;
            let bytes = schema::encode_inode_meta(&next);
            let put = Some(bytes::Bytes::copy_from_slice(&bytes));
            match state.client.compare_put(&k, Some(&stored), put, WriteOptions::fenced(lease)).await {
                Ok(true) => {
                    note_written(state, ino, &next, bytes);
                    true
                }
                Ok(false) | Err(autumn_client::AutumnError::OutcomeUnknown(_)) => false,
                Err(e) => return Err(anyhow::Error::new(e).context("KV put")),
            }
        };
        if landed {
            let reach = next.stripe.as_ref().map_or(to, |s| s.reach);
            if let Some(c) = state.inodes.get_mut(&ino).and_then(|is| is.meta.stripe.as_mut()) {
                c.reach = c.reach.max(reach);
            }
            return Ok(());
        }
    }
    Err(anyhow!("EBUSY: inode {ino} kept changing"))
}

/// Drop `ino` from the directory-attribute cache: a write to it may have
/// landed unseen.
fn forget_dir_attrs(state: &mut FsState, ino: u64) {
    if let Some(d) = &state.dir_attrs {
        d.borrow_mut().forget(ino);
    }
}

/// Writes the metadata of an inode nobody else can name yet (just
/// allocated, or the root on a fresh volume).
pub async fn put_new_inode(state: &mut FsState, ino: u64, meta: &InodeMeta) -> Result<()> {
    let lease = state.write_lease_for(ino);
    let bytes = schema::encode_inode_meta(meta);
    state.kv_put_fenced(&key::inode_key(ino), &bytes, lease).await?;
    note_written(state, ino, meta, bytes);
    if let Some(is) = state.inodes.get_mut(&ino) {
        is.meta = meta.clone();
    }
    Ok(())
}

/// Moves inode `ino`'s link count by `delta` (and its ctime) with a
/// compare-and-set on its stored bytes; the inode as written. Refuses
/// (ENOENT) to add a link to an inode that is gone or has none left: its
/// data is being removed. The caller that takes the count to 0 removes it.
/// Not fenced: a link count is namespace state, like the name it follows,
/// and a stale write lease of this mount must not strand a removed name's
/// count.
pub async fn change_links(state: &mut FsState, ino: u64, delta: i32) -> Result<InodeMeta> {
    let k = key::inode_key(ino);
    // An attempt whose outcome is unknown is settled by reading again. Each
    // value sent carries a fresh ctime, so reading one back means that attempt
    // landed; reading what it expected means none landed, and another try
    // (expecting the same bytes) excludes it. Anything else may be a landing
    // already overwritten by another writer: applying the change again could
    // count a link down twice and reclaim a named file, so that is reported,
    // a count left high rather than low.
    // No guessed baseline here: settling an unknown outcome needs bytes that
    // were current when sent, or a count may be taken down twice.
    let mut sent: Vec<(Vec<u8>, InodeMeta)> = Vec::new();
    let mut unknown_expected: Option<Vec<u8>> = None;
    for _ in 0..16 {
        let Some(stored) = state.kv_get_opt(&k).await? else {
            return Err(anyhow!("ENOENT: inode {ino} is gone"));
        };
        if let Some((_, m)) = sent.iter().find(|(v, _)| *v == stored) {
            let m = m.clone();
            note_links(state, ino, &m);
            return Ok(m);
        }
        let mut m = schema::decode_inode_meta(&stored).map_err(|e| anyhow!("inode {ino}: {e}"))?;
        if unknown_expected.as_ref().is_some_and(|e| *e != stored) {
            // A count already at 0 has no name left and takes no new one:
            // reclaiming it is the caller's (twice is harmless), whoever
            // brought it there.
            if delta < 0 && m.nlink == 0 {
                note_links(state, ino, &m);
                return Ok(m);
            }
            return Err(anyhow!("link count of inode {ino}: outcome unknown"));
        }
        if delta > 0 && m.nlink == 0 {
            return Err(anyhow!("ENOENT: inode {ino} has no link left"));
        }
        m.nlink = u32::try_from((m.nlink as i64 + delta as i64).max(0)).map_err(|_| anyhow!("EMLINK"))?;
        let (s, ns) = link_ctime(&m);
        m.ctime_secs = s;
        m.ctime_nsecs = ns;
        let value = schema::encode_inode_meta(&m);
        let result = state.client.compare_put(&k, Some(&stored), Some(bytes::Bytes::copy_from_slice(&value)), WriteOptions::default()).await;
        match lost_reply_for_test(result).await {
            Ok(true) => {
                note_links(state, ino, &m);
                remember_stored(state, ino, value);
                return Ok(m);
            }
            Ok(false) => {}
            Err(autumn_client::AutumnError::OutcomeUnknown(_)) => {
                sent.push((value, m));
                unknown_expected = Some(stored);
            }
            Err(e) => return Err(anyhow::Error::new(e).context("KV put")),
        }
    }
    Err(anyhow!("EBUSY: inode {ino} kept changing"))
}

/// Test-only failpoint: 1 = armed; the next `change_links` attempt that
/// lands takes it (2), reports its outcome as unknown — a reply lost after
/// the write — and parks until the test stores 0. One relaxed CAS per
/// attempt.
#[doc(hidden)]
pub static CHANGE_LINKS_TEST_LOST_REPLY: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

async fn lost_reply_for_test(
    result: std::result::Result<bool, autumn_client::AutumnError>,
) -> std::result::Result<bool, autumn_client::AutumnError> {
    use std::sync::atomic::Ordering::Relaxed;
    if !matches!(result, Ok(true)) || CHANGE_LINKS_TEST_LOST_REPLY.compare_exchange(1, 2, Relaxed, Relaxed).is_err() {
        return result;
    }
    while CHANGE_LINKS_TEST_LOST_REPLY.load(Relaxed) == 2 {
        compio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    Err(autumn_client::AutumnError::OutcomeUnknown("lost reply (test)".into()))
}

fn note_links(state: &mut FsState, ino: u64, m: &InodeMeta) {
    if let Some(is) = state.inodes.get_mut(&ino) {
        is.meta.nlink = m.nlink;
        is.meta.ctime_secs = m.ctime_secs;
        is.meta.ctime_nsecs = m.ctime_nsecs;
    }
}

/// Allocate a new inode number from the batch allocator.
///
/// A shard of a mount (`FsState::shard_of`) takes only the inodes it owns,
/// one in every `shards` of a batch `shards` times as large
/// (`alloc_inode_for` takes those another shard owns).
pub async fn alloc_inode(state: &mut FsState) -> Result<u64> {
    let me = state.shard_of.map_or(0, |(_, me)| me);
    alloc_inode_for(state, me).await
}

/// A sharded state's number owned by shard `owner` (another shard's
/// numbers in this state's batch are skipped, as `alloc_inode` skips them).
pub async fn alloc_inode_for(state: &mut FsState, owner: u64) -> Result<u64> {
    let shard_of = state.shard_of;
    let owned = |ino: u64| match shard_of {
        Some((shards, _)) => crate::state::ino_shard(ino, shards) == owner,
        None => true,
    };
    while state.next_inode < state.inode_batch_end {
        let ino = state.next_inode;
        state.next_inode += 1;
        if owned(ino) {
            return Ok(ino);
        }
    }
    let ino = refill_inodes(state).await?;
    if owned(ino) {
        return Ok(ino);
    }
    Box::pin(alloc_inode_for(state, owner)).await
}

async fn refill_inodes(state: &mut FsState) -> Result<u64> {
    let batch = inode_alloc_batch() * state.shard_of.map_or(1, |(shards, _)| shards);
    let base = take_inodes(&state.client, batch).await?;
    state.next_inode = base;
    state.inode_batch_end = base + batch;
    let ino = state.next_inode;
    state.next_inode += 1;
    Ok(ino)
}

/// Take `count` inode numbers from the tree's counter (`[0x04]next_inode`,
/// the next number never handed out, BE u64): a conditional write from the
/// value read to that value plus `count`; the first of them. A lost race
/// reads again. A write whose outcome is unknown reads again too: if it
/// landed, its numbers are only skipped.
pub async fn take_inodes(client: &autumn_client::ClusterClient, count: u64) -> Result<u64> {
    let k = key::next_inode_key();
    loop {
        let cur = client.get(&k).await.map_err(|e| anyhow!("read the inode counter: {e}"))?;
        let next = match &cur {
            None => ROOT_INO + 1,
            Some(v) => u64::from_be_bytes(
                v.as_slice().try_into().map_err(|_| anyhow!("the inode counter holds {} bytes, want 8", v.len()))?,
            ),
        };
        let end = next.checked_add(count).ok_or_else(|| anyhow!("the inode counter is exhausted at {next}"))?;
        let value = bytes::Bytes::copy_from_slice(&end.to_be_bytes());
        match client.compare_put(&k, cur.as_deref(), Some(value), WriteOptions::default()).await {
            Ok(true) => return Ok(next),
            Ok(false) | Err(autumn_client::AutumnError::OutcomeUnknown(_)) => continue,
            Err(e) => return Err(anyhow!("take {count} inode numbers: {e}")),
        }
    }
}

#[cfg(test)]
mod link_ctime_tests {
    use super::*;

    /// Always after the stored ctime; behind it, two clients at different
    /// instants write different values.
    #[test]
    fn a_clock_behind_still_moves_ctime_and_does_not_collide() {
        let mut m = new_file_meta(0o644, 0, 0);
        (m.ctime_secs, m.ctime_nsecs) = (1000, 999_999_999);
        let a = link_ctime_at(&m, (900, 123_456_789));
        let b = link_ctime_at(&m, (900, 123_456_790));
        assert!(a > (1000, 999_999_999) && b > (1000, 999_999_999));
        assert_ne!(a, b);
        assert_eq!(link_ctime_at(&m, (2000, 5)), (2000, 5));
    }
}

#[cfg(test)]
mod owner_tests {
    use super::*;

    fn dir(mode: u32, gid: u32) -> InodeMeta {
        new_dir_meta(mode, 0, gid)
    }

    #[test]
    fn a_caller_owns_what_it_makes() {
        assert_eq!(owner_in(&dir(0o777, 0), 1000, 100, 0o644, false), (1000, 100, 0o644));
    }

    #[test]
    fn a_set_group_id_directory_hands_down_its_group() {
        let d = dir(0o2777, 50);
        assert_eq!(owner_in(&d, 1000, 100, 0o755, true), (1000, 50, 0o2755), "a directory keeps the bit");
        assert_eq!(owner_in(&d, 1000, 100, 0o2755, false), (1000, 50, 0o755), "a non-member's executable file loses it");
        assert_eq!(owner_in(&d, 1000, 100, 0o2644, false), (1000, 50, 0o2644), "not group-executable: kept (mandatory locking)");
        assert_eq!(owner_in(&d, 1000, 50, 0o2755, false), (1000, 50, 0o2755), "a member keeps it");
        assert_eq!(owner_in(&d, 0, 100, 0o2755, false), (0, 50, 0o2755), "root keeps it");
    }
}
