//! Publishing a whole file under a name, atomically and conditionally.
//!
//! The S3 gateway's PUT, Copy and multipart Complete all end the same way: a
//! fully written file in a FRESH inode becomes visible under a name in one
//! step, or not at all. The step is one fenced `compare_put` on the dirent,
//! so `If-None-Match: *` (expected absent) and `If-Match` (expected the dirent
//! naming the matched inode) are decided by the partition server, never by a
//! read followed by a write. A reader of the name sees the old file or the
//! new one, whole.
//!
//! **Sessions.** Everything a publisher writes is stamped with the epoch of a
//! WRITE lease on its session inode, renewed by the ordinary lease heartbeat.
//! Before it writes anything an operation records itself under the session
//! (`key::pending_key`), and deletes the record once done or undone. When a
//! session's owner dies its lease expires; a sweeper then takes that lease —
//! a new epoch, after which the partitions refuse the dead owner's (the
//! session's partition compares, every other one took back its word before
//! the grant), so no late write of it lands anywhere — and finishes or undoes
//! each recorded operation by looking at what the dirent names. Without that,
//! a paused owner could publish a name after the sweeper had judged it dead
//! and deleted the inode's data.


use autumn_client::WriteOptions;
use anyhow::{anyhow, Result};
use bytes::BytesMut;

use crate::ino_lease::{self as lease, AcquireResult};
use autumn_client::ClusterClient;
use crate::ino_lease::InoLease;
use autumn_rpc::lease_rpc::{MODE_REPLACE as LEASE_MODE_REPLACE, MODE_STABLE as LEASE_MODE_STABLE, MODE_WRITE as LEASE_MODE_WRITE};

use crate::key;
use crate::meta::{self, S_IFMT, S_IFREG};
use crate::schema::{self, DirentValue, InodeMeta, PendingOp, SegmentMap, DT_DIR, DT_REG};
use crate::segment;
use crate::state::{FsState, FuseLease};

/// Why a publish or delete did not happen.
#[derive(Debug)]
pub enum PublishError {
    /// The condition did not hold (`If-None-Match: *` over an existing name,
    /// `If-Match` naming another version).
    PreconditionFailed,
    /// `If-Match` on a name that does not exist.
    NoSuchKey,
    /// Another client is writing the file in place; S3 reports this as a
    /// conflict immediately rather than waiting or preempting.
    Busy(String),
    /// A path component, or the name itself, is a directory where a file is
    /// needed, or a file where a directory is.
    NotAFile(String),
    /// Nothing was written and a retry may succeed: the directory's lease
    /// or the session's check could not be had just now (a partition
    /// moving, unreachable).
    Unavailable(String),
    Other(anyhow::Error),
}

impl From<anyhow::Error> for PublishError {
    fn from(e: anyhow::Error) -> Self {
        PublishError::Other(e)
    }
}

impl std::fmt::Display for PublishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PublishError::PreconditionFailed => write!(f, "precondition failed"),
            PublishError::NoSuchKey => write!(f, "no such key"),
            PublishError::Busy(m) => write!(f, "busy: {m}"),
            PublishError::NotAFile(m) => write!(f, "not a file: {m}"),
            PublishError::Unavailable(m) => write!(f, "unavailable: {m}"),
            PublishError::Other(e) => write!(f, "{e:#}"),
        }
    }
}

/// What the name must currently hold for a publish or delete to go ahead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condition {
    /// Anything, including nothing.
    None,
    /// Nothing (`If-None-Match: *`).
    Absent,
    /// This version of a file (`If-Match`): inode and content generation.
    Version { ino: u64, generation: u64 },
}

/// The S3 ETag of one version of a file: its inode and content generation.
pub fn etag(ino: u64, generation: u64) -> String {
    format!("{ino:016x}{generation:016x}")
}

/// Parse an ETag made by [`etag`] (quotes and a weak prefix tolerated).
pub fn parse_etag(s: &str) -> Option<(u64, u64)> {
    let s = s.trim().trim_start_matches("W/").trim_matches('"');
    if s.len() != 32 {
        return None;
    }
    Some((u64::from_str_radix(&s[..16], 16).ok()?, u64::from_str_radix(&s[16..], 16).ok()?))
}

// ── session ─────────────────────────────────────────────────────────────────

/// This session's fence, creating the session on first use or after the
/// previous one was lost (its heartbeat found the lease gone).
pub async fn session_lease(state: &mut FsState) -> Result<InoLease> {
    if let Some(s) = state.session {
        if let Some(l) = state.held_leases.borrow().get(&s) {
            if !l.revoked {
                return Ok(InoLease { ino: s, lease_epoch: l.lease_epoch });
            }
        }
        tracing::warn!(session = s, "publishing session lost its lease; starting a new one");
        state.session = None;
        state.lease_confirmed.borrow_mut().remove(&s);
    }
    let s = meta::alloc_inode(state).await?;
    let cluster = state.client.clone();
    let id = state.client_id.clone();
    let epoch = match lease::acquire(&cluster, &id, s, LEASE_MODE_WRITE)
        .await
        .map_err(|e| anyhow!("session lease: {e}"))?
    {
        AcquireResult::Granted(info) => info.version,
        other => return Err(anyhow!("session lease on a fresh inode not granted: {other:?}")),
    };
    let lease = InoLease { ino: s, lease_epoch: epoch };
    let host = state.client_id.id().host.clone();
    // The session key first: a session nobody can find is one nobody would
    // recover. A failure hands the lease straight back. Admitted under the
    // lease, it also shows the session held (`name_lease`).
    let asked = std::time::Instant::now();
    if let Err(e) = state.kv_put_fenced(&key::session_key(s), host.as_bytes(), lease).await {
        let _ = lease::release(&cluster, &id, s).await;
        return Err(e);
    }
    state.held_leases.borrow_mut().insert(
        s,
        FuseLease { writer_refs: 1, reader_refs: 0, mode: LEASE_MODE_WRITE, lease_epoch: epoch, revoked: false },
    );
    state.session = Some(s);
    state.lease_confirmed.borrow_mut().insert(s, asked);
    Ok(lease)
}

/// `parent`'s DIR_MUTATE for a name this session writes, with the session
/// shown held after that lease was granted. A session taken over has its
/// records recovered under `parent`'s EXCLUSIVE, which moves the version:
/// its late writes under the old grant are refused, and a grant asked for
/// after the takeover finds the session gone here. So a refused write goes
/// through this again, never through a new grant alone. The session is
/// shown held by a write admitted under its lease (its own key, the same
/// bytes): admission compares at the partition that issues the lease or on
/// its word, which it gives only after proving it still owns its log, so a
/// deposed instance cannot answer it (a heartbeat is answered from memory).
/// Sent once per grant: about once per directory per idle period.
async fn name_lease(state: &mut FsState, parent: u64, session: InoLease) -> std::result::Result<InoLease, PublishError> {
    // Boxed: the grant may settle the directory first, a large future.
    let d = Box::pin(crate::dir_lease::mutate(state, parent)).await.map_err(lease_refusal)?;
    let granted = state.dir_granted.borrow().get(&parent).copied();
    let shown = state.lease_confirmed.borrow().get(&session.ino).copied();
    if matches!((granted, shown), (Some(g), Some(c)) if c > g) {
        return Ok(d);
    }
    let sent = std::time::Instant::now();
    let host = state.client_id.id().host.clone();
    match state.kv_put_fenced(&key::session_key(session.ino), host.as_bytes(), session).await {
        Ok(()) => {
            shown_held(state, session.ino, sent);
            Ok(d)
        }
        // Nothing written either way, and a retry may succeed: a session
        // taken over is replaced by the next request's.
        Err(e) => {
            if crate::dir_lease::is_fenced(&e) {
                if let Some(l) = state.held_leases.borrow_mut().get_mut(&session.ino) {
                    l.revoked = true;
                }
            }
            Err(PublishError::Unavailable(format!("session {}: {e:#}", session.ino)))
        }
    }
}

/// A write admitted under session `s`'s lease, sent at `sent`: the session
/// was held after `sent`. The writes an upload makes anyway (its record,
/// its inode) count when made after the directory's grant, so a publish
/// seldom needs a write of its own (`name_lease`).
fn shown_held(state: &FsState, s: u64, sent: std::time::Instant) {
    let mut m = state.lease_confirmed.borrow_mut();
    let at = m.entry(s).or_insert(sent);
    if *at < sent {
        *at = sent;
    }
}

/// A directory lease not had: `Busy` when another client holds it or the
/// directory is gone, `Unavailable` otherwise. Nothing was written either
/// way.
fn lease_refusal(e: anyhow::Error) -> PublishError {
    let m = format!("{e:#}");
    if m.contains("EBUSY") || m.contains("ENOENT") {
        PublishError::Busy(m)
    } else {
        PublishError::Unavailable(m)
    }
}

fn is_fenced(e: &autumn_client::AutumnError) -> bool {
    matches!(e, autumn_client::AutumnError::Fenced(_))
}

// ── writing a new file ───────────────────────────────────────────────────────

/// A file being written into a fresh inode, not yet visible under any name.
pub struct NewFile {
    pub ino: u64,
    pub parent: u64,
    pub name: Vec<u8>,
    lease: InoLease,
    /// Bytes held while the file may still be small enough to inline.
    small: BytesMut,
    /// The single data object, created on the first byte past the inline
    /// threshold.
    object: Option<segment::ObjectStream>,
}

impl NewFile {
    /// Begin a file that will be published as `parent`/`name`. Records the
    /// operation under the session before anything else is written.
    pub async fn begin(state: &mut FsState, parent: u64, name: &[u8]) -> std::result::Result<Self, PublishError> {
        let lease = session_lease(state).await?;
        let ino = meta::alloc_inode(state).await?;
        // The directory's lease before the record: the record then shows
        // the session held after the grant. Refused (gone, being removed):
        // nothing written.
        Box::pin(crate::dir_lease::mutate(state, parent)).await.map_err(lease_refusal)?;
        let op = PendingOp::Publish { parent, name: name.to_vec(), new_ino: ino };
        let sent = std::time::Instant::now();
        state
            .kv_put_fenced(&key::pending_key(lease.ino, ino), &schema::encode_pending(&op), lease)
            .await?;
        shown_held(state, lease.ino, sent);
        Ok(NewFile { ino, parent, name: name.to_vec(), lease, small: BytesMut::new(), object: None })
    }

    /// Append `data`.
    pub async fn write(&mut self, state: &mut FsState, data: &[u8]) -> Result<()> {
        if let Some(o) = &mut self.object {
            return o.write(data).await;
        }
        self.small.extend_from_slice(data);
        if self.small.len() > schema::INLINE_THRESHOLD {
            self.start_object(state, None).await?;
        }
        Ok(())
    }

    /// Give the file its data object now rather than when it outgrows the
    /// inline threshold, so every later [`NewFile::write_streamed`] needs no
    /// `FsState`. For a writer that knows the file is not small (a PUT whose
    /// length exceeds the threshold, or is unknown) and does not want to hold
    /// the `FsState` while the body arrives. `declared` is the file's length
    /// when the writer knows it: the object's record then goes out once, in
    /// the background, instead of ahead of the writes.
    pub async fn start_object(&mut self, state: &mut FsState, declared: Option<u64>) -> Result<()> {
        if self.object.is_some() {
            return Ok(());
        }
        let ino = self.ino;
        // Recorded under the new file, so an undo — or a reclaim once
        // published — finds it.
        let mut o = segment::ObjectStream::new(state, |d| key::segc_key(ino, d), self.lease).await?;
        if let Some(n) = declared {
            o.declare(n);
        }
        let held = self.small.split();
        o.write(&held).await?;
        self.object = Some(o);
        Ok(())
    }

    /// Append `data` with no `FsState`. Only after
    /// [`NewFile::start_object`]: the inline buffer would need the `FsState`
    /// to spill into an object.
    pub async fn write_streamed(&mut self, data: &[u8]) -> Result<()> {
        match &mut self.object {
            Some(o) => o.write(data).await,
            None => Err(anyhow!("write_streamed before start_object")),
        }
    }

    /// Write whatever the data object still buffers and wait for every put,
    /// with no `FsState`, so [`NewFile::finish`] then writes only the inode.
    /// For a caller that holds the `FsState` behind a shared lock only for
    /// `finish`.
    pub async fn flush_streamed(&mut self) -> Result<()> {
        if let Some(o) = &mut self.object {
            o.finish().await?;
        }
        Ok(())
    }

    /// Write the rest and the inode. Returns the inode's metadata, which is
    /// what the file will be once published. Still invisible.
    pub async fn finish(&mut self, state: &mut FsState) -> Result<InodeMeta> {
        let (uid, gid) = (unsafe { libc::getuid() }, unsafe { libc::getgid() });
        let mut m = meta::new_file_meta(0o644, uid, gid);
        match &mut self.object {
            None => {
                m.size = self.small.len() as u64;
                if !self.small.is_empty() {
                    m.inline_data = Some(self.small.split().to_vec());
                }
            }
            Some(o) => {
                let (len, _) = o.finish().await?;
                m.size = len;
                m.segments = Some(SegmentMap { inline: vec![o.segment(0)], map_id: 0, page_starts: Vec::new(), count: 1 });
            }
        }
        let sent = std::time::Instant::now();
        state
            .kv_put_fenced(&key::inode_key(self.ino), &schema::encode_inode_meta(&m), self.lease)
            .await?;
        shown_held(state, self.lease.ino, sent);
        Ok(m)
    }

    /// Make the finished file visible under its name if `cond` holds.
    pub async fn publish(self, state: &mut FsState, cond: Condition) -> std::result::Result<(), PublishError> {
        let r = publish_inode(state, self.parent, &self.name, self.ino, DT_REG, cond, self.lease).await;
        match r {
            Ok(()) => {
                state.kv_delete_fenced(&key::pending_key(self.lease.ino, self.ino), self.lease).await?;
                Ok(())
            }
            // Whether the swap landed is unknown: the pending record stays,
            // and the session's recovery decides by what the dirent names.
            Err(e @ PublishError::Other(_)) => Err(e),
            // An undo refused (the session taken over) leaves the file to
            // the session's recovery, by its pending record; the error is
            // the publish's.
            Err(e) => {
                if let Err(u) = undo_new_file(&state.client, self.ino, self.lease).await {
                    tracing::warn!(ino = self.ino, error = %u, "undoing an unpublished file failed; the session's recovery removes it");
                }
                Err(e)
            }
        }
    }

    /// Discard an unpublished file (a failed or cancelled upload). Needs only
    /// the client: nobody else can see the file. Its writes still in flight
    /// settle first, so none lands after the delete.
    pub async fn abort(mut self, client: &ClusterClient) -> Result<()> {
        if let Some(o) = &mut self.object {
            o.settle().await;
        }
        undo_new_file(client, self.ino, self.lease).await
    }
}

/// Delete an unpublished inode, its data and its pending record.
async fn undo_new_file(client: &ClusterClient, ino: u64, lease: InoLease) -> Result<()> {
    segment::reclaim_except(client, ino, &Default::default(), 0, lease).await?;
    client.delete(&key::inode_key(ino), WriteOptions::fenced(lease)).await.map_err(|e| anyhow!("KV delete: {e}"))?;
    client
        .delete(&key::pending_key(lease.ino, ino), WriteOptions::fenced(lease))
        .await
        .map_err(|e| anyhow!("KV delete: {e}"))?;
    Ok(())
}

// ── names ────────────────────────────────────────────────────────────────────

fn dirent_bytes(ino: u64, kind: u8) -> Vec<u8> {
    schema::encode_dirent(&DirentValue { child_inode: ino, file_type: kind })
}

/// Point `parent`/`name` at `ino` if `cond` holds, then retire whatever it
/// named before. `Condition::None` retries until its CAS lands.
///
/// The CAS is the commit point. `PublishError::Other` means its outcome is
/// unknown (the caller must not undo); every other error means it did not
/// land. Nothing after it fails the publish: retiring the old inode is
/// recorded first (`PendingOp::Retire`) and left to recovery if it fails.
pub(crate) async fn publish_inode(
    state: &mut FsState,
    parent: u64,
    name: &[u8],
    ino: u64,
    kind: u8,
    cond: Condition,
    lease: InoLease,
) -> std::result::Result<(), PublishError> {
    let dk = key::dirent_key(parent, name);
    let new = dirent_bytes(ino, kind);
    loop {
        let current = state.kv_get_opt(&dk).await?;
        let old = match &current {
            Some(v) => Some(schema::decode_dirent(v).map_err(|e| anyhow!("dirent: {e}"))?),
            None => None,
        };
        match (cond, &old) {
            (Condition::Absent, Some(_)) => return Err(PublishError::PreconditionFailed),
            (Condition::Version { .. }, None) => return Err(PublishError::NoSuchKey),
            _ => {}
        }
        if let Some(d) = &old {
            if d.file_type == DT_DIR {
                return Err(PublishError::NotAFile(String::from_utf8_lossy(name).into_owned()));
            }
        }
        let replacing = old.as_ref().map(|d| d.child_inode);
        let mut recorded = false;
        if let Some(o) = replacing {
            recorded = hold_for_swap(state, parent, name, o, Some(ino), cond, lease).await?;
        }
        let d = match name_lease(state, parent, lease).await {
            Ok(d) => d,
            Err(e) => {
                end_swap(state, replacing, recorded, lease).await;
                return Err(e);
            }
        };
        let swapped = state.client.compare_put(&dk, current.as_deref(), Some(bytes::Bytes::copy_from_slice(&new)), WriteOptions::fenced(d)).await;
        let swapped = match swapped {
            Ok(s) => s,
            // Refused for the directory's lease: nothing written; the whole
            // order again.
            Err(e) if is_fenced(&e) => {
                crate::dir_lease::forget_if(state, parent, d.lease_epoch);
                end_swap(state, replacing, recorded, lease).await;
                continue;
            }
            // The reply was lost, not necessarily the write: look.
            // A request still in flight may land later even if the name reads
            // unchanged now, so short of seeing it landed the outcome stays
            // unknown and the retire record stays with it.
            Err(e) => match state.kv_get_opt(&dk).await {
                Ok(v) if v.as_deref() == Some(new.as_slice()) => true,
                _ => {
                    if let Some(o) = replacing {
                        release_lease(state, o).await;
                    }
                    return Err(anyhow!("publish {}: outcome unknown: {e}", String::from_utf8_lossy(name)).into());
                }
            },
        };
        if !swapped && state.kv_get_opt(&dk).await?.as_deref() != Some(new.as_slice()) {
            end_swap(state, replacing, recorded, lease).await;
            match cond {
                Condition::None => continue,
                _ => return Err(PublishError::PreconditionFailed),
            }
        }
        // Landed (or found landed by a retry after a lost acknowledgement).
        if let Some(o) = replacing {
            retire(state, parent, name, o, lease).await;
        }
        return Ok(());
    }
}

/// Before a swap away from `o` to `successor` (`None` = a delete): hold `o`
/// against in-place writers (an open writer is a conflict now, not a lost
/// write later), check an `If-Match` under that hold, and record the
/// retirement of `o`. Returns whether this call created the record: one
/// left by an earlier swap whose outcome is unknown is kept as it is, since
/// that swap may still land.
async fn hold_for_swap(
    state: &mut FsState,
    parent: u64,
    name: &[u8],
    o: u64,
    successor: Option<u64>,
    cond: Condition,
    lease: InoLease,
) -> std::result::Result<bool, PublishError> {
    // The manager lets a client replace over its own WRITE; this session's
    // own open writer is just as much a conflict. Only a WRITER: a reader or
    // an S3 GET's STABLE pin held here does not stop a replace, exactly as the
    // same holders on another client do not.
    let own_writer = state
        .held_leases
        .borrow()
        .get(&o)
        .is_some_and(|l| l.writer_refs > 0 || l.mode == LEASE_MODE_WRITE);
    if own_writer {
        return Err(PublishError::Busy(format!("inode {o} is open for writing by this client")));
    }
    hold_replace(state, o).await?;
    let r = async {
        if let Condition::Version { ino: want, generation } = cond {
            // Read under the hold: no other client can change `o` now. Gone
            // means another publisher replaced it first.
            let Some(bytes) = state.kv_get_opt(&key::inode_key(o)).await? else {
                return Err(PublishError::PreconditionFailed);
            };
            let m = schema::decode_inode_meta(&bytes).map_err(|e| anyhow!("inode {o}: {e}"))?;
            if o != want || m.generation != generation {
                return Err(PublishError::PreconditionFailed);
            }
        }
        let op = PendingOp::Retire { parent, name: name.to_vec(), ino: o, successor };
        let created = state
            .client
            .compare_put(&key::pending_key(lease.ino, o), None, Some(schema::encode_pending(&op).into()), WriteOptions::fenced(lease))
            .await
            .map_err(|e| anyhow!("retire record of {o}: {e}"))?;
        Ok(created)
    }
    .await;
    if r.is_err() {
        release_lease(state, o).await;
    }
    r
}

/// A swap away from `o` did not land: drop the hold, and the retire record
/// if this swap created it.
async fn end_swap(state: &mut FsState, replacing: Option<u64>, recorded: bool, lease: InoLease) {
    if let Some(o) = replacing {
        if recorded {
            if let Err(e) = state.kv_delete_fenced(&key::pending_key(lease.ino, o), lease).await {
                tracing::warn!(ino = o, error = %e, "dropping a retire record failed; recovery re-checks the name");
            }
        }
        release_lease(state, o).await;
    }
}

/// The name no longer names `o`: drop the name from it, then its record.
/// A failure leaves the record for the session's recovery.
/// Test-only failpoint: 1 = armed; the next `retire` takes it (2) and parks
/// before counting down until the test stores 0 — a session stalled between
/// its swap and its retire. One relaxed CAS per retire.
#[doc(hidden)]
pub static RETIRE_TEST_HOLD: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

async fn retire(state: &mut FsState, parent: u64, name: &[u8], o: u64, lease: InoLease) {
    {
        use std::sync::atomic::Ordering::Relaxed;
        if RETIRE_TEST_HOLD.compare_exchange(1, 2, Relaxed, Relaxed).is_ok() {
            while RETIRE_TEST_HOLD.load(Relaxed) == 2 {
                compio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
    }
    let r = drop_name_of(state, o, lease).await;
    // No name leads to it now, so only the reclaimer wants it — and this
    // worker's pin refuses the reclaimer anyway, so keeping the REPLACE
    // beside it costs nothing, while giving it up would give up the pin too.
    // `objects::release_if_idle` gives up both. Where the name still leads to
    // `o` (every other caller) the REPLACE must go: another client's
    // overwrite of that name is refused by it, and never was by a pin.
    let pinned = state.held_leases.borrow().get(&o).is_some_and(|l| l.mode == LEASE_MODE_STABLE && !l.revoked);
    if !(pinned && matches!(r, Ok(Dropped::LastName { .. }))) {
        release_lease(state, o).await;
    }
    match r {
        Ok(dropped) => {
            if let Dropped::LastName { reclaim: true, .. } = dropped {
                crate::extent::reclaim_now_or_later(state, o).await;
            }
            // The record first: a base without one is ignored, a record
            // without its base would count the link down again.
            if let Err(e) = state.kv_delete_fenced(&key::pending_key(lease.ino, o), lease).await {
                tracing::warn!(ino = o, error = %e, "dropping a retire record failed");
            } else if dropped.wrote_base() {
                if let Err(e) = state.kv_delete_fenced(&key::retire_base_key(lease.ino, o), lease).await {
                    tracing::warn!(ino = o, error = %e, "dropping a retire base failed; the session's recovery removes it");
                }
            }
        }
        Err(e) => tracing::warn!(
            ino = o,
            name = %String::from_utf8_lossy(name),
            parent,
            error = %e,
            "retiring a replaced inode failed; the session's recovery retries"
        ),
    }
}

/// Remove `parent`/`name` if it names a file and `cond` holds. Returns
/// whether a file was removed; a missing name or a directory is not an error
/// (S3 deletes are idempotent and prefixes are not objects).
pub async fn delete_name(
    state: &mut FsState,
    parent: u64,
    name: &[u8],
    cond: Condition,
) -> std::result::Result<bool, PublishError> {
    let lease = session_lease(state).await?;
    let dk = key::dirent_key(parent, name);
    loop {
        let Some(current) = state.kv_get_opt(&dk).await? else {
            return match cond {
                Condition::Version { .. } => Err(PublishError::NoSuchKey),
                _ => Ok(false),
            };
        };
        if cond == Condition::Absent {
            return Err(PublishError::PreconditionFailed);
        }
        let d = schema::decode_dirent(&current).map_err(|e| anyhow!("dirent: {e}"))?;
        if d.file_type == DT_DIR {
            return Ok(false);
        }
        let recorded = hold_for_swap(state, parent, name, d.child_inode, None, cond, lease).await?;
        let dl = match name_lease(state, parent, lease).await {
            Ok(dl) => dl,
            Err(e) => {
                end_swap(state, Some(d.child_inode), recorded, lease).await;
                return Err(e);
            }
        };
        let removed = match state.client.compare_put(&dk, Some(&current), None, WriteOptions::fenced(dl)).await {
            Ok(r) => r,
            Err(e) if is_fenced(&e) => {
                crate::dir_lease::forget_if(state, parent, dl.lease_epoch);
                end_swap(state, Some(d.child_inode), recorded, lease).await;
                continue;
            }
            Err(e) => match state.kv_get_opt(&dk).await {
                Ok(None) => true,
                _ => {
                    release_lease(state, d.child_inode).await;
                    return Err(anyhow!("delete {}: outcome unknown: {e}", String::from_utf8_lossy(name)).into());
                }
            },
        };
        if !removed {
            end_swap(state, Some(d.child_inode), recorded, lease).await;
            continue;
        }
        retire(state, parent, name, d.child_inode, lease).await;
        return Ok(true);
    }
}

/// What dropping a name did to the inode.
enum Dropped {
    /// No inode any more.
    Gone { wrote_base: bool },
    /// It had more names: one fewer now, and its bytes from before are under
    /// `retire_base_key`.
    Counted,
    /// That was its last name: tombstoned. `reclaim`: its data is the
    /// caller's to reclaim now (`extent::reclaim_now_or_later`); the
    /// tombstone keeps it found if that never happens. `wrote_base`: an
    /// earlier try counted down against a base before losing its race.
    LastName { reclaim: bool, wrote_base: bool },
}

impl Dropped {
    fn wrote_base(&self) -> bool {
        matches!(
            self,
            Dropped::Counted | Dropped::Gone { wrote_base: true } | Dropped::LastName { wrote_base: true, .. }
        )
    }
}

/// A name of inode `ino`, retired by session `lease.ino`, is gone:
/// count it down, and once none remain tombstone the inode. The count-down
/// is a compare-and-set from bytes recorded first, so a recovery can tell
/// whether it landed (`finish_drop`). Both writes carry the session's lease:
/// once another session has recovered this one, a late write of it is
/// refused instead of counting the link down a second time.
async fn drop_name_of(state: &mut FsState, ino: u64, lease: InoLease) -> Result<Dropped> {
    let k = key::inode_key(ino);
    let mut wrote_base = false;
    for _ in 0..16 {
        let Some(before) = state.kv_get_opt(&k).await? else {
            return Ok(Dropped::Gone { wrote_base });
        };
        let mut m = schema::decode_inode_meta(&before).map_err(|e| anyhow!("inode {ino}: {e}"))?;
        if m.nlink <= 1 {
            // Its count reaches 0 before its tombstone: a link racing in
            // after that is refused (`meta::change_links`), not given a name
            // over data about to go.
            if m.nlink != 0 {
                m.nlink = 0;
                (m.ctime_secs, m.ctime_nsecs) = crate::meta::ctime_after(&m);
            }
            let after = schema::encode_inode_meta(&m);
            if after != before
                && !state
                    .client
                    .compare_put(&k, Some(&before), Some(bytes::Bytes::copy_from_slice(&after)), WriteOptions::fenced(lease))
                    .await
                    .map_err(|e| anyhow!("count down inode {ino}: {e}"))?
            {
                continue;
            }
            state.inodes.remove(&ino);
            let reclaim = crate::extent::tombstone_unreachable(state, ino, lease).await?;
            return Ok(Dropped::LastName { reclaim, wrote_base });
        }
        state.kv_put_fenced(&key::retire_base_key(lease.ino, ino), &before, lease).await?;
        wrote_base = true;
        m.nlink -= 1;
        // Reproducible from `before`: `finish_drop` recomputes these bytes.
        (m.ctime_secs, m.ctime_nsecs) = crate::meta::ctime_after(&m);
        let counted = state
            .client
            .compare_put(&k, Some(&before), Some(schema::encode_inode_meta(&m).into()), WriteOptions::fenced(lease))
            .await
            .map_err(|e| anyhow!("count down inode {ino}: {e}"))?;
        if counted {
            if let Some(is) = state.inodes.get_mut(&ino) {
                is.meta = m;
            }
            return Ok(Dropped::Counted);
        }
    }
    Err(anyhow!("inode {ino} kept changing while a name was dropped from it"))
}

/// Recovery's half of a count-down `drop_name_of` recorded as `before`: the
/// inode reading `before` less one link means it landed; reading `before`,
/// that it did not, and it is made now. A count already at 0 means a later
/// try of the same drop took the last name and died before its tombstone:
/// the tombstone is written now, and `true` asks the caller to reclaim.
/// Anything else means another client changed the inode since the session
/// died, and whether this count-down is in it cannot be told: the count is
/// left as it is, a leak rather than a link another name still needs.
async fn finish_drop(state: &mut FsState, ino: u64, before: &[u8], lease: InoLease) -> Result<bool> {
    let k = key::inode_key(ino);
    let mut m = schema::decode_inode_meta(before).map_err(|e| anyhow!("retire base of {ino}: {e}"))?;
    m.nlink = m.nlink.saturating_sub(1);
    (m.ctime_secs, m.ctime_nsecs) = crate::meta::ctime_after(&m);
    let after = schema::encode_inode_meta(&m);
    for _ in 0..16 {
        let Some(cur) = state.kv_get_opt(&k).await? else { return Ok(false) };
        if cur == after {
            return Ok(false);
        }
        if schema::decode_inode_meta(&cur).map_err(|e| anyhow!("inode {ino}: {e}"))?.nlink == 0 {
            return crate::extent::tombstone_unreachable(state, ino, lease).await;
        }
        if cur != before {
            tracing::warn!(ino, "inode changed since its retire was recorded; its link count is left as it is");
            return Ok(false);
        }
        if state.client.compare_put(&k, Some(before), Some(bytes::Bytes::copy_from_slice(&after)), WriteOptions::fenced(lease)).await.map_err(|e| anyhow!("count down inode {ino}: {e}"))? {
            return Ok(false);
        }
    }
    Err(anyhow!("inode {ino} kept changing while its retire was recovered"))
}

async fn hold_replace(state: &mut FsState, ino: u64) -> std::result::Result<(), PublishError> {
    let cluster = state.client.clone();
    let id = state.client_id.clone();
    match lease::acquire(&cluster, &id, ino, LEASE_MODE_REPLACE)
        .await
        .map_err(|e| anyhow!("replace lease {ino}: {e}"))?
    {
        AcquireResult::Granted(_) => Ok(()),
        AcquireResult::Conflict { message } => Err(PublishError::Busy(message)),
        AcquireResult::RevokePending { eta } => Err(PublishError::Busy(format!("a revoke is pending for {eta:?}"))),
        AcquireResult::NotFound => Err(PublishError::Busy("no inode".to_string())),
    }
}

async fn release_lease(state: &mut FsState, ino: u64) {
    // A release names a client and a name, not a mode, so it gives up every
    // mode this session holds on the inode — an S3 GET's STABLE pin included.
    // Revoke the slot rather than leave a pin, or the next ranged GET
    // sharing it, standing on a lease that is gone.
    if let Some(l) = state.held_leases.borrow_mut().get_mut(&ino) {
        if l.mode == LEASE_MODE_STABLE {
            l.revoked = true;
        }
    }
    let cluster = state.client.clone();
    let id = state.client_id.clone();
    if let Err(e) = lease::release(&cluster, &id, ino).await {
        tracing::warn!(ino, error = %e, "releasing a replace lease failed; TTL revoke is the backstop");
    }
}

/// Resolve (creating as needed) the directory `components` below `root`.
/// A directory another publisher creates concurrently is found and used; a
/// file in the way is `NotAFile`.
pub async fn ensure_dirs(
    state: &mut FsState,
    root: u64,
    components: &[&[u8]],
) -> std::result::Result<u64, PublishError> {
    let mut dir = root;
    for comp in components {
        loop {
            // The entry's type is the inode's (fixed at creation), so the
            // inode is not read.
            if let Some(v) = state.kv_get_opt(&key::dirent_key(dir, comp)).await? {
                let d = schema::decode_dirent(&v).map_err(|e| anyhow!("{}", e))?;
                if d.file_type != DT_DIR {
                    return Err(PublishError::NotAFile(String::from_utf8_lossy(comp).into_owned()));
                }
                dir = d.child_inode;
                break;
            }
            let lease = session_lease(state).await?;
            let ino = meta::alloc_inode(state).await?;
            let m = meta::new_dir_meta(0o755, unsafe { libc::getuid() }, unsafe { libc::getgid() });
            // The directory's lease before the inode: the inode's write then
            // shows the session held after the grant.
            Box::pin(crate::dir_lease::mutate(state, dir)).await.map_err(lease_refusal)?;
            let sent = std::time::Instant::now();
            state.kv_put_fenced(&key::inode_key(ino), &schema::encode_inode_meta(&m), lease).await?;
            shown_held(state, lease.ino, sent);
            let d = match name_lease(state, dir, lease).await {
                Ok(d) => d,
                Err(e) => {
                    if let Err(u) = state.kv_delete_fenced(&key::inode_key(ino), lease).await {
                        tracing::warn!(ino, error = %u, "removing an unnamed directory inode failed");
                    }
                    return Err(e);
                }
            };
            let created = match state
                .client
                .compare_put(&key::dirent_key(dir, comp), None, Some(bytes::Bytes::copy_from_slice(&dirent_bytes(ino, DT_DIR))), WriteOptions::fenced(d))
                .await
            {
                Ok(c) => c,
                Err(e) if is_fenced(&e) => {
                    crate::dir_lease::forget_if(state, dir, d.lease_epoch);
                    if let Err(u) = state.kv_delete_fenced(&key::inode_key(ino), lease).await {
                        tracing::warn!(ino, error = %u, "removing an unnamed directory inode failed");
                    }
                    continue;
                }
                Err(e) => return Err(anyhow!("mkdir {}: {e}", String::from_utf8_lossy(comp)).into()),
            };
            if created {
                // `..` of the new directory, as `dir::mkdir` counts it.
                crate::dir::update_dir(state, dir, None, |m| m.nlink += 1).await;
                dir = ino;
                break;
            }
            // Someone else created it first: drop ours and use theirs.
            state.kv_delete_fenced(&key::inode_key(ino), lease).await?;
        }
    }
    Ok(dir)
}

/// Whether a meta describes a regular file.
pub fn is_file(m: &InodeMeta) -> bool {
    m.mode & S_IFMT == S_IFREG
}

// ── recovery ─────────────────────────────────────────────────────────────────

/// Take over every publishing session whose owner is gone, finish or undo
/// what it left, and remove it. Returns the sessions recovered. A live
/// session's lease refuses the takeover, so running this anywhere, any time,
/// is safe.
pub async fn recover_dead_sessions(state: &mut FsState) -> Result<usize> {
    let prefix = key::session_prefix();
    let mut from = prefix.clone();
    let mut recovered = 0;
    // Every page: live sessions — a gateway fleet has one per worker — must
    // not hide the dead ones behind them.
    loop {
        let (keys, has_more) = state.kv_range_page(&prefix, &from, 1024).await?;
        recovered += recover_page(state, &keys).await;
        match (has_more, keys.last()) {
            (true, Some(last)) => from = crate::dir::name_successor(last),
            _ => return Ok(recovered),
        }
    }
}

/// Take over and recover each dead session among `keys`. Returns how many.
async fn recover_page(state: &mut FsState, keys: &[Vec<u8>]) -> usize {
    let mut recovered = 0;
    for k in keys {
        let Some(s) = key::parse_session_key(k) else { continue };
        if Some(s) == state.session {
            continue;
        }
        let cluster = state.client.clone();
        let id = state.client_id.clone();
        let epoch = match lease::acquire(&cluster, &id, s, LEASE_MODE_WRITE).await {
            Ok(AcquireResult::Granted(info)) => info.version,
            Ok(_) => continue,
            Err(e) => {
                tracing::warn!(session = s, error = %e, "session takeover failed");
                continue;
            }
        };
        let lease = InoLease { ino: s, lease_epoch: epoch };
        let r = recover_session(state, s, lease).await;
        let _ = lease::release(&cluster, &id, s).await;
        match r {
            Ok(0) => recovered += 1,
            Ok(left) => tracing::info!(session = s, left, "dead session's records wait for busy directories; retried next sweep"),
            Err(e) => tracing::warn!(session = s, error = %e, "session recovery incomplete; retried next sweep"),
        }
    }
    recovered
}

/// Finish or undo every operation session `s` left, then remove the session.
/// The caller holds `s`'s lease (`lease`), taken over from its dead owner:
/// every write the dead session made under its own epoch and has not landed
/// is refused from now on, wherever it goes. A record decided by a name is
/// decided after a grant of that directory's EXCLUSIVE, asked for once and
/// given back at once: the grant moves the directory's version, so the dead
/// session's name writes landed before it (and are read) or are refused, and
/// a new grant needs the session shown held, which it no longer is
/// (`name_lease`). A directory someone is changing refuses it; that record,
/// and the session, wait for the next sweep. Returns how many records wait so; the session is removed only
/// when none does.
pub(crate) async fn recover_session(state: &mut FsState, s: u64, lease: InoLease) -> Result<usize> {
    let prefix = key::pending_prefix(s);
    let mut from = prefix.clone();
    let mut left = 0usize;
    loop {
        let (keys, has_more) = state.kv_range_page(&prefix, &from, 256).await?;
        for k in &keys {
            let Some(bytes) = state.kv_get_opt(k).await? else { continue };
            let op = schema::decode_pending(&bytes).map_err(|e| anyhow!("pending record: {e}"))?;
            let dir = match &op {
                PendingOp::Publish { parent, .. } | PendingOp::Retire { parent, .. } => Some(*parent),
                PendingOp::Complete { upload } => crate::multipart::completing_parent(&state.client, *upload, s).await?,
                PendingOp::Part { .. } => None,
            };
            if let Some(d) = dir {
                match Box::pin(crate::dir_lease::try_exclusive(state, d)).await {
                    Ok(crate::dir_lease::Tried::Held(_)) => crate::dir_lease::give_back(state, d).await,
                    // Gone: no name in it is written again.
                    Ok(crate::dir_lease::Tried::Gone) => {}
                    Ok(crate::dir_lease::Tried::Busy(m)) => {
                        tracing::info!(session = s, dir = d, reason = %m, "a dead session's record waits for its directory to be idle");
                        left += 1;
                        continue;
                    }
                    // Its partition moving or unreachable: this record waits,
                    // the others go on.
                    Err(e) => {
                        tracing::warn!(session = s, dir = d, error = %e, "a dead session's record waits for its directory's lease");
                        left += 1;
                        continue;
                    }
                }
            }
            recover_record(state, s, k, op, lease).await?;
            state.kv_delete_fenced(k, lease).await?;
        }
        match (has_more, keys.last()) {
            (true, Some(last)) => from = crate::dir::name_successor(last),
            _ => break,
        }
    }
    if left > 0 {
        return Ok(left);
    }
    // Bases outlive their records only until here (`retire` deletes the
    // record first).
    let prefix = key::retire_base_prefix(s);
    loop {
        let (keys, has_more) = state.kv_range_page(&prefix, &prefix, 256).await?;
        for k in &keys {
            state.kv_delete_fenced(k, lease).await?;
        }
        if !has_more {
            break;
        }
    }
    state.kv_delete_fenced(&key::session_key(s), lease).await?;
    Ok(0)
}

/// Finish or undo one operation of dead session `s`.
async fn recover_record(state: &mut FsState, s: u64, k: &[u8], op: PendingOp, lease: InoLease) -> Result<()> {
    match op {
        PendingOp::Publish { parent, name, new_ino } => {
            let named = state.kv_get_opt(&key::dirent_key(parent, &name)).await?;
            let published = named
                .as_deref()
                .and_then(|v| schema::decode_dirent(v).ok())
                .is_some_and(|d| d.child_inode == new_ino);
            if !published {
                segment::reclaim(state, new_ino, None, lease).await?;
                state.kv_delete_fenced(&key::inode_key(new_ino), lease).await?;
            }
        }
        PendingOp::Retire { parent, name, ino, successor } => {
            let named = state.kv_get_opt(&key::dirent_key(parent, &name)).await?;
            let holder = named.as_deref().and_then(|v| schema::decode_dirent(v).ok()).map(|d| d.child_inode);
            // Only this session's own swap landing hands the name to
            // exactly `successor`; any other holder retired `ino`
            // itself, and dropping a name from it again could delete
            // an inode another link still names.
            if holder == successor {
                match state.kv_get_opt(&key::retire_base_key(s, ino)).await? {
                    Some(before) => {
                        if finish_drop(state, ino, &before, lease).await? {
                            crate::extent::reclaim_unreachable(state, ino).await?;
                        }
                    }
                    None => {
                        if let Dropped::LastName { reclaim: true, .. } = drop_name_of(state, ino, lease).await? {
                            crate::extent::reclaim_unreachable(state, ino).await?;
                        }
                    }
                }
            }
        }
        PendingOp::Part { upload, part, data_ino } => {
            crate::multipart::recover_part(state, s, upload, part, data_ino, lease).await?;
        }
        PendingOp::Complete { upload } => {
            let (_, new_ino) = key::parse_pending_key(k).ok_or_else(|| anyhow!("pending key {k:?}"))?;
            crate::multipart::recover_complete(state, s, upload, new_ino, lease).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn etags_round_trip() {
        let e = etag(0x1234, 7);
        assert_eq!(parse_etag(&format!("\"{e}\"")), Some((0x1234, 7)));
        assert_eq!(parse_etag(&format!("W/\"{e}\"")), Some((0x1234, 7)));
        assert_eq!(parse_etag("\"d41d8cd98f00b204e9800998ecf8427e-2\""), None);
    }
}
