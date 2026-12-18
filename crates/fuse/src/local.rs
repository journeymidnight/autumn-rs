//! Local name changes in a delegated directory (`deleg.rs`): CREATE, MKDIR,
//! UNLINK and a rename within the directory are answered at once; a file or
//! directory made there lives here (attributes and data) until its batch is
//! written (`autumn_fs::batch`), `--deleg-batch-delay-ms` after the first
//! change or once 64 files or 64 MiB wait, and before anything that needs
//! the directory as stored: a name change this layer does not make
//! (symlink, rmdir, link, a move across directories or of directories), a
//! change inside a directory made here,
//! fsync of a new file or of the directory, the delegation given back,
//! shutdown. A batch is started and handed over on its directory's shard and
//! written by that shard's committer meanwhile (`start_batch`), one at a time
//! per directory; a request on another shard that needs it is held back until
//! it is written (`Delegations::held_back`). A file still open when its batch is written
//! goes on as any other file, under the lease asked for beside the batch.

use std::rc::Rc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use autumn_fs::schema::{DirentValue, InodeMeta, InodeState, DT_DIR, DT_REG};
use autumn_fs::state::{FsState, FuseLease};
use autumn_fs::{batch, ino_lease, meta};
use autumn_rpc::lease_rpc::{MODE_DIR_DELEG, MODE_READ, MODE_WRITE};

use crate::attr::inode_to_attr;
use crate::bridge::{Adopted, FsRequest};
use crate::deleg::{Delegations, HoldBack, Local};
use crate::shard::Peers;

/// Batches written (tests).
pub static BATCHES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Files or bytes waiting that write a batch at once.
const MAX_FILES: usize = 64;
const MAX_BYTES: usize = 64 << 20;

fn now() -> (i64, u32) {
    let d = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    (d.as_secs() as i64, d.subsec_nanos())
}

fn writes(flags: i32) -> bool {
    flags & libc::O_ACCMODE != libc::O_RDONLY
}

/// Handles `req` here when it is a local change of a delegated directory or
/// names a file not written yet; `Some` hands it back to the dispatcher
/// (after writing the batch it needs, if any). A request naming a file it
/// routed here while not written yet, run after the file's batch, goes on
/// to the file's own shard.
pub async fn local(state: &mut FsState, req: FsRequest, peers: &Peers) -> Option<FsRequest> {
    let req = answer_lost(&peers.deleg, req)?;
    // Queued here before what it names moved on (a directory made here and
    // written since, so delegated on its own shard).
    let req = match peers.deleg.served_on(&req) {
        Some(at) if at != peers.me => {
            crate::shard::forward(&peers.txs[at as usize], req);
            return None;
        }
        _ => req,
    };
    // On the directory's own shard, so a wait holds up that shard alone.
    let req = match peers.deleg.governing_held(&req) {
        Some(dir) => {
            until_shown_held(state, &peers.deleg, dir).await;
            // The check above ran before the loss existed: that wait is
            // what gives the delegation up and discards the changes.
            answer_lost(&peers.deleg, req)?
        }
        None => req,
    };
    let req = Box::pin(local_here(state, req, peers)).await?;
    // A step above may have given the delegation up: the arms that write
    // the batch first hand their request back, and the loss is theirs.
    let req = answer_lost(&peers.deleg, req)?;
    // Served on another shard now (a directory delegated or written since
    // this request was routed here).
    if let Some(at) = peers.deleg.served_on(&req) {
        if at == peers.me {
            return Some(req);
        }
        crate::shard::forward(&peers.txs[at as usize], req);
        return None;
    }
    match file_ino(&req) {
        Some(ino) if !peers.deleg.local.borrow().contains_key(&ino) => match peers.owner_of(ino) {
            Some(owner) => {
                crate::shard::forward(owner, req);
                None
            }
            None => Some(req),
        },
        _ => Some(req),
    }
}

async fn local_here(state: &mut FsState, req: FsRequest, peers: &Peers) -> Option<FsRequest> {
    let d = &peers.deleg;
    use FsRequest::*;
    // In a directory made here and not written yet: empty, so a lookup and
    // a listing are answered here; anything else writes the batch naming
    // it first and goes on as routed then.
    if let Some(sub) = d.local_parent(&req) {
        return in_new_dir(state, d, sub, req).await;
    }
    match req {
        Create { parent, name, mode, flags, by, reply } if d.holds(state, parent) => {
            // Owned by the shard its name hashes to, as without delegation;
            // served here until its batch hands it over.
            let owner = crate::shard::name_shard(parent, &name, peers.txs.len() as u64);
            match create(state, d, parent, &name, mode, flags, by, owner).await {
                Ok(Some((ino, m))) => {
                    reply.send(Ok((inode_to_attr(ino, &m), ino)));
                }
                // The delegation went while the number was taken.
                Ok(None) => return Some(Create { parent, name, mode, flags, by, reply }),
                Err(e) => {
                    reply.send(Err(e));
                }
            }
            after_change(state, d, parent).await;
            None
        }
        Lookup { parent, name, reply } if d.holds(state, parent) => match d.held_name(parent, &name) {
            Some(v) if d.local.borrow().contains_key(&v.child_inode) => {
                crate::deleg::LOCAL_ANSWERS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let m = d.local.borrow()[&v.child_inode].meta.clone();
                *state.lookup_count.entry(v.child_inode).or_insert(0) += 1;
                reply.send(Ok((inode_to_attr(v.child_inode, &m), v.child_inode)));
                None
            }
            _ => Some(Lookup { parent, name, reply }),
        },
        Unlink { parent, name, reply } if d.holds(state, parent) => {
            if !written_if_open(state, d, parent, &name).await {
                return Some(Unlink { parent, name, reply });
            }
            reply.send(unlink(state, d, parent, &name));
            after_change(state, d, parent).await;
            None
        }
        Rename { old_parent, old_name, new_parent, new_name, reply } if old_parent == new_parent && d.holds(state, old_parent) => {
            if !written_if_open(state, d, old_parent, &new_name).await {
                return Some(Rename { old_parent, old_name, new_parent, new_name, reply });
            }
            let req = match rename(state, d, old_parent, &old_name, &new_name) {
                Moved::Here(r) => {
                    reply.send(r);
                    after_change(state, d, old_parent).await;
                    return None;
                }
                Moved::Stored => Rename { old_parent, old_name, new_parent, new_name, reply },
                Moved::After(dst) => {
                    // A directory replaced whose names wait on its own shard.
                    d.hold_back(HoldBack::writing(vec![dst]), Rename { old_parent, old_name, new_parent, new_name, reply });
                    return None;
                }
            };
            batch_first(state, d, old_parent).await;
            Some(req)
        }
        // A new directory: like a file, its inode belongs to the shard its
        // name hashes to; delegated in turn, its names live there, and every
        // subdirectory of one delegated directory would otherwise share its
        // shard.
        Mkdir { parent, name, mode, by, reply } if d.holds(state, parent) => {
            let owner = crate::shard::name_shard(parent, &name, peers.txs.len() as u64);
            match make_dir(state, d, parent, &name, mode, by, owner).await {
                Ok(Some((ino, m))) => {
                    reply.send(Ok(inode_to_attr(ino, &m)));
                }
                Ok(None) => return Some(Mkdir { parent, name, mode, by, reply }),
                Err(e) => {
                    reply.send(Err(e));
                }
            }
            after_change(state, d, parent).await;
            None
        }
        // Asked for, not held: made the stored way, on the name's shard.
        Mkdir { parent, name, mode, by, reply } if d.is_on(parent) && peers.me == d_shard(peers, parent) => {
            let to = crate::shard::name_shard(parent, &name, peers.txs.len() as u64);
            let req = Mkdir { parent, name, mode, by, reply };
            if to == peers.me {
                return Some(req);
            }
            crate::shard::forward(&peers.txs[to as usize], req);
            None
        }
        // Name changes made the stored way: the batch first.
        Symlink { parent, .. } | Rmdir { parent, .. } if d.held(parent) => {
            batch_first(state, d, parent).await;
            Some(req)
        }
        FsyncDir { ino, reply } if d.held(ino) => {
            let r = write_all(state, d, ino).await;
            // Reported now; not again at the next fsync.
            if r.is_err() {
                d.fsync_failed.borrow_mut().remove(&ino);
            }
            reply.send(r);
            None
        }
        req => match file_ino(&req) {
            Some(ino) if d.local.borrow().contains_key(&ino) => on_file(state, d, ino, req).await,
            _ => Some(req),
        },
    }
}

/// The partition holding a delegated directory took a lease's grace past
/// its last heartbeat (`--lease-heartbeat-secs`) to answer: it may have
/// deposed this holder (a recall this mount never heard), so nothing is
/// answered from the set until a heartbeat shows the delegation held again.
/// Requests for the directory wait here, on its shard; past
/// `--reply-timeout-secs` (the kernel has answered them EIO already) the
/// delegation is given up and its changes reported lost.
async fn until_shown_held(state: &mut FsState, d: &Rc<Delegations>, dir: u64) {
    let stale_after = Duration::from_secs(autumn_fs::params().lease_heartbeat_secs.get()) + REVOKE_GRACE;
    let fresh = |state: &FsState| state.lease_seen.borrow().get(&dir).is_some_and(|t| t.elapsed() < stale_after);
    if fresh(state) {
        return;
    }
    // From when it went stale, not from this request: the requests behind
    // it (other stale directories of the shard too) were answered EIO by
    // the kernel by then.
    let reply_timeout = Duration::from_secs(crate::params().reply_timeout_secs.get());
    let until = state.lease_seen.borrow().get(&dir).map_or(Instant::now() + reply_timeout, |t| *t + stale_after + reply_timeout);
    let mut warned = false;
    // The slot is checked each round: a lost poll or a heartbeat answered
    // not held drops it meanwhile.
    while d.holds(state, dir) && !fresh(state) {
        // Asked of the directory's own partition alone: the session's
        // heartbeat waits for every partition, and one slow or unreachable
        // elsewhere must not hold this delegation up.
        let epoch = state.held_leases.borrow().get(&dir).map(|l| l.lease_epoch);
        let sent = Instant::now();
        let answer = compio::time::timeout(PROBE_TIMEOUT, autumn_fs::lease_tasks::heartbeat_one(&state.client, &state.client_id, dir)).await;
        match answer {
            Ok(Ok((true, version))) if Some(version) == epoch => {
                state.note_seen(dir, sent);
                return;
            }
            // Not this grant any more.
            Ok(Ok(_)) => {
                tracing::warn!(dir, "a delegated directory's delegation is not held at its partition; given up");
                d.unsure(dir);
                return;
            }
            _ => {}
        }
        if Instant::now() >= until {
            tracing::error!(dir, "a delegated directory's partition did not answer within the reply timeout; the delegation is given up");
            d.unsure(dir);
            return;
        }
        if !warned {
            tracing::warn!(dir, "a delegated directory's partition is not answering heartbeats; its requests wait");
            warned = true;
        }
        compio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// One heartbeat of a delegated directory whose session heartbeat is late.
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// The partitions' default grace before a recalled holder is deposed.
const REVOKE_GRACE: Duration = Duration::from_secs(5);

/// A request naming what a lost delegation took (`Delegations::lost`): a
/// file made here and never written answers EIO until the kernel forgets
/// it (its close succeeds; its flush, as any other call, reports it); the
/// directory's next fsync answers EIO once.
fn answer_lost(d: &Rc<Delegations>, req: FsRequest) -> Option<FsRequest> {
    use FsRequest::*;
    let eio = |what: u64| anyhow!("EIO: {what} was lost with its directory's delegation");
    // A directory the kernel forgot reports nothing more.
    if let Forget { ino, .. } = &req {
        d.fsync_failed.borrow_mut().remove(ino);
    }
    if let FsyncDir { ino, reply } = req {
        if d.fsync_failed.borrow_mut().remove(&ino) {
            reply.send(Err(anyhow!("EIO: changes in directory {ino} were lost with its delegation")));
            return None;
        }
        return Some(FsyncDir { ino, reply });
    }
    let Some(ino) = file_ino(&req).filter(|ino| d.lost_files.borrow().contains(ino)) else { return Some(req) };
    match req {
        Forget { .. } => {
            d.lost_files.borrow_mut().remove(&ino);
        }
        Release { reply, .. } => {
            reply.send(Ok(()));
        }
        Read { fuse_reply, .. } => fuse_reply.error(libc::EIO),
        GetAttr { reply, .. } | SetAttr { reply, .. } => {
            reply.send(Err(eio(ino)));
        }
        Open { reply, .. } => {
            reply.send(Err(eio(ino)));
        }
        Write { reply, .. } => {
            reply.send(Err(eio(ino)));
        }
        Flush { reply, .. } | Fsync { reply, .. } => {
            reply.send(Err(eio(ino)));
        }
        Link { reply, .. } => {
            reply.send(Err(eio(ino)));
        }
        LookupInode { reply, .. } => {
            reply.send(Err(eio(ino)));
        }
        req => return Some(req),
    }
    None
}

fn d_shard(peers: &Peers, dir: u64) -> u64 {
    autumn_fs::state::ino_shard(dir, peers.txs.len() as u64)
}

/// A file not written yet that `dir/name` holds and that is open here is
/// written first: removed, it stays an inode until its last close (as any
/// file unlinked while open). False when `dir` is no longer held after.
async fn written_if_open(state: &mut FsState, d: &Rc<Delegations>, dir: u64, name: &std::ffi::OsStr) -> bool {
    let open = d.held_name(dir, name).is_some_and(|v| d.local.borrow().get(&v.child_inode).is_some_and(|f| f.writers + f.readers > 0));
    if !open {
        return true;
    }
    batch_first(state, d, dir).await;
    d.holds(state, dir)
}

/// The file a request from the kernel names, of those a file not written
/// yet is served for (FORGET included: its lookups are counted here).
/// NOT `SetLk`, deliberately: it is the only thing that changes
/// `FsState::file_locks`, and routing it by ino keeps every change to one
/// inode's locks on that inode's own shard (`dispatch::set_lk`). Served on a
/// delegated directory's shard instead, it could run beside another shard's
/// and give the lease back under a grant. The cost is that a RELEASE of a
/// locally-made file can be answered before the unlock that went with it ran —
/// one spurious retry for a `LOCK_NB` caller.
pub(crate) fn file_ino(req: &FsRequest) -> Option<u64> {
    use FsRequest::*;
    match req {
        Forget { ino, .. }
        | GetAttr { ino, .. }
        | SetAttr { ino, .. }
        | Open { ino, .. }
        | Read { ino, .. }
        | Write { ino, .. }
        | Flush { ino, .. }
        | Release { ino, .. }
        | Fsync { ino, .. }
        | Link { ino, .. }
        | LookupInode { ino, .. } => Some(*ino),
        _ => None,
    }
}

/// A request inside `sub`, a directory made here and not written yet.
async fn in_new_dir(state: &mut FsState, d: &Rc<Delegations>, sub: u64, req: FsRequest) -> Option<FsRequest> {
    use FsRequest::*;
    let parent = d.local.borrow()[&sub].dir;
    match req {
        Lookup { reply, .. } => {
            crate::deleg::LOCAL_ANSWERS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            reply.send(Err(anyhow!("ENOENT")));
        }
        Readdir { offset, reply, .. } => {
            let mut out = Vec::new();
            if offset <= 0 {
                out.push(autumn_fs::schema::ReaddirEntry { ino: sub, offset: 1, kind: DT_DIR, name: ".".into() });
            }
            if offset <= 1 {
                out.push(autumn_fs::schema::ReaddirEntry { ino: parent, offset: 2, kind: DT_DIR, name: "..".into() });
            }
            reply.send(Ok(out));
        }
        FsyncDir { reply, .. } => {
            reply.send(write_all(state, d, parent).await);
        }
        req => {
            batch_first(state, d, parent).await;
            d.deliver(req);
        }
    }
    None
}

/// `None`: the delegation went meanwhile; the mkdir goes the stored way.
async fn make_dir(state: &mut FsState, d: &Rc<Delegations>, parent: u64, name: &std::ffi::OsStr, mode: u32, by: meta::Creator, owner: u64) -> Result<Option<(u64, InodeMeta)>> {
    if d.held_name(parent, name).is_some() {
        return Err(anyhow!("EEXIST"));
    }
    let (uid, gid, mode) = meta::new_owner(state, parent, by, mode, true).await?;
    let ino = meta::alloc_inode_for(state, owner).await?;
    let m = meta::new_dir_meta(mode, uid, gid);
    if !d.change_local(parent, name.as_encoded_bytes(), Some(DirentValue { child_inode: ino, file_type: DT_DIR })) {
        return Ok(None);
    }
    d.local.borrow_mut().insert(ino, Local { dir: parent, meta: m.clone(), data: Vec::new(), writers: 0, readers: 0, flying: None, patch: Patch::default() });
    d.account(parent, 1, 0);
    *state.lookup_count.entry(ino).or_insert(0) += 1;
    Ok(Some((ino, m)))
}

/// `None`: the delegation went meanwhile; the create goes the stored way.
#[allow(clippy::too_many_arguments)]
async fn create(state: &mut FsState, d: &Rc<Delegations>, parent: u64, name: &std::ffi::OsStr, mode: u32, flags: i32, by: meta::Creator, owner: u64) -> Result<Option<(u64, InodeMeta)>> {
    if d.held_name(parent, name).is_some() {
        return Err(anyhow!("EEXIST"));
    }
    let (uid, gid, mode) = meta::new_owner(state, parent, by, mode, false).await?;
    let ino = meta::alloc_inode_for(state, owner).await?;
    let geom = autumn_fs::geom::declared(state).await?;
    let mut m = meta::new_file_meta(mode, uid, gid);
    m.stripe = Some(autumn_fs::schema::FileStripe::for_new_file(&geom, ino));
    if !d.change_local(parent, name.as_encoded_bytes(), Some(DirentValue { child_inode: ino, file_type: DT_REG })) {
        return Ok(None);
    }
    let (writers, readers) = if writes(flags) { (1, 0) } else { (0, 1) };
    d.local.borrow_mut().insert(ino, Local { dir: parent, meta: m.clone(), data: Vec::new(), writers, readers, flying: None, patch: Patch::default() });
    d.account(parent, 1, 0);
    *state.lookup_count.entry(ino).or_insert(0) += 1;
    Ok(Some((ino, m)))
}

fn unlink(state: &mut FsState, d: &Rc<Delegations>, parent: u64, name: &std::ffi::OsStr) -> Result<()> {
    let Some(v) = d.held_name(parent, name) else { return Err(anyhow!("ENOENT")) };
    if v.file_type == DT_DIR {
        return Err(anyhow!("EISDIR"));
    }
    d.change_local(parent, name.as_encoded_bytes(), None);
    forsake(state, d, v.child_inode);
    Ok(())
}

/// A file not written yet (and not open: `written_if_open`) lost its name:
/// it is never written. Its lookups, counted here, go too: the kernel's
/// FORGET of it is routed to its owner once it is not local. One in a batch
/// being written is being written: it stays, and the next batch removes it
/// as it would any stored file.
fn forsake(state: &mut FsState, d: &Rc<Delegations>, ino: u64) {
    if d.local.borrow().get(&ino).is_some_and(|f| f.flying.is_some()) {
        return;
    }
    if let Some(f) = d.local.borrow_mut().remove(&ino) {
        d.account(f.dir, -1, -(f.data.len() as isize));
        state.lookup_count.remove(&ino);
    }
}

enum Moved {
    /// Answered here.
    Here(Result<()>),
    /// A directory moved or replaced: the stored way.
    Stored,
    /// The stored way, after the replaced directory's batch.
    After(u64),
}

fn rename(state: &mut FsState, d: &Rc<Delegations>, dir: u64, old: &std::ffi::OsStr, new: &std::ffi::OsStr) -> Moved {
    let Some(src) = d.held_name(dir, old) else { return Moved::Here(Err(anyhow!("ENOENT"))) };
    let dst = d.held_name(dir, new);
    // A directory replaced whose names are not all stored (waiting, or a
    // batch being written): its batch first, or the stored rename's
    // emptiness check reads names it has already changed.
    if let Some(t) = dst.filter(|v| v.file_type == DT_DIR && v.child_inode != src.child_inode) {
        if d.unwritten(t.child_inode) {
            return Moved::After(t.child_inode);
        }
    }
    if src.file_type == DT_DIR || dst.is_some_and(|v| v.file_type == DT_DIR) {
        return Moved::Stored;
    }
    if dst.is_some_and(|v| v.child_inode == src.child_inode) {
        return Moved::Here(Ok(()));
    }
    d.change_local(dir, new.as_encoded_bytes(), Some(src));
    d.change_local(dir, old.as_encoded_bytes(), None);
    if let Some(v) = dst {
        forsake(state, d, v.child_inode);
    }
    Moved::Here(Ok(()))
}

/// A request naming a file not written yet.
async fn on_file(state: &mut FsState, d: &Rc<Delegations>, ino: u64, req: FsRequest) -> Option<FsRequest> {
    use FsRequest::*;
    let dir = d.local.borrow()[&ino].dir;
    match req {
        GetAttr { reply, .. } => {
            reply.send(Ok(inode_to_attr(ino, &d.local.borrow()[&ino].meta)));
            None
        }
        LookupInode { reply, .. } => {
            let m = d.local.borrow()[&ino].meta.clone();
            *state.lookup_count.entry(ino).or_insert(0) += 1;
            reply.send(Ok((inode_to_attr(ino, &m), ino)));
            None
        }
        // Too big to wait in memory, or a size change of a file being
        // written: written now, then the stored way.
        req @ SetAttr { size: Some(size), .. } if size as usize > MAX_BYTES || flying(d, ino) => {
            batch_first(state, d, dir).await;
            Some(req)
        }
        // A file being written changes only once written (its bytes as sent
        // stay what the batch writes).
        req @ (Open { .. } | Write { .. }) if flying(d, ino) => {
            batch_first(state, d, dir).await;
            Some(req)
        }
        SetAttr { mode, uid, gid, size, atime, mtime, reply, .. } => {
            let attr = {
                let mut local = d.local.borrow_mut();
                let f = local.get_mut(&ino).expect("local file");
                let t = now();
                if let Some(mode) = mode {
                    f.meta.mode = (f.meta.mode & libc::S_IFMT) | (mode & !libc::S_IFMT);
                }
                if let Some(uid) = uid {
                    f.meta.uid = uid;
                }
                if let Some(gid) = gid {
                    f.meta.gid = gid;
                }
                // Being written: kept, and set on the stored inode after.
                if f.flying.is_some() {
                    let when = |w: &Option<fuser::TimeOrNow>| {
                        w.as_ref().map(|w| match w {
                            fuser::TimeOrNow::Now => SystemTime::now(),
                            fuser::TimeOrNow::SpecificTime(st) => *st,
                        })
                    };
                    f.patch.mode = mode.or(f.patch.mode);
                    f.patch.uid = uid.or(f.patch.uid);
                    f.patch.gid = gid.or(f.patch.gid);
                    f.patch.atime = when(&atime).or(f.patch.atime);
                    f.patch.mtime = when(&mtime).or(f.patch.mtime);
                }
                if let Some(size) = size {
                    d.account(dir, 0, size as isize - f.data.len() as isize);
                    f.data.resize(size as usize, 0);
                    f.meta.size = size;
                    (f.meta.mtime_secs, f.meta.mtime_nsecs) = t;
                }
                for (set, to) in [(atime, 0), (mtime, 1)] {
                    if let Some(when) = set {
                        let at = match when {
                            fuser::TimeOrNow::Now => t,
                            fuser::TimeOrNow::SpecificTime(st) => {
                                let d = st.duration_since(UNIX_EPOCH).unwrap_or_default();
                                (d.as_secs() as i64, d.subsec_nanos())
                            }
                        };
                        if to == 0 {
                            (f.meta.atime_secs, f.meta.atime_nsecs) = at;
                        } else {
                            (f.meta.mtime_secs, f.meta.mtime_nsecs) = at;
                        }
                    }
                }
                (f.meta.ctime_secs, f.meta.ctime_nsecs) = t;
                inode_to_attr(ino, &f.meta)
            };
            reply.send(Ok(attr));
            None
        }
        Open { flags, reply, .. } => {
            let mut local = d.local.borrow_mut();
            let f = local.get_mut(&ino).expect("local file");
            if writes(flags) {
                f.writers += 1;
            } else {
                f.readers += 1;
            }
            reply.send(Ok((ino, 0)));
            None
        }
        Read { offset, size, fuse_reply, .. } => {
            let local = d.local.borrow();
            let f = &local[&ino];
            let data: &[u8] = f.flying.as_deref().unwrap_or(&f.data);
            let from = (offset.max(0) as usize).min(data.len());
            let to = (from + size as usize).min(data.len());
            fuse_reply.data(&data[from..to]);
            None
        }
        Write { offset, data, reply, .. } => {
            let at = offset.max(0) as usize;
            let n = data.len();
            let end = at.saturating_add(n);
            if end > MAX_BYTES {
                batch_first(state, d, dir).await;
                return Some(Write { ino, offset, data, reply });
            }
            {
                let mut local = d.local.borrow_mut();
                let f = local.get_mut(&ino).expect("local file");
                if f.data.len() < end {
                    d.account(dir, 0, (end - f.data.len()) as isize);
                }
                // The kernel's bytes are taken as they came where they can be:
                // a fresh buffer zeroed and copied into cost ~90 µs per 260 KB
                // file (its pages faulted in), most of a local write.
                if at == 0 && f.data.is_empty() {
                    f.data = data;
                } else if at == f.data.len() {
                    f.data.extend_from_slice(&data);
                } else {
                    if f.data.len() < end {
                        f.data.resize(end, 0);
                    }
                    f.data[at..end].copy_from_slice(&data);
                }
                f.meta.size = f.data.len() as u64;
                let t = now();
                (f.meta.mtime_secs, f.meta.mtime_nsecs) = t;
                (f.meta.ctime_secs, f.meta.ctime_nsecs) = t;
            }
            reply.send(Ok(n as u32));
            after_change(state, d, dir).await;
            None
        }
        Flush { reply, .. } => {
            reply.send(Ok(()));
            None
        }
        Release { flags, reply, .. } => {
            let last_writer = {
                let mut local = d.local.borrow_mut();
                let f = local.get_mut(&ino).expect("local file");
                if writes(flags) {
                    f.writers = f.writers.saturating_sub(1);
                } else {
                    f.readers = f.readers.saturating_sub(1);
                }
                writes(flags) && f.writers == 0
            };
            reply.send(Ok(()));
            // Its creation may have waited for it to be written.
            if last_writer {
                after_change(state, d, dir).await;
            }
            None
        }
        Fsync { reply, .. } => {
            // A loss the directory's fsync has not reported yet stays for it.
            let earlier = d.fsync_failed.borrow().contains(&dir);
            let r = write_all(state, d, dir).await;
            if r.is_err() && !earlier {
                d.fsync_failed.borrow_mut().remove(&dir);
            }
            reply.send(r);
            None
        }
        // A link of it: written first, then the stored way.
        req @ Link { .. } => {
            batch_first(state, d, dir).await;
            Some(req)
        }
        req => Some(req),
    }
}

/// After a local change of `dir`: written now when full, else asked for
/// `--deleg-batch-delay-ms` later.
async fn after_change(state: &mut FsState, d: &Rc<Delegations>, dir: u64) {
    if full(d, dir) {
        // Written now, in the background, files still open for writing too;
        // one being written already is waited for (it starts the next), which
        // bounds what waits in memory.
        if let Err(e) = land(state, d, dir).await.and_then(|()| start_batch(state, d, dir, true)) {
            tracing::warn!(dir, error = %format_args!("{e:#}"), "delegated batch");
        }
        return;
    }
    if d.pending(dir) > 0 && d.commit_asked.borrow_mut().insert(dir) {
        let to = d.shard_of(dir).clone();
        compio::runtime::spawn(async move {
            compio::time::sleep(Duration::from_millis(crate::params().deleg_batch_delay_ms.get())).await;
            crate::shard::forward(&to, FsRequest::DelegCommit { dir, wait: false });
        })
        .detach();
    }
}

/// Periodic sync: each delegated directory of this shard with a new file
/// open for writing gets a batch that takes it too, now, or as the next
/// batch when one is in flight (`finish_batch` starts it). The timed batches
/// leave such a file for later, and a directory in use is never given back as
/// idle, so without this its bytes stayed only here until its close.
pub fn sync_open_files(state: &mut FsState, peers: &Peers) {
    let d = &peers.deleg;
    let dirs: std::collections::BTreeSet<u64> =
        d.local.borrow().values().filter(|f| f.writers > 0 && f.flying.is_none() && d_shard(peers, f.dir) == peers.me).map(|f| f.dir).collect();
    for dir in dirs {
        if d.flights.borrow().contains_key(&dir) {
            d.take_open_next(dir);
        } else if let Err(e) = start_batch(state, d, dir, true) {
            tracing::warn!(dir, error = %format_args!("{e:#}"), "delegated batch");
        }
    }
}

fn full(d: &Delegations, dir: u64) -> bool {
    let (files, bytes) = d.waiting(dir);
    d.pending(dir) >= MAX_FILES || files >= MAX_FILES || bytes >= MAX_BYTES
}

/// `dir`'s batch written before a step that needs it. A failure is logged
/// only: the delegation was given back, and the step goes the stored way,
/// whose lease settles the record left first.
async fn batch_first(state: &mut FsState, d: &Rc<Delegations>, dir: u64) {
    if let Err(e) = write_all(state, d, dir).await {
        tracing::warn!(dir, error = %format_args!("{e:#}"), "delegated batch");
    }
}

/// Attribute changes made to a file while its batch is written: set on the
/// stored inode after it (a SETATTR to the file's owner), last value of each
/// field winning, as each SETATTR sets absolute values.
#[derive(Default)]
pub(crate) struct Patch {
    mode: Option<u32>,
    uid: Option<u32>,
    gid: Option<u32>,
    atime: Option<SystemTime>,
    mtime: Option<SystemTime>,
}

impl Patch {
    fn is_empty(&self) -> bool {
        self.mode.is_none() && self.uid.is_none() && self.gid.is_none() && self.atime.is_none() && self.mtime.is_none()
    }
}

/// A batch being written by its shard's committer (`start_batch`).
pub(crate) struct Flight {
    /// Its names (before, after): lost with them if the delegation goes
    /// while it is written (`Delegations::drop_dir`).
    pub(crate) names: Vec<(Vec<u8>, Option<DirentValue>, Option<DirentValue>)>,
    done: futures::future::Shared<futures::channel::oneshot::Receiver<()>>,
    outcome: std::cell::RefCell<Option<Outcome>>,
}

struct Outcome {
    written: Result<()>,
    b: batch::Batch,
    /// Files open when the batch was taken, the lease each asked for.
    open: Vec<(u64, u8)>,
    grants: Vec<Result<ino_lease::AcquireResult>>,
    dir_grants: std::collections::HashMap<u64, Result<ino_lease::AcquireResult>>,
    dirs_asked: Instant,
    t: Instant,
}

/// Everything `dir` changed here written: the batch being written, then
/// what waits (`FsRequest::DelegCommit` that waits, and every path that
/// needs the directory or a file as stored). A batch that fails gives the
/// delegation up: the record it left is settled by the directory's next
/// holder.
/// Ends because nothing adds to `dir`'s batch while this awaits: every
/// local change of a delegated directory is made on its own shard
/// (`Delegations::change_local`, called from `local_here` alone), and that
/// is this shard, held by this await.
pub async fn write_all(state: &mut FsState, d: &Rc<Delegations>, dir: u64) -> Result<()> {
    loop {
        land(state, d, dir).await?;
        // `finish_batch` starts one itself from what waited meanwhile, which
        // leaves nothing pending and a batch out.
        if d.flights.borrow().contains_key(&dir) {
            continue;
        }
        if d.pending(dir) == 0 {
            return Ok(());
        }
        start_batch(state, d, dir, true)?;
        if !d.flights.borrow().contains_key(&dir) {
            return Ok(());
        }
    }
}

/// The batch of `dir` being written, if any, landed and handed over (which
/// starts the next one if changes wait).
async fn land(state: &mut FsState, d: &Rc<Delegations>, dir: u64) -> Result<()> {
    let Some(f) = d.flights.borrow().get(&dir).cloned() else { return Ok(()) };
    if f.outcome.borrow().is_none() && f.done.clone().await.is_err() {
        // The committer went away (the mount is stopping): unsure, as a
        // failed batch.
        d.unsure(dir);
        d.flights.borrow_mut().remove(&dir);
        return Err(anyhow!("EIO: the batch of directory {dir} was not written"));
    }
    finish_batch(state, d, dir).await
}

/// Takes `dir`'s pending changes into a batch written by its shard's
/// committer, off the shard's request loop: local changes go on being
/// answered meanwhile. One batch at a time per directory (the settler takes
/// records in order); the next starts when it lands. `all`: a file still
/// open for writing goes too (else its creation waits for the next batch).
pub(crate) fn start_batch(state: &mut FsState, d: &Rc<Delegations>, dir: u64, all: bool) -> Result<()> {
    d.commit_asked.borrow_mut().remove(&dir);
    if d.flights.borrow().contains_key(&dir) || d.pending(dir) == 0 {
        return Ok(());
    }
    let Some(version) = state.held_leases.borrow().get(&dir).filter(|l| l.mode == MODE_DIR_DELEG && !l.revoked).map(|l| l.lease_epoch) else {
        d.unsure(dir);
        return Err(anyhow!("EIO: directory {dir} is no longer delegated; its changes not written are lost"));
    };
    let all = d.takes_open(dir) || all;
    let later: std::collections::HashSet<u64> = match all {
        true => Default::default(),
        false => d.local.borrow().iter().filter(|(_, f)| f.dir == dir && f.writers > 0).map(|(ino, _)| *ino).collect(),
    };
    let (names, counter) = d.take_batch(dir, &later).expect("pending implies held");
    // The files a name holds after the batch; the others are never written.
    let named: std::collections::HashSet<u64> = names.iter().filter_map(|(_, _, a)| a.map(|v| v.child_inode)).collect();
    let mut files = Vec::new();
    // Files open here, with the lease each asks for beside the batch: no one
    // else can ask for an inode not named yet.
    let mut open = Vec::new();
    let mut new_dirs = Vec::new();
    for (ino, f) in d.local.borrow_mut().iter_mut().filter(|(ino, f)| f.dir == dir && named.contains(ino)) {
        let mut m = f.meta.clone();
        if let Some(s) = m.stripe.as_mut() {
            let unit = s.unit_bytes as u64;
            s.reach = s.reach.max(m.size.div_ceil(unit) * unit);
        }
        if is_dir(&m) {
            new_dirs.push(*ino);
        } else if f.writers + f.readers > 0 {
            open.push((*ino, if f.writers > 0 { MODE_WRITE } else { MODE_READ }));
        }
        let data = bytes::Bytes::from(std::mem::take(&mut f.data));
        f.flying = Some(data.clone());
        files.push(batch::NewFile { ino: *ino, meta: m, data });
    }
    d.recount(dir);
    let b = batch::Batch { names, files };
    if b.names.is_empty() && b.files.is_empty() {
        return Ok(());
    }
    let lease = ino_lease::InoLease { ino: dir, lease_epoch: version };
    // Increasing within a grant up to 2^20 batches; past that an order only
    // matters between records left behind (a record delete that failed).
    let batch_no = (version << 20) | (counter & 0xF_FFFF);
    let (tx, rx) = futures::channel::oneshot::channel::<()>();
    let flight = Rc::new(Flight { names: b.names.clone(), done: futures::FutureExt::shared(rx), outcome: Default::default() });
    d.flights.borrow_mut().insert(dir, flight.clone());
    let committer = d.committer_of(dir);
    let to = d.shard_of(dir).clone();
    let (client, holder) = (state.client.clone(), state.client_id.clone());
    compio::runtime::spawn(async move {
        let t = Instant::now();
        let mut st = committer.lock().await;
        // A new directory is delegated to this mount from its batch, asked
        // for before its name is written: no one else can have changed it
        // then, so it starts with an empty set.
        let dirs_asked = Instant::now();
        let dir_grants: std::collections::HashMap<u64, Result<ino_lease::AcquireResult>> = match new_dirs.is_empty() {
            true => Default::default(),
            false => {
                let asked = futures::future::join_all(new_dirs.iter().map(|&ino| {
                    let (client, holder) = (client.clone(), holder.clone());
                    async move { (ino, ino_lease::acquire(&client, &holder, ino, MODE_DIR_DELEG).await) }
                }))
                .await;
                asked.into_iter().collect()
            }
        };
        let asks = futures::future::join_all(open.iter().map(|&(ino, mode)| {
            let (client, holder) = (client.clone(), holder.clone());
            async move { ino_lease::acquire(&client, &holder, ino, mode).await }
        }));
        let (written, grants) = futures::join!(Box::pin(batch::commit(&mut st, dir, lease, batch_no, &b)), asks);
        drop(st);
        *flight.outcome.borrow_mut() = Some(Outcome { written, b, open, grants, dir_grants, dirs_asked, t });
        if tx.send(()).is_err() {
            tracing::debug!(dir, "a batch landed with no one waiting on it");
        }
        crate::shard::forward(&to, FsRequest::BatchDone { dir });
    })
    .detach();
    Ok(())
}

/// A batch that landed, on its directory's shard (`FsRequest::BatchDone`,
/// or whoever waited for it): its files handed to their shards, or, if it
/// failed, the delegation given up and its changes reported lost. The next
/// batch starts if changes wait.
pub(crate) async fn finish_batch(state: &mut FsState, d: &Rc<Delegations>, dir: u64) -> Result<()> {
    let Some(flight) = d.flights.borrow().get(&dir).cloned() else { return Ok(()) };
    let Some(o) = flight.outcome.borrow_mut().take() else { return Ok(()) };
    d.flights.borrow_mut().remove(&dir);
    let (client, holder) = (state.client.clone(), state.client_id.clone());
    let Outcome { written, b, open, grants, dir_grants, dirs_asked, t } = o;
    if let Err(e) = written {
        tracing::error!(dir, error = %format_args!("{e:#}"), "a delegated directory's batch failed; its names are given up");
        d.restore_batch(dir, &b.names);
        for (ino, g) in open.iter().map(|(ino, _)| *ino).zip(&grants).chain(dir_grants.iter().map(|(ino, g)| (*ino, g))) {
            if let Ok(ino_lease::AcquireResult::Granted(_)) = g {
                if let Err(e) = ino_lease::release(&client, &holder, ino).await {
                    tracing::warn!(ino, error = %e, "a lease asked for beside a failed batch not given back; it lapses");
                }
            }
        }
        // Given back now, so the next change asks again and settles the
        // record before it writes.
        crate::deleg::give_back(state, dir).await;
        d.unsure(dir);
        return Err(anyhow!("EIO: batch of directory {dir}: {e:#}"));
    }
    // Written under the delegation: the partition still holds it.
    state.note_seen(dir, t);
    tracing::debug!(dir, files = b.files.len(), names = b.names.len(), took = ?t.elapsed(), "delegated batch written");
    BATCHES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut grants: std::collections::HashMap<u64, (u8, Result<ino_lease::AcquireResult>)> =
        open.iter().zip(grants).map(|(&(ino, mode), g)| (ino, (mode, g))).collect();
    // Each file goes to the shard owning it: the kernel's lookups counted
    // here, and its state if open. Taken out of `local` and queued there in
    // one step, so every later request for it finds it there.
    // No await from taking a file out of `local` to queuing it on its shard:
    // a request routed there meanwhile would run before its hand-over.
    let me = state.shard_of.map_or(0, |(_, me)| me);
    // Leases asked for and not needed: a new directory recalled already, a
    // file every fd closed while the batch was written.
    let mut unneeded = Vec::new();
    let granted = |g: Option<&Result<ino_lease::AcquireResult>>| matches!(g, Some(Ok(ino_lease::AcquireResult::Granted(_))));
    for f in b.files {
        let Some(l) = d.local.borrow_mut().remove(&f.ino) else {
            // Dropped with the delegation while written (reported lost).
            if granted(grants.get(&f.ino).map(|(_, g)| g)) || granted(dir_grants.get(&f.ino)) {
                unneeded.push(f.ino);
            }
            continue;
        };
        if is_dir(&f.meta) {
            let recalled = d.recalled_new.borrow_mut().remove(&f.ino);
            match dir_grants.get(&f.ino) {
                Some(Ok(ino_lease::AcquireResult::Granted(info))) if !recalled => {
                    let slot = FuseLease { writer_refs: 0, reader_refs: 0, mode: MODE_DIR_DELEG, lease_epoch: info.version, revoked: false };
                    state.held_leases.borrow_mut().insert(f.ino, slot);
                    state.note_seen(f.ino, dirs_asked);
                    d.born(f.ino);
                }
                Some(Ok(ino_lease::AcquireResult::Granted(_))) => unneeded.push(f.ino),
                other => tracing::debug!(dir = f.ino, answer = ?other.map(|g| g.as_ref().map(|_| ())), "a new directory not delegated"),
            }
        }
        let open = match grants.remove(&f.ino) {
            Some((_, Ok(ino_lease::AcquireResult::Granted(_)))) if l.writers + l.readers == 0 => {
                unneeded.push(f.ino);
                None
            }
            Some((mode, g)) => Some(stored_and_open(state, f.ino, f.meta, &l, mode, g)),
            None => None,
        };
        let owner = autumn_fs::state::ino_shard(f.ino, d.shards());
        if owner == me {
            if let Some(o) = open {
                state.inodes.insert(f.ino, adopted_state(o));
            }
        } else {
            let lookups = state.lookup_count.remove(&f.ino).unwrap_or(0);
            if lookups > 0 || open.is_some() {
                crate::shard::forward(d.shard_of(f.ino), FsRequest::Adopt { ino: f.ino, lookups, open });
            }
        }
        // Attribute changes made while the batch was written: on the stored
        // inode now, queued behind the hand-over.
        if !l.patch.is_empty() {
            let at = |t: Option<SystemTime>| t.map(fuser::TimeOrNow::SpecificTime);
            let p = l.patch;
            let reply = crate::bridge::Reply::new(move |r: anyhow::Result<fuser::FileAttr>| {
                if let Err(e) = r {
                    tracing::warn!(error = %format_args!("{e:#}"), "an attribute change made while its file's batch was written did not land");
                }
            });
            let req = FsRequest::SetAttr { ino: f.ino, mode: p.mode, uid: p.uid, gid: p.gid, size: None, atime: at(p.atime), mtime: at(p.mtime), reply };
            crate::shard::forward(d.shard_of(f.ino), req);
        }
    }
    let released = futures::future::join_all(unneeded.iter().map(|&ino| {
        let (client, holder) = (client.clone(), holder.clone());
        async move { (ino, ino_lease::release(&client, &holder, ino).await) }
    }))
    .await;
    for (ino, r) in released {
        if let Err(e) = r {
            tracing::warn!(ino, error = %e, "a lease asked for beside a batch and not needed not given back; it lapses");
        }
    }
    // Changes made meanwhile: the next batch at once (open writers too when
    // what waits is full).
    if d.pending(dir) > 0 {
        if let Err(e) = start_batch(state, d, dir, full(d, dir)) {
            tracing::warn!(dir, error = %format_args!("{e:#}"), "delegated batch");
        }
    }
    Ok(())
}

fn flying(d: &Delegations, ino: u64) -> bool {
    d.local.borrow().get(&ino).is_some_and(|f| f.flying.is_some())
}

fn is_dir(m: &InodeMeta) -> bool {
    m.mode & meta::S_IFMT == meta::S_IFDIR
}

/// The mount's state of an open file handed over (`FsRequest::Adopt`).
pub(crate) fn adopted_state(o: Adopted) -> InodeState {
    InodeState {
        meta: o.meta,
        write_epoch: 0,
        write_buf: None,
        pending_flushes: Default::default(),
        flush_error: None,
        dirty: false,
        open_count: o.open_count,
        extents: Some(o.extents),
        cached_version: o.cached_version,
    }
}

/// A file written by its batch while open here: one of the mount's files
/// from now on, under the lease asked for beside the batch (its slot, in
/// the table the shards share), and its state for the shard owning it.
fn stored_and_open(state: &mut FsState, ino: u64, m: InodeMeta, l: &Local, mode: u8, grant: Result<ino_lease::AcquireResult>) -> Adopted {
    let unit = m.stripe.as_ref().map_or(autumn_fs::schema::MAX_EXTENT as u64, |s| s.unit_bytes as u64);
    let extents: Vec<(u64, u32)> = (0..m.size.div_ceil(unit)).map(|k| (k * unit, (m.size - k * unit).min(unit) as u32)).collect();
    // A refused or failed ask (an error, or another mount that took the
    // name's file between the names and the grant) leaves the slot revoked,
    // as a lost lease does: WRITE calls refused. The fds are counted apart
    // (`FsState::open_here`), so a removal waits for the last of them.
    let (version, revoked) = match grant {
        Ok(ino_lease::AcquireResult::Granted(info)) => (info.version, false),
        other => {
            tracing::warn!(ino, answer = ?other.map(|_| ()), "a file written by its batch has no lease");
            (0, true)
        }
    };
    let slot = FuseLease { writer_refs: l.writers, reader_refs: l.readers, mode, lease_epoch: version, revoked };
    state.held_leases.borrow_mut().insert(ino, slot);
    state.note_open(ino, l.writers + l.readers);
    Adopted { meta: m, open_count: l.writers + l.readers, extents, cached_version: version }
}
