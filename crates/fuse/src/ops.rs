//! fuser::Filesystem trait implementation.
//!
//! Each callback runs on fuser's session thread, sends an FsRequest over the
//! bridge channel carrying a `Reply` that answers the kernel, and returns at
//! once (INIT alone waits: fuser answers it from the return value).

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::time::Duration;

use fuser::{
    Filesystem, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry,
    ReplyOpen, ReplyStatfs, ReplyWrite, Request, TimeOrNow,
};

use crate::bridge::*;

/// FUSE attr/entry cache TTL (`--attr-ttl-secs`; 30 s, from 3FS).
fn ttl() -> Duration {
    Duration::from_secs(crate::params().attr_ttl_secs.get())
}

/// Background requests (readahead READs) the kernel keeps in flight.
fn max_background() -> u16 {
    crate::params().max_background.get()
}

/// The FUSE filesystem implementation. Lives on fuser threads.
/// Sends all requests to the compio thread via the bridge channel.
pub struct AutumnFs {
    tx: futures::channel::mpsc::UnboundedSender<FsRequest>,
    deadlines: Deadlines,
    mountpoint: std::path::PathBuf,
    /// The kernel readahead window is set on the first request after INIT.
    readahead: std::sync::Once,
}

impl AutumnFs {
    pub fn new(
        tx: futures::channel::mpsc::UnboundedSender<FsRequest>,
        mountpoint: std::path::PathBuf,
    ) -> Self {
        Self {
            tx,
            deadlines: Deadlines::start(reply_timeout()),
            mountpoint,
            readahead: std::sync::Once::new(),
        }
    }

    /// A reply that `answer` turns into the kernel's answer.
    fn reply<T: 'static>(&self, answer: impl FnOnce(anyhow::Result<T>) + Send + 'static) -> Reply<T> {
        self.deadlines.reply(answer)
    }

    /// Hand `req` to the compio side. A closed channel hands it back, and
    /// dropping it answers its reply with EIO.
    fn submit(&self, req: FsRequest) {
        // The kernel overwrites the bdi window while it processes the INIT
        // reply, so the write waits for proof that it has: a request that is
        // not INIT. `Once` is an acquire load once it has run, and the one
        // request that does run it pays a /proc read and a sysfs write — both
        // plain kernel calls, nothing that waits on this thread (a `stat` of
        // the mount point would, which is why it is not used; `readahead.rs`).
        // The mountinfo read grows with the namespace's mount count, so on a
        // node with thousands of them that one request can cost milliseconds.
        self.readahead.call_once(|| crate::readahead::set_window(&self.mountpoint));
        if self.tx.unbounded_send(req).is_err() {
            tracing::error!("fs bridge channel closed — replying EIO");
        }
    }
}

impl Filesystem for AutumnFs {
    fn init(
        &mut self,
        _req: &Request<'_>,
        config: &mut fuser::KernelConfig,
    ) -> Result<(), libc::c_int> {
        // Ask for big requests, so a userspace 8 MiB read or write arrives as
        // few FUSE calls rather than a stream of 128 KiB ones.
        //
        // `set_max_write` does nothing without the `abi-7-28` feature on the
        // `fuser` dependency: `FUSE_MAX_PAGES` and the INIT reply's `max_pages`
        // field are both compiled out below it, and without them the kernel
        // clamps EVERY request to its 32-page default — 128 KiB. Built against
        // `abi-7-12` this line was inert for as long as it had existed; a 4 GiB
        // write arrived as 32768 calls of 128 KiB and reads were chopped the
        // same way, worth 45% of the read path (898 -> 1621 MiB/s on a 4 GiB
        // file, alternating A/B, when the feature was enabled).
        //
        // 1 MiB is not a tuning choice, it is the ceiling: the kernel clamps
        // `max_pages` to FUSE_MAX_MAX_PAGES (256), so asking for 4 or 8 MiB
        // changes nothing — measured, the request count stays at exactly 4096
        // for 4 GiB either way. (Linux 6.10+ makes that clamp a sysctl, so it
        // is the ceiling on this kernel, not a constant of the protocol.)
        //
        // Readahead is NOT negotiated here: INIT can only lower it (the kernel
        // offers its bdi default, 128 KiB, and takes the min), and raising it
        // means writing sysfs. The daemon does write it (`--readahead-kb`), but
        // from the first request AFTER this reply — the kernel sets the bdi's
        // ra_pages while processing it, so a write from in here is overwritten.
        // See `readahead.rs`; failure there is a WARN, never a failed mount.
        let _ = config.set_max_write(1024 * 1024);
        // A readahead window is sent as background READs of up to 1 MiB each,
        // and the kernel stops issuing async readahead once the background
        // queue reaches the congestion threshold — fuser's defaults (16, 12)
        // would cap a 16 MiB window at 12 requests in flight.
        if let Err(nearest) = config.set_max_background(max_background()) {
            tracing::warn!(nearest, "kernel refused max_background");
        }
        if let Err(nearest) = config.set_congestion_threshold(max_background() * 3 / 4) {
            tracing::warn!(nearest, "kernel refused congestion_threshold");
        }
        // A link's target never changes, so the kernel may keep READLINK
        // answers in its page cache instead of asking on every path walk
        // through the link (a HuggingFace snapshot opens each file that way).
        if let Err(e) = config.add_capabilities(fuser::consts::FUSE_CACHE_SYMLINKS) {
            tracing::warn!(unsupported = e, "kernel refused FUSE_CACHE_SYMLINKS");
        }
        // `flock` is arbitrated HERE, so two mounts of one tree exclude each
        // other (a kernel JIT cache's lock file). Without the flag the kernel
        // keeps judging locks inside one mount and two ranks each "take" the
        // same lock.
        //
        // TRAP: the flag is all-or-nothing and `FUSE_POSIX_LOCKS` (1 << 1) is
        // its `fcntl` twin, deliberately NOT asked for — fcntl byte-range
        // locks stay the kernel's, mount-local (docs/ops.md). What makes that
        // load-bearing: fuser drops `lk_flags`, so `setlk` cannot tell a
        // flock from an fcntl lock, and `file_lock` treats EVERY request as
        // whole-file. Adding POSIX_LOCKS would therefore collapse every byte
        // range onto the whole file, silently, with nothing in fuser able to
        // detect it. See `crates/fuse/CLAUDE.md`.
        if let Err(e) = config.add_capabilities(fuser::consts::FUSE_FLOCK_LOCKS) {
            tracing::warn!(unsupported = e, "kernel refused FUSE_FLOCK_LOCKS — flock stays mount-local");
        }
        let (reply, rx) = reply_channel();
        match call_sync(&self.tx, FsRequest::Init { reply }, rx) {
            Ok(()) => Ok(()),
            Err(e) => {
                tracing::error!(error = %e, "init failed");
                Err(libc::EIO)
            }
        }
    }

    fn destroy(&mut self) {
        let _ = self.tx.unbounded_send(FsRequest::Destroy);
    }

    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        self.submit(FsRequest::Lookup {
            parent,
            name: name.to_owned(),
            reply: self.reply(move |res| match res {
                Ok((attr, _ino)) => reply.entry(&ttl(), &attr, 0),
                Err(_) => reply.error(libc::ENOENT),
            }),
        });
    }

    fn forget(&mut self, _req: &Request<'_>, ino: u64, nlookup: u64) {
        let _ = self.tx.unbounded_send(FsRequest::Forget { ino, nlookup });
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, _fh: Option<u64>, reply: ReplyAttr) {
        self.submit(FsRequest::GetAttr { ino, reply: self.reply(move |res| match res {
            Ok(attr) => reply.attr(&ttl(), &attr),
            Err(_) => reply.error(libc::ENOENT),
        }) });
    }

    fn setattr(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        _fh: Option<u64>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        self.submit(FsRequest::SetAttr {
            ino,
            mode,
            uid,
            gid,
            size,
            atime,
            mtime,
            // Mapped like every other op, not a flat EIO. A size change is a
            // write, so it meets the writer-lease fence: both the deferred
            // write lease (`write::ensure_write_lease`) and a segmented file
            // held elsewhere (`segment::hold_transient_write`) answer EBUSY
            // here, which an application must be able to tell from a storage
            // failure — the reason `err_to_errno` has that arm at all.
            reply: self.reply(move |res| match res {
                Ok(attr) => reply.attr(&ttl(), &attr),
                Err(e) => reply.error(err_to_errno(&e)),
            }),
        });
    }

    fn mkdir(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        _umask: u32,
        reply: ReplyEntry,
    ) {
        self.submit(FsRequest::Mkdir {
            parent,
            name: name.to_owned(),
            mode,
            by: caller(req),
            reply: self.reply(move |res| match res {
                Ok(attr) => reply.entry(&ttl(), &attr, 0),
                Err(e) => {
                    let code = err_to_errno(&e);
                    reply.error(code);
                }
            }),
        });
    }

    fn rmdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.submit(FsRequest::Rmdir {
            parent,
            name: name.to_owned(),
            reply: self.reply(move |res| match res {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(err_to_errno(&e)),
            }),
        });
    }

    fn unlink(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.submit(FsRequest::Unlink {
            parent,
            name: name.to_owned(),
            reply: self.reply(move |res| match res {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(err_to_errno(&e)),
            }),
        });
    }

    fn rename(
        &mut self,
        _req: &Request<'_>,
        old_parent: u64,
        old_name: &OsStr,
        new_parent: u64,
        new_name: &OsStr,
        flags: u32,
        reply: ReplyEmpty,
    ) {
        // `renameat2` flags are NOT supported, and saying so is load-bearing:
        // the rename below is a plain POSIX clobbering rename, so honouring a
        // flag we cannot implement by ignoring it DESTROYS data. Reproduced
        // with `RENAME_EXCHANGE` (2) on a mount: the call returned SUCCESS and
        // performed a one-way rename, leaving the destination holding the
        // source's bytes and the destination's own content gone.
        //
        // This became reachable when the `fuser` dependency moved to
        // `abi-7-28`: below `abi-7-23` the `FUSE_RENAME2` opcode is not parsed,
        // so the kernel got ENOSYS, set `no_rename2` and answered the caller
        // EINVAL itself. The flags argument existed before that and was
        // ignored safely only because nothing could ever set it.
        //
        // `RENAME_NOREPLACE` (1) does not reach us at all — the VFS answers
        // EEXIST before dispatching — but it is refused here too rather than
        // relying on that.
        if flags != 0 {
            reply.error(libc::EINVAL);
            return;
        }
        self.submit(FsRequest::Rename {
            old_parent,
            old_name: old_name.to_owned(),
            new_parent,
            new_name: new_name.to_owned(),
            reply: self.reply(move |res| match res {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(err_to_errno(&e)),
            }),
        });
    }

    fn link(&mut self, _req: &Request<'_>, ino: u64, parent: u64, name: &OsStr, reply: ReplyEntry) {
        self.submit(FsRequest::Link {
            ino,
            parent,
            name: name.to_owned(),
            reply: self.reply(move |res| match res {
                Ok(attr) => reply.entry(&ttl(), &attr, 0),
                Err(e) => reply.error(err_to_errno(&e)),
            }),
        });
    }

    fn symlink(&mut self, req: &Request<'_>, parent: u64, link_name: &OsStr, target: &Path, reply: ReplyEntry) {
        self.submit(FsRequest::Symlink {
            parent,
            name: link_name.to_owned(),
            target: target.as_os_str().as_bytes().to_vec(),
            by: caller(req),
            reply: self.reply(move |res| match res {
                Ok(attr) => reply.entry(&ttl(), &attr, 0),
                Err(e) => reply.error(err_to_errno(&e)),
            }),
        });
    }

    fn readlink(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyData) {
        self.submit(FsRequest::Readlink { ino, reply: self.reply(move |res: anyhow::Result<Vec<u8>>| match res {
            Ok(target) => reply.data(&target),
            Err(e) => reply.error(err_to_errno(&e)),
        }) });
    }

    fn create(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        _umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        self.submit(FsRequest::Create {
            parent,
            name: name.to_owned(),
            mode,
            flags,
            by: caller(req),
            reply: self.reply(move |res| match res {
                Ok((attr, fh)) => reply.created(&ttl(), &attr, 0, fh, 0),
                Err(e) => reply.error(err_to_errno(&e)),
            }),
        });
    }

    fn open(&mut self, _req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        self.submit(FsRequest::Open {
            ino,
            flags,
            reply: self.reply(move |res| match res {
                // Every open goes through the kernel page cache; whether the
                // cached pages survive this open is the dispatcher's call
                // (`open_keeps_page_cache`).
                Ok((fh, open_flags)) => reply.opened(fh, open_flags),
                Err(e) => reply.error(err_to_errno(&e)),
            }),
        });
    }

    fn read(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        // Async-reply read (autumn-fuse perf fix #1): hand `reply`
        // straight to compio thread and return immediately. The fuser
        // single-threaded dispatch loop is then free to read the next
        // /dev/fuse request while this read's parallel chunks are in
        // flight on compio. Without this fix, fuser blocked here on the
        // call_sync std::mpsc reply, capping aggregate FUSE read
        // throughput at ~13 k ops/s regardless of client/dispatcher
        // concurrency.
        if let Err(e) = self.tx.unbounded_send(FsRequest::Read {
            ino,
            offset,
            size,
            fuse_reply: reply,
        }) {
            // Channel closed — the bridge is gone. Recover `reply` out of the
            // rejected message and answer EIO.
            //
            // This used to just log and return, on the reasoning that "fuser
            // times out". It does not: FUSE has no timeout, so a request the
            // daemon never answers leaves that caller blocked in
            // uninterruptible sleep FOREVER, holding whatever locks it held.
            // Every other op here is safe because `call_sync`'s timeout still
            // ends with `reply.error(EIO)`; Read was the one path that could
            // strand the kernel, precisely because it hands `reply` away.
            tracing::error!("fuse Read: bridge channel closed — replying EIO");
            if let FsRequest::Read { fuse_reply, .. } = e.into_inner() {
                fuse_reply.error(libc::EIO);
            }
        }
    }

    fn write(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        data: &[u8],
        _write_flags: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        self.submit(FsRequest::Write {
            ino,
            offset,
            data: data.to_vec(),
            reply: self.reply(move |res| match res {
                Ok(written) => reply.written(written),
                Err(e) => reply.error(err_to_errno(&e)),
            }),
        });
    }

    fn flush(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        _lock_owner: u64,
        reply: ReplyEmpty,
    ) {
        self.submit(FsRequest::Flush { ino, reply: self.reply(move |res| match res {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(err_to_errno(&e)),
        }) });
    }

    fn release(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        flags: i32,
        lock_owner: Option<u64>,
        flush: bool,
        reply: ReplyEmpty,
    ) {
        // The kernel sends no unlock of its own for the `flock`s this fd held:
        // it sets `FUSE_RELEASE_FLOCK_UNLOCK` on the RELEASE and expects them
        // dropped here (fuser does not surface that bit, and the owner it
        // names is the one the locks were taken under). Its own request, ahead
        // of the RELEASE on the same shard's queue, so a deferred release
        // (write-behind) does not hold the lock on.
        if let Some(owner) = lock_owner {
            self.submit(FsRequest::SetLk {
                ino,
                owner,
                kind: None,
                deadline: None,
                wait: Duration::from_millis(0),
                reply: crate::bridge::Reply::new(move |res: anyhow::Result<()>| {
                    if let Err(e) = res {
                        // The only error an unlock can carry: it was never
                        // handled. The lock then stands until its lease lapses.
                        tracing::warn!(ino, error = %format_args!("{e:#}"), "this fd's locks were not dropped");
                    }
                }),
            });
        }
        self.submit(FsRequest::Release {
            ino,
            flags,
            flush,
            reply: self.reply(move |res| match res {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(err_to_errno(&e)),
            }),
        });
    }

    /// `flock` only: `FUSE_POSIX_LOCKS` is not negotiated, so the kernel
    /// sends no `fcntl` lock here and `start` / `end` are always the whole
    /// file. fuser does not surface `FUSE_LK_FLOCK`, so there is nothing to
    /// check that against (`init`).
    fn setlk(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        lock_owner: u64,
        _start: u64,
        _end: u64,
        typ: i32,
        _pid: u32,
        sleep: bool,
        reply: ReplyEmpty,
    ) {
        let kind = match typ {
            libc::F_RDLCK => Some(autumn_fs::file_lock::Kind::Shared),
            libc::F_WRLCK => Some(autumn_fs::file_lock::Kind::Exclusive),
            libc::F_UNLCK => None,
            other => {
                tracing::warn!(ino, typ = other, "setlk: unknown lock type");
                reply.error(libc::EINVAL);
                return;
            }
        };
        // A blocking request is asked again until this moment and then
        // answered EINTR, which is what a signal would have done; an
        // application blocking on a lock retries. Unbounded, a killed waiter
        // would hang in the kernel: fuser answers FUSE_INTERRUPT ENOSYS and
        // never names the request, so nothing here can learn of the signal,
        // and the kernel waits out an in-flight request uninterruptibly.
        let deadline = sleep.then(|| {
            std::time::Instant::now() + Duration::from_secs(crate::params().reply_timeout_secs.get())
        });
        let answer = move |res: anyhow::Result<()>| match res {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(err_to_errno(&e)),
        };
        self.submit(FsRequest::SetLk {
            ino,
            owner: lock_owner,
            kind,
            deadline,
            wait: Duration::from_millis(0),
            // A blocking request outlives the reply deadline on purpose and is
            // answered by its own; everything else keeps the watchdog.
            reply: match sleep {
                true => crate::bridge::Reply::new(answer),
                false => self.reply(answer),
            },
        });
    }

    fn fsync(&mut self, _req: &Request<'_>, ino: u64, _fh: u64, datasync: bool, reply: ReplyEmpty) {
        self.submit(FsRequest::Fsync {
            ino,
            datasync,
            reply: self.reply(move |res| match res {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(err_to_errno(&e)),
            }),
        });
    }

    fn fsyncdir(&mut self, _req: &Request<'_>, ino: u64, _fh: u64, _datasync: bool, reply: ReplyEmpty) {
        self.submit(FsRequest::FsyncDir {
            ino,
            reply: self.reply(move |res| match res {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(err_to_errno(&e)),
            }),
        });
    }

    fn opendir(&mut self, _req: &Request<'_>, _ino: u64, _flags: i32, reply: ReplyOpen) {
        reply.opened(0, 0);
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        self.submit(FsRequest::Readdir {
            ino,
            offset,
            reply: self.reply(move |res: anyhow::Result<Vec<ReaddirEntry>>| match res {
                Ok(entries) => {
                    for e in entries {
                        // M1: core entries carry a DT_* byte;
                        // convert to fuser::FileType at the reply boundary.
                        if reply.add(
                            e.ino,
                            e.offset,
                            crate::attr::dt_to_filetype(e.kind),
                            &e.name,
                        ) {
                            break; // buffer full
                        }
                    }
                    reply.ok();
                }
                Err(e) => reply.error(err_to_errno(&e)),
            }),
        });
    }

    fn releasedir(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        _fh: u64,
        _flags: i32,
        reply: ReplyEmpty,
    ) {
        reply.ok();
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        self.submit(FsRequest::Statfs { reply: self.reply(move |res: anyhow::Result<StatfsData>| match res {
            Ok(s) => reply.statfs(
                s.blocks, s.bfree, s.bavail, s.files, s.ffree, s.bsize, s.namelen, 0,
            ),
            Err(_) => {
                // A request that was dropped or timed out (a stopped shard)
                // knows nothing new: answer the last capacity this mount was
                // told, or zeros if it never was. Not a plausible-looking
                // default — that reads as a healthy small cluster.
                let s = crate::statfs::recall();
                reply.statfs(s.blocks, s.bfree, s.bavail, s.files, s.ffree, s.bsize, s.namelen, 0);
            }
        }) });
    }
}

use std::time::SystemTime;

/// Map error message to errno.
fn err_to_errno(e: &anyhow::Error) -> i32 {
    let msg = e.to_string();
    if msg.contains("ESTALE") {
        // ENOENT tells the kernel the path does not exist, which it believes
        // about a name it resolved from its own cached dentry; ESTALE makes it
        // revalidate that dentry instead. `dispatch::stale_handle` has the
        // measurement.
        //
        // Ahead of the ENOENT arm as a belt, not because it decides today: a
        // stale handle is raised exactly where the inode is ABSENT, so the two
        // conditions describe one state, and only the message's wording — which
        // carries neither "ENOENT" nor "not found" — keeps it off that arm.
        // Swapping the two therefore changes nothing (measured), while this
        // order holds even if the wording drifts. `errno_tests` pins the
        // outcome rather than either rationale.
        libc::ESTALE
    } else if msg.contains("ENOENT") || msg.contains("not found") {
        libc::ENOENT
    } else if msg.contains("EEXIST") {
        libc::EEXIST
    } else if msg.contains("ENOTDIR") {
        libc::ENOTDIR
    } else if msg.contains("ENOTEMPTY") {
        libc::ENOTEMPTY
    } else if msg.contains("EISDIR") {
        libc::EISDIR
    } else if msg.contains("EINVAL") {
        libc::EINVAL
    } else if msg.contains("ENAMETOOLONG") {
        libc::ENAMETOOLONG
    } else if msg.contains("ELOOP") {
        libc::ELOOP
    } else if msg.contains("EWOULDBLOCK") {
        // A lock another owner holds, asked for with LOCK_NB. The arms above
        // win on a substring, so this rests on no lease-conflict message
        // containing one of theirs (`registry::held_by` and its siblings are a
        // fixed set of literals; none does).
        libc::EWOULDBLOCK
    } else if msg.contains("EINTR") {
        libc::EINTR
    } else if msg.contains("EBUSY") {
        // A writer-lease conflict surfaces as EBUSY so apps can
        // distinguish "another client holds the file" from real I/O failure.
        // Without this mapping the conflict looked like an EIO,
        // indistinguishable from a storage outage.
        //
        // The companion "lease mode mismatch" arm is GONE with the state it
        // described: this mount refusing its own second open because one `mode`
        // slot could not hold a writer and a reader at once. A conflict is now
        // only ever another CLIENT's writer, which the manager reports.
        libc::EBUSY
    } else {
        // Catch-all EIO. Log the unmapped error at WARN so operators can see
        // what actually failed — pre-this the app just got a bare EIO with no
        // cause (a real I/O failure, a fence rejection, an ENOSPC, a UCX/routing
        // error all looked identical). Only fires on the unexpected fallthrough,
        // not on the mapped ENOENT/EEXIST/... cases, so it stays low-noise.
        tracing::warn!("fuse op → EIO (unmapped error): {msg}");
        libc::EIO
    }
}

/// The owner of what a request creates.
fn caller(req: &Request<'_>) -> autumn_fs::meta::Creator {
    autumn_fs::meta::Creator::Caller { uid: req.uid(), gid: req.gid() }
}

#[cfg(test)]
mod errno_tests {
    use super::*;

    /// The producer of a stale handle against the mapper that reads it, pinned
    /// end to end because they sit in different files with only the text
    /// joining them. Mapping this one to ENOENT is the bug it was written for,
    /// so that is what the assertion names.
    #[test]
    fn a_stale_handle_is_estale_and_not_enoent() {
        assert_eq!(err_to_errno(&crate::dispatch::stale_handle(42)), libc::ESTALE);
    }

    /// Same mapping for the inode that is still there with no name left: the
    /// kernel must look the name up again, not be told the path is missing.
    /// Separate producers because only one of them is true of each state, and
    /// the message is what an operator reads in the log.
    #[test]
    fn a_nameless_inode_is_estale_and_not_enoent() {
        assert_eq!(err_to_errno(&crate::dispatch::nameless_inode(42)), libc::ESTALE);
    }

    /// Everything else that says "gone" still means the path: a LOOKUP of a
    /// name nobody created, and a KV read that found no key.
    #[test]
    fn a_missing_name_is_still_enoent() {
        assert_eq!(err_to_errno(&anyhow::anyhow!("ENOENT")), libc::ENOENT);
        assert_eq!(err_to_errno(&anyhow::anyhow!("not found")), libc::ENOENT);
        assert_eq!(err_to_errno(&anyhow::anyhow!("ENOENT: inode 7 is gone")), libc::ENOENT);
    }

    /// A transient that merely CONTAINS the words. A routing exhaustion reads
    /// like this, and must not become a stale handle: the kernel would throw
    /// away a good dentry over a blip. The Open arm keeps it off that path by
    /// asking the store (`dispatch::record_is_absent`) instead of the message;
    /// this pins the mapping end of the same rule, so a `stale_handle` that
    /// started wrapping the cause would be caught here.
    #[test]
    fn a_routing_failure_is_not_a_stale_handle() {
        let e = anyhow::anyhow!("KV get: connection error: get after 10 refreshes: key not found");
        assert_eq!(err_to_errno(&e), libc::ENOENT);
    }
}
