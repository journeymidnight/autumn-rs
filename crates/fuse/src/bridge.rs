//! FUSE thread ↔ compio thread bridge.
//!
//! `fuser` callbacks run on fuser's one session thread. `ClusterClient` uses
//! `Rc<RpcClient>`, which is `!Send`, so requests cross over a
//! `futures::channel::mpsc::unbounded` channel and the compio side awaits it.
//! A callback does not wait for its answer: the request carries a [`Reply`]
//! that answers the kernel from wherever the result is produced, so the
//! session thread goes straight back to reading `/dev/fuse`. Waiting there
//! made the whole mount one request at a time.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};

type Answer<T> = Box<dyn FnOnce(Result<T>) + Send>;

/// The one answer to one request. Whichever comes first answers: `send`, the
/// deadline (`Deadlines`, answers EIO), or dropping it unsent (answers EIO at
/// once, as a dropped channel used to). The rest find it taken and do nothing.
pub struct Reply<T> {
    slot: Arc<Mutex<Option<Answer<T>>>>,
}

impl<T> Reply<T> {
    pub fn new(answer: impl FnOnce(Result<T>) + Send + 'static) -> Self {
        Self { slot: Arc::new(Mutex::new(Some(Box::new(answer)))) }
    }

    /// `false` when the deadline answered first.
    pub fn send(self, result: Result<T>) -> bool {
        match take(&self.slot) {
            Some(answer) => {
                answer(result);
                true
            }
            None => false,
        }
    }
}

impl<T> Drop for Reply<T> {
    fn drop(&mut self) {
        if let Some(answer) = take(&self.slot) {
            answer(Err(anyhow!("request dropped unanswered")));
        }
    }
}

fn take<T>(slot: &Mutex<Option<T>>) -> Option<T> {
    slot.lock().unwrap_or_else(|p| p.into_inner()).take()
}

/// A reply whose deadline can answer it.
trait Pending: Send + Sync {
    /// Answer with a timeout unless already answered.
    fn expire(&self);
    fn answered(&self) -> bool;
}

impl<T> Pending for Mutex<Option<Answer<T>>> {
    fn expire(&self) {
        if let Some(answer) = take(self) {
            answer(Err(anyhow!("fs reply timeout")));
        }
    }
    fn answered(&self) -> bool {
        self.lock().unwrap_or_else(|p| p.into_inner()).is_none()
    }
}

/// Answers EIO for every request not answered within `--reply-timeout-secs`,
/// on its own thread so a wedged compio thread cannot stop it. FUSE has no
/// timeout: a request nobody answers parks its caller in uninterruptible
/// sleep for good. Every deadline is arrival + the same timeout, so the queue
/// is in deadline order; answered entries leave from the front without
/// waiting for their deadline.
#[derive(Clone)]
pub struct Deadlines {
    inner: Arc<Mutex<VecDeque<(Instant, Arc<dyn Pending>)>>>,
    timeout: Duration,
}

impl Deadlines {
    /// Starts the watchdog thread; it ends when every handle is dropped.
    pub fn start(timeout: Duration) -> Self {
        let d = Self { inner: Arc::new(Mutex::new(VecDeque::new())), timeout };
        let weak = Arc::downgrade(&d.inner);
        std::thread::Builder::new()
            .name("autumn-fuse-deadline".into())
            .spawn(move || Self::watch(weak, timeout))
            .expect("spawn deadline thread");
        d
    }

    fn watch(inner: std::sync::Weak<Mutex<VecDeque<(Instant, Arc<dyn Pending>)>>>, timeout: Duration) {
        // Wakes this often, so answered entries leave the queue and the
        // thread notices its handles are gone.
        let tick = Duration::from_millis(100).min(timeout);
        loop {
            let Some(inner) = inner.upgrade() else { return };
            let now = Instant::now();
            let mut expired = Vec::new();
            let wait = {
                let mut q = inner.lock().unwrap_or_else(|p| p.into_inner());
                while let Some((deadline, p)) = q.front() {
                    if p.answered() {
                        q.pop_front();
                    } else if *deadline <= now {
                        expired.push(q.pop_front().expect("front").1);
                    } else {
                        break;
                    }
                }
                q.front().map(|(d, _)| d.saturating_duration_since(now)).unwrap_or(tick).min(tick)
            };
            // Outside the lock: an answer is a write to /dev/fuse, and the
            // session thread queues every new request under this lock.
            for p in expired {
                p.expire();
            }
            drop(inner);
            std::thread::sleep(wait);
        }
    }

    /// A reply answered by `answer`, or with an error once the timeout passes.
    pub fn reply<T: 'static>(&self, answer: impl FnOnce(Result<T>) + Send + 'static) -> Reply<T> {
        let r = Reply::new(answer);
        let pending: Arc<dyn Pending> = r.slot.clone();
        self.inner.lock().unwrap_or_else(|p| p.into_inner()).push_back((Instant::now() + self.timeout, pending));
        r
    }
}

/// A reply read from a std channel: tests drive the dispatcher with these.
pub fn reply_channel<T: Send + 'static>() -> (Reply<T>, std::sync::mpsc::Receiver<Result<T>>) {
    let (tx, rx) = std::sync::mpsc::channel();
    (Reply::new(move |r| drop(tx.send(r))), rx)
}

/// All filesystem requests dispatched from fuser threads to the compio thread.
pub enum FsRequest {
    // ── Metadata ────────────────────────────────────────────
    Init {
        reply: Reply<()>,
    },
    Destroy,

    Lookup {
        parent: u64,
        name: OsString,
        reply: Reply<(fuser::FileAttr, u64)>,
    },
    Forget {
        ino: u64,
        nlookup: u64,
    },
    GetAttr {
        ino: u64,
        reply: Reply<fuser::FileAttr>,
    },
    SetAttr {
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<fuser::TimeOrNow>,
        mtime: Option<fuser::TimeOrNow>,
        reply: Reply<fuser::FileAttr>,
    },

    // ── Directory operations ────────────────────────────────
    Mkdir {
        parent: u64,
        name: OsString,
        mode: u32,
        /// Who the new inode belongs to: the request's caller.
        by: autumn_fs::meta::Creator,
        reply: Reply<fuser::FileAttr>,
    },
    Rmdir {
        parent: u64,
        name: OsString,
        reply: Reply<()>,
    },
    Readdir {
        ino: u64,
        offset: i64,
        reply: Reply<Vec<ReaddirEntry>>,
    },
    Rename {
        old_parent: u64,
        old_name: OsString,
        new_parent: u64,
        new_name: OsString,
        reply: Reply<()>,
    },

    // ── File operations ─────────────────────────────────────
    Create {
        parent: u64,
        name: OsString,
        mode: u32,
        flags: i32,
        by: autumn_fs::meta::Creator,
        reply: Reply<(fuser::FileAttr, u64)>, // (attr, fh)
    },
    Unlink {
        parent: u64,
        name: OsString,
        reply: Reply<()>,
    },
    Link {
        ino: u64,
        parent: u64,
        name: OsString,
        reply: Reply<fuser::FileAttr>,
    },
    Symlink {
        parent: u64,
        name: OsString,
        target: Vec<u8>,
        by: autumn_fs::meta::Creator,
        reply: Reply<fuser::FileAttr>,
    },
    Readlink {
        ino: u64,
        reply: Reply<Vec<u8>>,
    },
    Open {
        ino: u64,
        flags: i32,
        reply: Reply<(u64, u32)>, // (fh, FOPEN_* flags)
    },
    /// **Async-reply Read** — does NOT use the std::mpsc reply channel.
    /// Instead, the fuser-side `ReplyData` is shipped across the bridge
    /// to the compio thread, which calls `reply.data(...)` directly when
    /// the parallel chunk fetch completes. This unblocks fuser's
    /// single-threaded dispatch loop (see fuser-0.15 `Session::run` doc:
    /// "read-dispatch-loop is non-concurrent"). Without this, every
    /// FUSE read serialized at the kernel-channel layer regardless of
    /// our compio-side concurrency.
    Read {
        ino: u64,
        offset: i64,
        size: u32,
        fuse_reply: fuser::ReplyData,
    },
    Write {
        ino: u64,
        offset: i64,
        data: Vec<u8>,
        reply: Reply<u32>, // bytes written
    },
    Flush {
        ino: u64,
        reply: Reply<()>,
    },
    /// One `flock` of one open file description (`kind: None` = `LOCK_UN`).
    /// `deadline` is set for a blocking request: the shard asks again until
    /// then (`dispatch`), so no kernel thread and no shard waits on it.
    SetLk {
        ino: u64,
        /// The kernel's lock owner: the open file description, which a `dup`
        /// shares and a second `open` does not.
        owner: u64,
        kind: Option<autumn_fs::file_lock::Kind>,
        deadline: Option<Instant>,
        /// The pause before the next ask, doubling up to a ceiling; 0 on a
        /// fresh request.
        wait: Duration,
        reply: Reply<()>,
    },
    /// The partition no longer holds `ino`'s lock lease: ask for it again
    /// (`file_lock::regain`), on the inode's shard like `SetLk`.
    RegainLk {
        ino: u64,
    },
    Release {
        ino: u64,
        /// The fd's open flags, echoed back by the kernel. They name the role
        /// (`O_RDONLY` reader vs writer) whose refcount this close drops —
        /// a file can be open in both roles at once.
        flags: i32,
        flush: bool,
        reply: Reply<()>,
    },
    Fsync {
        ino: u64,
        datasync: bool,
        reply: Reply<()>,
    },
    /// A directory's fsync: its delegated batch written (`local.rs`).
    FsyncDir {
        ino: u64,
        reply: Reply<()>,
    },
    Statfs {
        reply: Reply<StatfsData>,
    },

    // ── Forwarded between shards (`shard.rs`), never sent by `ops.rs` ──
    /// The rest of a LOOKUP whose name another shard resolved to `ino`.
    LookupInode {
        ino: u64,
        reply: Reply<(fuser::FileAttr, u64)>,
    },
    /// An UNLINK sent to the shard owning the inode the name held, with the
    /// entry as read.
    UnlinkOwned {
        parent: u64,
        name: OsString,
        entry: autumn_fs::dir::Entry,
        reply: Reply<()>,
    },
    /// One inode of a mount-wide sweep, sent to the inode's owner so the
    /// sweep's open check and its reclaim run between that inode's requests.
    Sweep {
        ino: u64,
        what: SweepWhat,
    },
    /// A RENAME sent to the shard owning `target`, the inode it replaces.
    RenameOwned {
        target: u64,
        old_parent: u64,
        old_name: OsString,
        new_parent: u64,
        new_name: OsString,
        reply: Reply<()>,
    },
    // ── Directory delegation (`deleg.rs`), on the directory's shard ──
    /// Ask for `dir`'s delegation (`ready`: every shard ran what it had
    /// when `dir` was marked; else it is not asked for, and backs off).
    Delegate {
        dir: u64,
        ready: bool,
    },
    /// Give it back (`recalled`: another client wants it, or it was lost).
    Undelegate {
        dir: u64,
        recalled: bool,
    },
    /// Give it back if unused.
    DelegIdle {
        dir: u64,
    },
    /// Write its pending batch (`local.rs`): in the background, or, with
    /// `wait`, everything before answering what is queued behind it.
    DelegCommit {
        dir: u64,
        wait: bool,
    },
    /// Its batch landed: hand its files over (`local::finish_batch`).
    BatchDone {
        dir: u64,
    },
    /// A file written by a delegated directory's batch handed to the shard
    /// owning it: the kernel's lookups of it, and its state if open here.
    Adopt {
        ino: u64,
        lookups: u64,
        open: Option<Adopted>,
    },
    /// Answered once what was queued before it on its shard has run.
    Barrier {
        reply: Reply<()>,
    },
}

/// What a `FsRequest::Sweep` reclaims.
#[derive(Clone, Copy, Debug)]
pub enum SweepWhat {
    /// An unlinked inode's data (`extent::sweep_unlink_tombstone`).
    UnlinkTombstone,
    /// Data a segmented file no longer names (`segment::sweep_garbage_of`).
    SegmentGarbage,
}

// FsRequest is Send because all its fields are Send
unsafe impl Send for FsRequest {}

/// A single readdir entry. The struct lives in the
/// fuser-free core (`schema::ReaddirEntry`, `kind` = `DT_*` byte);
/// re-exported here so `bridge::ReaddirEntry` callers keep compiling.
pub use autumn_fs::schema::ReaddirEntry;

/// An open file's state for `FsRequest::Adopt`.
pub struct Adopted {
    pub meta: autumn_fs::schema::InodeMeta,
    pub open_count: u32,
    pub extents: Vec<(u64, u32)>,
    pub cached_version: u64,
}

/// Simplified statfs data.
#[derive(Clone, Copy)]
pub struct StatfsData {
    pub blocks: u64,
    pub bfree: u64,
    pub bavail: u64,
    pub files: u64,
    pub ffree: u64,
    pub bsize: u32,
    pub namelen: u32,
}

/// The bridge uses `futures::channel::mpsc` so the compio thread can await
/// incoming requests instead of busy-polling `try_recv`. Senders are on
/// fuser's own OS threads (Send-safe), receiver is driven by the compio
/// event loop.
pub struct FuseBridge {
    pub tx: futures::channel::mpsc::UnboundedSender<FsRequest>,
    pub rx: futures::channel::mpsc::UnboundedReceiver<FsRequest>,
}

impl Default for FuseBridge {
    fn default() -> Self {
        Self::new()
    }
}

impl FuseBridge {
    pub fn new() -> Self {
        let (tx, rx) = futures::channel::mpsc::unbounded();
        Self { tx, rx }
    }
}

/// Send a request and block for its reply. Only INIT, which fuser answers
/// from the callback's return value, uses it.
pub fn call_sync<T>(
    tx: &futures::channel::mpsc::UnboundedSender<FsRequest>,
    req: FsRequest,
    reply_rx: std::sync::mpsc::Receiver<Result<T>>,
) -> Result<T> {
    tx.unbounded_send(req)
        .map_err(|_| anyhow::anyhow!("fs bridge channel closed"))?;
    reply_rx
        .recv_timeout(reply_timeout())
        .map_err(|_| anyhow::anyhow!("fs reply timeout"))?
}

/// Timeout for blocking on reply (prevent deadlock on shutdown;
/// `--reply-timeout-secs`).
pub fn reply_timeout() -> Duration {
    Duration::from_secs(crate::params().reply_timeout_secs.get())
}

#[cfg(test)]
mod reply_tests {
    use super::*;

    fn recorded() -> (Arc<Mutex<Vec<String>>>, impl FnOnce(Result<u32>) + Send + 'static) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let l = log.clone();
        (log, move |r: Result<u32>| l.lock().unwrap().push(match r {
            Ok(v) => format!("ok {v}"),
            Err(e) => format!("err {e}"),
        }))
    }

    #[test]
    fn send_answers_once() {
        let (log, answer) = recorded();
        assert!(Reply::new(answer).send(Ok(7)));
        assert_eq!(*log.lock().unwrap(), ["ok 7"]);
    }

    #[test]
    fn dropping_an_unanswered_reply_answers_an_error_at_once() {
        let (log, answer) = recorded();
        drop(Reply::new(answer));
        assert_eq!(*log.lock().unwrap(), ["err request dropped unanswered"]);
    }

    #[test]
    fn the_deadline_answers_and_a_later_send_does_not() {
        let d = Deadlines::start(Duration::from_millis(50));
        let (log, answer) = recorded();
        let r = d.reply(answer);
        std::thread::sleep(Duration::from_millis(400));
        assert_eq!(*log.lock().unwrap(), ["err fs reply timeout"]);
        assert!(!r.send(Ok(1)), "a send after the deadline answered again");
        assert_eq!(log.lock().unwrap().len(), 1);
    }

    #[test]
    fn an_answered_reply_is_not_answered_by_its_deadline() {
        let d = Deadlines::start(Duration::from_millis(50));
        let (log, answer) = recorded();
        assert!(d.reply(answer).send(Ok(3)));
        std::thread::sleep(Duration::from_millis(400));
        assert_eq!(*log.lock().unwrap(), ["ok 3"]);
        assert!(d.inner.lock().unwrap().is_empty(), "an answered entry stayed queued past its deadline");
    }
}
