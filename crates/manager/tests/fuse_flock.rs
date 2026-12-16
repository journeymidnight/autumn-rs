//! Whole-file `flock` across TWO mounts of one tree — the lock a kernel JIT
//! cache takes (`torch` inductor, `filelock`, `huggingface_hub`: all
//! `LOCK_EX | LOCK_NB` on a whole file, polled client-side).
//!
//! The kernel arbitrates `flock` inside one mount on its own; across mounts
//! only the daemon can, and only if the mount asked for `FUSE_FLOCK_LOCKS`.
//! Without it both ranks "take" the same lock and compile the same kernel.
//!
//! Spawns two real `target/debug/autumn-fuse` daemons against one in-process
//! cluster; needs `/dev/fuse` and `fusermount3`.

mod support;

use std::os::fd::AsRawFd;
use std::path::Path;
use std::time::{Duration, Instant};

use autumn_rpc::client::RpcClient;

use support::*;

fn mounted(dir: &Path) -> bool {
    std::fs::read_to_string("/proc/mounts")
        .expect("/proc/mounts")
        .lines()
        .any(|l| l.split_whitespace().nth(1) == Some(dir.to_str().unwrap()))
}

/// Kills the daemon and unmounts on every exit path, so a failed assertion
/// leaves neither a process nor a mount behind.
struct Daemon {
    child: std::process::Child,
    dir: std::path::PathBuf,
    _mount: tempfile::TempDir,
    log: std::path::PathBuf,
    /// The log's directory, owned so it goes with the daemon: a mountpoint
    /// cannot hold the log, and /tmp should not keep it after the test. Every
    /// failure that has only the log to go on reads it before dropping this.
    _log_dir: tempfile::TempDir,
}

impl Daemon {
    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// SIGKILL without unmounting: the mount stays, every request on it
    /// answers ENOTCONN. This is the "the node running rank A died" case.
    fn kill(&mut self) {
        let _killed = self.child.kill();
        let _reaped = self.child.wait();
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if mounted(&self.dir) {
            let _unmounted =
                std::process::Command::new("fusermount3").args(["-u", "-z"]).arg(&self.dir).status();
        }
        if self.child.try_wait().ok().flatten().is_none() {
            let _killed = self.child.kill();
            let _reaped = self.child.wait();
        }
    }
}

/// One cluster: manager + 2 extent nodes + a partition server, `fs` namespace.
fn boot_cluster() -> (std::net::SocketAddr, (tempfile::TempDir, tempfile::TempDir)) {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let dirs = (tempfile::tempdir().expect("n1"), tempfile::tempdir().expect("n2"));
    let (n1, n2) = (pick_addr(), pick_addr());
    start_extent_node(n1, dirs.0.path().to_path_buf(), 1);
    start_extent_node(n2, dirs.1.path().to_path_buf(), 2);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.unwrap();
        register_two_nodes(&mgr, n1, n2, 267).await;
        let (log, row, meta) = create_three_streams(&mgr).await;
        upsert_partition(&mgr, 26701, log, row, meta, b"", b"\xff\xff\xff\xff").await;
        start_partition_server(267, mgr_addr, pick_addr());
        compio::time::sleep(Duration::from_millis(1500)).await;
        create_namespaces(mgr_addr, &["fs"]).await;
    });
    (mgr_addr, dirs)
}

/// One more mount of that cluster's tree.
fn mount(mgr_addr: std::net::SocketAddr) -> Daemon {
    let mount_dir = tempfile::tempdir().expect("mountpoint");
    let log_dir = tempfile::tempdir().expect("log dir");
    let log_path = log_dir.path().join("fuse.log");
    let log = std::fs::File::create(&log_path).expect("log file");
    let log_err = log.try_clone().expect("log file");
    let child = std::process::Command::new(support_binary_path("autumn-fuse"))
        .arg("--mountpoint")
        .arg(mount_dir.path())
        .arg("--manager")
        .arg(mgr_addr.to_string())
        .stdout(log)
        .stderr(log_err)
        .spawn()
        .expect("spawn autumn-fuse");
    let mut daemon = Daemon {
        child,
        dir: mount_dir.path().to_path_buf(),
        _mount: mount_dir,
        log: log_path,
        _log_dir: log_dir,
    };
    let deadline = Instant::now() + Duration::from_secs(90);
    while !mounted(&daemon.dir) {
        if let Some(status) = daemon.child.try_wait().expect("try_wait") {
            panic!("autumn-fuse exited before mounting ({status}):\n{}", daemon.log());
        }
        assert!(Instant::now() < deadline, "autumn-fuse never mounted:\n{}", daemon.log());
        std::thread::sleep(Duration::from_millis(200));
    }
    daemon
}

fn flock(f: &std::fs::File, op: i32) -> std::io::Result<()> {
    // SAFETY: a plain syscall on a fd this process owns.
    if unsafe { libc::flock(f.as_raw_fd(), op) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

/// Read-only, which every mount may do at once. `filelock_open` is the shape
/// the JIT libraries actually use.
fn open(path: &Path) -> std::fs::File {
    std::fs::OpenOptions::new().read(true).open(path).expect("open")
}

/// `filelock`'s own open flags (`filelock/_unix.py`): `O_RDWR | O_TRUNC |
/// O_NOFOLLOW | O_CREAT`. Its open catches only `FileNotFoundError` and
/// `PermissionError`, so any other errno is a fatal `OSError` and the lock is
/// never even attempted.
///
/// NOT the whole protocol, and the rest is why these tests use raw `flock`:
/// stock 3.24.3 (installed here, hash-checked against its own wheel) carries
/// two FUSE-aware guards of its own — ENOENT at the open is taken as transient
/// contention rather than raised, and after a SUCCESSFUL `flock` it re-checks
/// `os.fstat(fd).st_nlink == 0` and throws the fd away. So a library this new
/// defends itself against the window below; a caller that takes `flock` itself
/// (and an older `filelock`) does not, which is what is being tested.
fn filelock_open(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
}

/// Creates the lock file and closes it, so neither mount holds a write
/// lease on it.
fn make(path: &Path) {
    std::fs::File::create(path).expect("create");
}

#[test]
fn an_exclusive_flock_is_seen_from_the_other_mount() {
    let (mgr, _dirs) = boot_cluster();
    let a = mount(mgr);
    let b = mount(mgr);

    let name = "kernel.lock";
    make(&a.dir.join(name));
    let fa = open(&a.dir.join(name));
    flock(&fa, libc::LOCK_EX | libc::LOCK_NB).expect("A takes the lock");

    // B's first lookup of the name happens only now, so no negative entry
    // of its own is in the way.
    let fb = open(&b.dir.join(name));
    let err = flock(&fb, libc::LOCK_EX | libc::LOCK_NB)
        .expect_err("B took a lock A holds exclusively");
    assert_eq!(err.raw_os_error(), Some(libc::EWOULDBLOCK), "B: {err}");
    // A shared lock is refused by the same holder.
    let err = flock(&fb, libc::LOCK_SH | libc::LOCK_NB).expect_err("B shared-locked under A's LOCK_EX");
    assert_eq!(err.raw_os_error(), Some(libc::EWOULDBLOCK), "B shared: {err}");

    // A's own second ask is a mode change, not a conflict with itself.
    flock(&fa, libc::LOCK_SH | libc::LOCK_NB).expect("A downgrades its own lock");
    // Now B may share it.
    flock(&fb, libc::LOCK_SH | libc::LOCK_NB).expect("B shares A's shared lock");
    // But not take it exclusively.
    let err = flock(&fb, libc::LOCK_EX | libc::LOCK_NB).expect_err("B upgraded under A's LOCK_SH");
    assert_eq!(err.raw_os_error(), Some(libc::EWOULDBLOCK), "B upgrade: {err}");

    flock(&fb, libc::LOCK_UN).expect("B unlocks");

    // A SECOND fd on A's own mount is another lock owner, and the kernel no
    // longer judges them: the mount does. (Its own first fd converts.)
    let fa2 = open(&a.dir.join(name));
    flock(&fa, libc::LOCK_EX | libc::LOCK_NB).expect("A upgrades its own lock");
    let err = flock(&fa2, libc::LOCK_EX | libc::LOCK_NB)
        .expect_err("a second fd on the same mount took a lock the first holds");
    assert_eq!(err.raw_os_error(), Some(libc::EWOULDBLOCK), "same mount: {err}");
    drop(fa2);
    flock(&fa, libc::LOCK_SH | libc::LOCK_NB).expect("A back to shared");
    flock(&fb, libc::LOCK_SH | libc::LOCK_NB).expect("B shares it again");
    flock(&fb, libc::LOCK_UN).expect("B unlocks again");

    flock(&fa, libc::LOCK_UN).expect("A unlocks");
    // With nobody holding it, either mount may take it exclusively.
    flock(&fb, libc::LOCK_EX | libc::LOCK_NB).expect("B takes the released lock");
    let err = flock(&fa, libc::LOCK_EX | libc::LOCK_NB).expect_err("A took B's lock");
    assert_eq!(err.raw_os_error(), Some(libc::EWOULDBLOCK), "A: {err}");

    // Closing the fd gives the lock back: for `flock` the kernel sends no
    // unlock of its own, only RELEASE, and that arrives after close returns.
    drop(fb);
    let deadline = Instant::now() + Duration::from_secs(10);
    while flock(&fa, libc::LOCK_EX | libc::LOCK_NB).is_err() {
        assert!(Instant::now() < deadline, "closing B's fd did not give its lock back");
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn a_blocking_flock_returns_when_the_other_mount_releases() {
    let (mgr, _dirs) = boot_cluster();
    let a = mount(mgr);
    let b = mount(mgr);

    let name = "kernel.lock";
    make(&a.dir.join(name));
    let fa = open(&a.dir.join(name));
    flock(&fa, libc::LOCK_EX | libc::LOCK_NB).expect("A takes the lock");

    let path_b = b.dir.join(name);
    let waiter = std::thread::spawn(move || {
        let fb = open(&path_b);
        let at = Instant::now();
        flock(&fb, libc::LOCK_EX).expect("B's blocking acquire");
        (at.elapsed(), fb)
    });

    // It is parked, not spinning through: give it long enough that a daemon
    // answering EWOULDBLOCK (or anything else) would already have come back.
    std::thread::sleep(Duration::from_secs(2));
    assert!(!waiter.is_finished(), "B's blocking flock returned while A held the lock");

    flock(&fa, libc::LOCK_UN).expect("A unlocks");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !waiter.is_finished() {
        assert!(Instant::now() < deadline, "B never acquired after A released");
        std::thread::sleep(Duration::from_millis(100));
    }
    let (waited, _fb) = waiter.join().expect("waiter");
    assert!(waited >= Duration::from_secs(2), "B acquired before A released: {waited:?}");
}

#[test]
fn a_killed_mount_s_lock_is_released_by_its_lease() {
    let (mgr, _dirs) = boot_cluster();
    let mut a = mount(mgr);
    let b = mount(mgr);

    let name = "kernel.lock";
    make(&a.dir.join(name));
    let fa = open(&a.dir.join(name));
    flock(&fa, libc::LOCK_EX | libc::LOCK_NB).expect("A takes the lock");
    let fb = open(&b.dir.join(name));
    assert!(flock(&fb, libc::LOCK_EX | libc::LOCK_NB).is_err(), "B took A's lock");

    // The node holding the lock dies: no release, no unmount, no heartbeat.
    a.kill();
    std::mem::forget(fa);

    // The lease's TTL (30 s) plus the expiry scan is the deadline.
    let at = Instant::now();
    let deadline = at + Duration::from_secs(60);
    loop {
        match flock(&fb, libc::LOCK_EX | libc::LOCK_NB) {
            Ok(()) => break,
            Err(e) => {
                assert_eq!(e.raw_os_error(), Some(libc::EWOULDBLOCK), "B: {e}");
                assert!(Instant::now() < deadline, "B never acquired a dead mount's lock");
                std::thread::sleep(Duration::from_millis(500));
            }
        }
    }
    println!("B acquired the dead mount's lock after {:?}", at.elapsed());
}

#[test]
fn a_lock_is_not_the_write_fence() {
    let (mgr, _dirs) = boot_cluster();
    let a = mount(mgr);
    let b = mount(mgr);

    let name = "weights.bin";
    // A holds the file open for writing: its inode WRITE lease (the fence
    // every write carries) is a different name from the lock's.
    let mut wa = std::fs::File::create(a.dir.join(name)).expect("create on A");
    {
        use std::io::Write;
        wa.write_all(b"x").expect("write on A");
        wa.flush().expect("flush on A");
    }

    let fb = open(&b.dir.join(name));
    flock(&fb, libc::LOCK_EX | libc::LOCK_NB).expect("B locks a file A has open for writing");
    // And A's writes go on: a lock fences nobody, it is advisory.
    {
        use std::io::Write;
        wa.write_all(b"y").expect("A writes under B's lock");
        wa.flush().expect("A flushes under B's lock");
    }
    flock(&fb, libc::LOCK_UN).expect("B unlocks");
}

/// A blocking lock nobody releases is given up on, with an errno the caller
/// can read. MEASURED, and the measurement is why it is not `EINTR`: the
/// kernel turns a `setlk` reply of `EINTR` into `ERESTARTSYS` ("locking is
/// restartable"), which with no signal pending leaks to userspace as errno
/// 512. The deadline itself has to exist: a killed waiter is parked in an
/// uninterruptible wait for this reply (`FUSE_INTERRUPT` never reaches the
/// daemon), so without it a `kill` leaves the process in D state for good.
#[test]
fn a_blocking_flock_nobody_releases_gives_up_with_eagain() {
    let (mgr, _dirs) = boot_cluster();
    let a = mount(mgr);
    let b = mount(mgr);

    let name = "kernel.lock";
    make(&a.dir.join(name));
    let fa = open(&a.dir.join(name));
    flock(&fa, libc::LOCK_EX | libc::LOCK_NB).expect("A takes the lock");

    let path_b = b.dir.join(name);
    let waiter = std::thread::spawn(move || {
        let fb = open(&path_b);
        let at = Instant::now();
        let err = flock(&fb, libc::LOCK_EX).expect_err("B took a lock A holds");
        (at.elapsed(), err)
    });
    // The daemon's deadline is --reply-timeout-secs (30 s).
    let deadline = Instant::now() + Duration::from_secs(60);
    while !waiter.is_finished() {
        assert!(Instant::now() < deadline, "B's blocking flock never gave up");
        std::thread::sleep(Duration::from_millis(200));
    }
    let (waited, err) = waiter.join().expect("waiter");
    assert_eq!(err.raw_os_error(), Some(libc::EWOULDBLOCK), "B after {waited:?}: {err}");
    assert!(waited >= Duration::from_secs(25), "B gave up early: {waited:?}");
}

/// The driving workload, end to end: `filelock`'s exact protocol on two
/// mounts. Cross-mount `flock` alone did not make it work — the writer-lease
/// fence refused the second mount's `O_RDWR` open with EBUSY before `flock`
/// was ever sent, and `filelock` catches only FileNotFound and Permission
/// there, so the second rank's compile died with a fatal OSError. The write
/// lease now waits for the first byte, which a lock file never has.
#[test]
fn the_filelock_protocol_works_across_mounts() {
    let (mgr, _dirs) = boot_cluster();
    let a = mount(mgr);
    let b = mount(mgr);

    let name = "kernel.lock";
    let fa = filelock_open(&a.dir.join(name)).expect("A opens the lock file");
    flock(&fa, libc::LOCK_EX | libc::LOCK_NB).expect("A takes the lock");

    // THE REGRESSION POINT: this open is what used to be EBUSY.
    let fb = filelock_open(&b.dir.join(name)).expect("B opens the lock file A holds");
    let err = flock(&fb, libc::LOCK_EX | libc::LOCK_NB).expect_err("B took A's lock");
    assert_eq!(err.raw_os_error(), Some(libc::EWOULDBLOCK), "B: {err}");

    // `_release()`: unlink, unlock, close — in that order.
    std::fs::remove_file(a.dir.join(name)).expect("A unlinks its lock file");
    flock(&fa, libc::LOCK_UN).expect("A unlocks");
    drop(fa);

    // And the next rank gets it.
    let fb2 = filelock_open(&b.dir.join(name)).expect("B reopens");
    flock(&fb2, libc::LOCK_EX | libc::LOCK_NB).expect("B takes the freed lock");
    flock(&fb2, libc::LOCK_UN).expect("B unlocks");
}

/// What the deferred lease does NOT give away: two mounts still never write
/// one file at once. The refusal moves from `open` to the first byte, and the
/// bytes the other mount wrote while this one held a read lease are read again
/// under the write lease — otherwise this write would publish a size from
/// before them and cut them off.
#[test]
fn a_deferred_write_lease_is_refused_at_the_first_byte_and_loses_nothing() {
    use std::io::{Seek, Write};

    let (mgr, _dirs) = boot_cluster();
    let a = mount(mgr);
    let b = mount(mgr);

    let name = "weights.bin";
    let mut wa = std::fs::File::create(a.dir.join(name)).expect("create on A");
    wa.write_all(&[b'a'; 100]).expect("A writes 100");

    // B opens for writing while A holds the writer slot: served, under a read
    // lease, with nothing of A's 100 bytes published yet (A's daemon buffers
    // them until its close), so B's cached size is 0.
    let mut wb = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(b.dir.join(name))
        .expect("B opens for writing a file A is writing");

    // The first byte is where B is refused.
    let err = wb.write_all(&[b'b'; 10]).expect_err("B wrote a file A holds the writer slot on");
    assert_eq!(err.raw_os_error(), Some(libc::EBUSY), "B: {err}");

    // A finishes: 200 bytes, published by its close.
    wa.write_all(&[b'a'; 100]).expect("A writes 100 more");
    drop(wa);

    // Now B's write takes the slot — and must land on top of A's 200 bytes,
    // not on the empty file B had cached. Retried, because `close(2)` does
    // not wait for the FUSE RELEASE that hands the slot back; every client
    // that polls for a lock retries anyway.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        wb.rewind().expect("B seeks to 0");
        match wb.write_all(&[b'b'; 10]) {
            Ok(()) => break,
            Err(e) if e.raw_os_error() == Some(libc::EBUSY) => {
                assert!(Instant::now() < deadline, "A's release never freed the writer slot");
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => panic!("B writes once the slot is free: {e}"),
        }
    }
    wb.flush().expect("B flushes");
    drop(wb);

    let len = std::fs::metadata(b.dir.join(name)).expect("stat on B").len();
    assert_eq!(len, 200, "B's write published a size from before A's bytes");
    let got = std::fs::read(a.dir.join(name)).expect("read on A");
    assert_eq!(got.len(), 200, "A reads a different length than B");
    assert_eq!(&got[..10], &[b'b'; 10], "B's bytes are not there");
    assert_eq!(&got[10..], &[b'a'; 190], "A's bytes past B's write are gone");
}

/// A size change is a write too, so a mount that deferred its write lease is
/// refused there as well. 50, not 0: `truncate_held` returns early when the
/// size does not change, and that early return is exactly what keeps
/// `open(O_RDWR|O_TRUNC)` of a zero-length lock file from needing a lease.
/// Its own file and its own fd, because a failed write stashes an error the
/// kernel reports at the next `ftruncate` whatever the daemon answers.
#[test]
fn a_deferred_truncate_is_refused_too() {
    use std::io::Write;

    let (mgr, _dirs) = boot_cluster();
    let a = mount(mgr);
    let b = mount(mgr);

    let name = "trunc.bin";
    let mut wa = std::fs::File::create(a.dir.join(name)).expect("create on A");
    wa.write_all(&[b'a'; 200]).expect("A writes 200");
    wa.flush().expect("A flushes");

    let wb = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(b.dir.join(name))
        .expect("B opens for writing a file A is writing");
    let err = wb.set_len(50).expect_err("B truncated a file A holds the writer slot on");
    assert_eq!(err.raw_os_error(), Some(libc::EBUSY), "B truncate: {err}\n{}", b.log());
}

/// The handoff `filelock` actually makes, and the one the protocol test above
/// does NOT reach: a rank that fails to take the lock **closes its fd**
/// (`_unix.py` closes on the `OSError` before sleeping), so between polls this
/// mount holds no lease and no open file — only its kernel's cached dentry for
/// the name. When the holder then releases (unlink, unlock, close), this
/// mount's next `open(O_CREAT)` arrives on an ino that is gone.
///
/// Nothing can invalidate that dentry from the other side: an ordinary
/// directory carries no lease here and this mount dropped the file's own, so
/// the deletion is unobservable to it. Answered ENOENT, the kernel believed it
/// about a name it had resolved itself and kept the dentry for the rest of
/// `--attr-ttl-secs`: measured 31.02 s to acquire with 561 ENOENT on the lock
/// file, on EVERY contended handoff (and inductor takes ~13 of them per
/// compile). ESTALE makes the kernel revalidate instead, and the same probe
/// then acquires in 2.82 s with no ENOENT at all.
///
/// The protocol test keeps its fd open across the unlink, which pins the lease
/// slot and with it the cached inode, so its reopen never reads the store.
#[test]
fn a_lock_file_the_other_mount_deleted_is_created_again_at_once() {
    use std::os::unix::fs::MetadataExt;

    let (mgr, _dirs) = boot_cluster();
    let a = mount(mgr);
    let b = mount(mgr);

    let name = "kernel.lock";
    let fa = filelock_open(&a.dir.join(name)).expect("A opens the lock file");
    flock(&fa, libc::LOCK_EX | libc::LOCK_NB).expect("A takes the lock");

    // B polls once, is refused, and closes — as `filelock` does. Its kernel
    // keeps the name cached, pointing at this ino.
    let fb = filelock_open(&b.dir.join(name)).expect("B opens the lock file A holds");
    let err = flock(&fb, libc::LOCK_EX | libc::LOCK_NB).expect_err("B took A's lock");
    assert_eq!(err.raw_os_error(), Some(libc::EWOULDBLOCK), "B: {err}");
    let stale_ino = std::fs::metadata(b.dir.join(name)).expect("B stats the lock file").ino();
    drop(fb);

    // A releases: unlink, unlock, close.
    std::fs::remove_file(a.dir.join(name)).expect("A unlinks its lock file");
    flock(&fa, libc::LOCK_UN).expect("A unlocks");
    drop(fa);

    // No wait for A's RELEASE. `close(2)` does not wait for it either, so this
    // open can arrive while the inode is still alive in `unlinked_open` — and
    // the answer is the same ESTALE for both states, one from the record being
    // gone (`stale_handle`) and one from its last name being gone
    // (`nameless_inode`). Until the second of those existed, waiting here could
    // not even be done by polling: an open that was answered Ok took a lease,
    // and the reclaim needs EXCLUSIVE, so polling kept the inode alive
    // (measured: 20 s of it). A refused open returns before the acquire.

    // THE REGRESSION POINT. ENOENT from this open is the bug: `filelock` reads
    // it as "not my turn yet" and sleeps — which is where the 31 s went.
    let fb2 = filelock_open(&b.dir.join(name)).unwrap_or_else(|e| {
        panic!(
            "B could not create the lock file A deleted ({e}); its kernel entry still names the \
             inode and nothing can tell it otherwise\n{}",
            b.log()
        )
    });
    flock(&fb2, libc::LOCK_EX | libc::LOCK_NB).expect("B takes the freed lock");

    // And it is a NEW file, so the kernel really did look the name up again
    // rather than answer from the entry it held.
    let fresh_ino = std::fs::metadata(b.dir.join(name)).expect("B stats its own lock file").ino();
    assert_ne!(
        fresh_ino, stale_ino,
        "B's open landed on the inode A deleted, so the fix is gone\n{}",
        a.log()
    );

    flock(&fb2, libc::LOCK_UN).expect("B unlocks");
}

/// The half the ESTALE answer for a GONE inode cannot reach: between the last
/// unlink and its holder's close the inode is ALIVE on purpose, so an Open
/// through another mount's cached entry SUCCEEDED on a file no name leads to,
/// and the lock it took excluded nobody — the next caller found the name
/// absent, created a file of its own and locked that. Reproduced
/// deterministically before `dispatch::nameless_inode`, no sleep in it: `ino 2
/// (mount B, no name left) and ino 18 (mount A, named kernel.lock) are both
/// held LOCK_EX at the same time`. That Open is now refused ESTALE, so both
/// callers end up on ONE inode and one of them waits.
#[test]
fn a_nameless_inode_is_not_lockable_through_another_mount_s_cached_entry() {
    use std::os::unix::fs::MetadataExt;

    let (mgr, _dirs) = boot_cluster();
    let a = mount(mgr);
    let b = mount(mgr);

    let name = "kernel.lock";
    let fa = filelock_open(&a.dir.join(name)).expect("A opens the lock file");
    flock(&fa, libc::LOCK_EX | libc::LOCK_NB).expect("A takes the lock");

    // B polls once, is refused, and closes — as `filelock` does. Its kernel
    // keeps the name cached, pointing at this ino.
    let fb = filelock_open(&b.dir.join(name)).expect("B opens the lock file A holds");
    let err = flock(&fb, libc::LOCK_EX | libc::LOCK_NB).expect_err("B took A's lock");
    assert_eq!(err.raw_os_error(), Some(libc::EWOULDBLOCK), "B: {err}");
    let nameless_ino = std::fs::metadata(b.dir.join(name)).expect("B stats the lock file").ino();
    drop(fb);

    // A unlinks and unlocks but KEEPS ITS FD, so the window stays open for as
    // long as this test needs and nothing here races a RELEASE. In the field it
    // is one RELEASE long — and used to outlive even that, because a mount that
    // got inside held a lease the reclaim could not take.
    std::fs::remove_file(a.dir.join(name)).expect("A unlinks its lock file");
    flock(&fa, libc::LOCK_UN).expect("A unlocks");

    // B's open goes through its own cached entry. Refused ESTALE, the kernel
    // looks the name up for real, finds nothing, and creates a file.
    let fb2 = filelock_open(&b.dir.join(name)).unwrap_or_else(|e| {
        panic!("B could not take the lock after A released it ({e})\n{}", b.log())
    });
    flock(&fb2, libc::LOCK_EX | libc::LOCK_NB).expect("B takes the lock");
    let fresh_ino = std::fs::metadata(b.dir.join(name)).expect("B stats it").ino();
    assert_ne!(
        fresh_ino, nameless_ino,
        "B locked the inode A unlinked: a file with no name, which excludes nobody\n{}",
        b.log()
    );

    // The third party, on the mount whose own unlink made its entry negative:
    // it resolves the name for real, so it must land on B's file and WAIT.
    let fc = filelock_open(&a.dir.join(name)).expect("C opens the lock file");
    assert_eq!(
        std::fs::metadata(a.dir.join(name)).expect("C stats it").ino(),
        fresh_ino,
        "C sees a different file than B under one name\n{}",
        a.log()
    );
    let err = flock(&fc, libc::LOCK_EX | libc::LOCK_NB).expect_err("C took the lock B holds");
    assert_eq!(err.raw_os_error(), Some(libc::EWOULDBLOCK), "C: {err}");

    drop(fa);
    flock(&fb2, libc::LOCK_UN).expect("B unlocks");
}

/// The carve-out in `dispatch::nameless_inode`: a mount holding an fd on the
/// file it unlinked can still reopen it. That open names the INODE, not a
/// directory entry (`/proc/self/fd/N`), so refusing it would break a POSIX
/// shape that has nothing to do with a stale entry — and nothing else could
/// tell the two apart, a FUSE Open carrying no name either way.
#[test]
fn a_holder_still_reopens_the_file_it_unlinked_itself() {
    use std::io::{Read, Write};
    use std::os::unix::fs::MetadataExt;

    let (mgr, _dirs) = boot_cluster();
    let a = mount(mgr);

    let name = "scratch.bin";
    let mut fa = std::fs::File::create(a.dir.join(name)).expect("create");
    fa.write_all(b"kept").expect("write");
    fa.flush().expect("flush");
    let ino = std::fs::metadata(a.dir.join(name)).expect("stat").ino();

    // Unlinked with the fd open: no name leads to it any more.
    std::fs::remove_file(a.dir.join(name)).expect("unlink");
    assert!(std::fs::metadata(a.dir.join(name)).is_err(), "the name outlived its unlink");

    // The holder's own reopen, by the only path left to it.
    let by_fd = format!("/proc/self/fd/{}", fa.as_raw_fd());
    let mut again = std::fs::File::open(&by_fd)
        .unwrap_or_else(|e| panic!("the holder could not reopen its own unlinked file ({e})\n{}", a.log()));
    let mut got = String::new();
    again.read_to_string(&mut got).expect("read back");
    assert_eq!(got, "kept", "reopened the wrong inode");
    assert_eq!(std::fs::metadata(&by_fd).expect("stat by fd").ino(), ino, "a different inode");
}
