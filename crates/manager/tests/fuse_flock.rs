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

/// Read-only: a write open from a second mount is refused by the writer
/// lease long before any lock call (EBUSY), so a lock file is opened the
/// only way two mounts can hold it at once.
fn open(path: &Path) -> std::fs::File {
    std::fs::OpenOptions::new().read(true).open(path).expect("open")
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
