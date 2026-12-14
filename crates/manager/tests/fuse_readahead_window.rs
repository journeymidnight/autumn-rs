//! The daemon must be able to say what this mount's readahead window IS, not
//! only what it asked for at mount time: a pod whose template is missing the
//! bdi volume, or one running an older binary, serves every read at the
//! kernel's 128 KiB and says nothing about it after its first request.
//!
//! The window the daemon reports is read back from sysfs each time, so this
//! drives the real binary, changes the bdi attribute BEHIND the daemon, and
//! requires the next report to carry the new number — which the daemon never
//! wrote and cannot have cached.
//!
//! Spawns the real `target/debug/autumn-fuse` (build it first) against an
//! in-process cluster; needs `/dev/fuse`, `fusermount3` and a writable
//! `/sys/devices/virtual/bdi`.

mod support;

use std::time::{Duration, Instant};

use autumn_rpc::client::RpcClient;

use support::*;

fn mounted(dir: &std::path::Path) -> bool {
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
    log: std::path::PathBuf,
}

impl Daemon {
    /// Mount `dir`, with the daemon's log going to `log`.
    fn start(dir: &std::path::Path, log: &std::path::Path, mgr: std::net::SocketAddr) -> Self {
        Self::start_with(dir, log, mgr, &[])
    }

    fn start_with(dir: &std::path::Path, log: &std::path::Path, mgr: std::net::SocketAddr, extra: &[&str]) -> Self {
        let out = std::fs::File::create(log).expect("log file");
        let err = out.try_clone().expect("log file");
        let child = std::process::Command::new(support_binary_path("autumn-fuse"))
            .arg("--mountpoint")
            .arg(dir)
            .arg("--manager")
            .arg(mgr.to_string())
            .args(extra)
            .stdout(out)
            .stderr(err)
            .spawn()
            .expect("spawn autumn-fuse");
        let d = Daemon { child, dir: dir.to_path_buf(), log: log.to_path_buf() };
        let mut d = d;
        let deadline = Instant::now() + Duration::from_secs(90);
        while !mounted(&d.dir) {
            if let Some(status) = d.child.try_wait().expect("try_wait") {
                panic!("autumn-fuse exited before mounting ({status}):\n{}", d.log());
            }
            assert!(Instant::now() < deadline, "autumn-fuse never mounted:\n{}", d.log());
            std::thread::sleep(Duration::from_millis(200));
        }
        d
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// The first log line matching `needle`, waiting up to `secs` for it.
    fn wait_for(&self, needle: &str, secs: u64) -> String {
        let deadline = Instant::now() + Duration::from_secs(secs);
        loop {
            let log = self.log();
            if let Some(line) = log.lines().find(|l| l.contains(needle)) {
                return line.to_string();
            }
            assert!(Instant::now() < deadline, "no {needle:?} within {secs} s:\n{log}");
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    fn unmount(&mut self) {
        let status = std::process::Command::new("fusermount3").arg("-u").arg(&self.dir).status().expect("fusermount3");
        assert!(status.success(), "fusermount3 -u failed: {status}");
        let deadline = Instant::now() + Duration::from_secs(20);
        while self.child.try_wait().expect("try_wait").is_none() {
            assert!(Instant::now() < deadline, "the daemon outlived its unmount");
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _killed = self.child.kill();
            let _reaped = self.child.wait();
        }
        if mounted(&self.dir) {
            let _unmounted = std::process::Command::new("fusermount3").args(["-u", "-z"]).arg(&self.dir).status();
        }
    }
}

/// `field=value` out of a tracing line.
fn field<'a>(line: &'a str, name: &str) -> &'a str {
    let at = line.find(&format!("{name}=")).unwrap_or_else(|| panic!("no {name}= in {line:?}"));
    line[at + name.len() + 1..].split_whitespace().next().expect("a value")
}

#[test]
fn the_window_a_mount_reports_is_the_one_the_kernel_has() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.unwrap();
        register_two_nodes(&mgr, n1_addr, n2_addr, 125).await;
        let (log, row, meta) = create_three_streams(&mgr).await;
        upsert_partition(&mgr, 12501, log, row, meta, b"", b"\xff\xff\xff\xff").await;
        let ps_addr = pick_addr();
        start_partition_server(125, mgr_addr, ps_addr);
        compio::time::sleep(Duration::from_millis(1500)).await;
        create_namespaces(mgr_addr, &["fs"]).await;
        let _ = RpcClient::connect(ps_addr).await.unwrap();
    });

    let mount_dir = tempfile::tempdir().expect("mountpoint");
    // Beside the mountpoint, not under it, and in a directory of its own so the
    // logs go away with the test.
    let logs = tempfile::tempdir().expect("logs");
    let bytes: Vec<u8> = (0..16 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();

    // One mount to write the file. Its pages stay in this mount's page cache,
    // so the reader below gets a mount of its own: a fresh mount has an empty
    // cache, and only reads that reach the daemon move the prefetch counters.
    {
        let log = logs.path().join("write.log");
        let mut writer = Daemon::start(mount_dir.path(), &log, mgr_addr);
        std::fs::write(mount_dir.path().join("weights"), &bytes).expect("write the file");
        writer.unmount();
    }

    let log = logs.path().join("read.log");
    let mut reader = Daemon::start(mount_dir.path(), &log, mgr_addr);
    // The daemon writes the window on its first request after INIT.
    assert_eq!(std::fs::read_dir(mount_dir.path()).expect("readdir").count(), 1);
    let set = reader.wait_for("readahead: kernel window set for this mount", 20);
    let bdi = field(&set, "path");
    assert_eq!(field(&set, "effective_kb"), "2048", "the daemon's own write did not take: {set}");

    // Somebody else moves the window — a node-side DaemonSet, an operator, or
    // a kernel that did not keep what was asked for. 1024 is a value the daemon
    // never writes, so a report carrying it can only have been read just now.
    std::fs::write(bdi, "1024\n").unwrap_or_else(|e| panic!("this test needs a writable {bdi}: {e}"));

    let read = std::fs::read(mount_dir.path().join("weights")).expect("read the file");
    assert_eq!(read, bytes, "the bytes came back changed");

    // The counters line is the one an operator already greps; it carries the
    // window because these counters are mostly a function of it.
    let line = reader.wait_for("daemon readahead hits=", 40);
    assert_eq!(field(&line, "window_kb"), "1024", "the reported window is not the kernel's: {line}");

    // Not the Drop: that one SIGKILLs, and a daemon killed while a notify waits
    // on a readahead page leaves a zombie (crates/fuse/CLAUDE.md).
    reader.unmount();

    // `--readahead-kb 0` leaves the window to the kernel and the operator (whose
    // way out, on a read-only /sys, is a node-side DaemonSet — ops.md). The
    // daemon then writes nothing and warns about nothing, and still has to be
    // able to report what the window IS: the kernel's own 128 KiB, which is the
    // number this whole requirement is about being able to see.
    let log = logs.path().join("off.log");
    let mut off = Daemon::start_with(mount_dir.path(), &log, mgr_addr, &["--readahead-kb", "0"]);
    assert_eq!(std::fs::read_dir(mount_dir.path()).expect("readdir").count(), 1);
    assert_eq!(std::fs::read(mount_dir.path().join("weights")).expect("read"), bytes);
    let line = off.wait_for("daemon readahead hits=", 40);
    assert_eq!(
        field(&line, "window_kb"),
        "128",
        "a mount that sets no window cannot say what it has (or this kernel's default is not 128 KiB): {line}"
    );
    // And the periodic report says the same, which is the line a fleet check
    // greps: it is printed whatever the daemon knows about its bdi.
    let report = off.wait_for("readahead: kernel window for this mount", 40);
    assert_eq!(field(&report, "effective_kb"), "128", "the periodic report disagrees: {report}");
    assert_eq!(field(&report, "requested_kb"), "0");
    assert!(
        !off.log().contains("readahead: kernel window set"),
        "--readahead-kb 0 wrote the window anyway:\n{}",
        off.log()
    );
    off.unmount();
}
