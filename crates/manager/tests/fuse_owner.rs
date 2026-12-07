//! Who owns what a user creates on a mount. The daemon runs as root; a file,
//! directory or link made by another user must be that user's (with
//! `default_permissions` the kernel checks access against the stored owner),
//! and a directory with the set-group-ID bit hands its group down as on
//! Linux. Other users reach a mount only with `--allow-other`. Spawns the real `target/debug/autumn-fuse` (build it first) against
//! an in-process cluster; needs root, `/dev/fuse`, `fusermount3` and `setpriv`.

mod support;

use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;
use std::time::{Duration, Instant};

use autumn_rpc::client::RpcClient;

use support::*;

const NOBODY: u32 = 65534;

fn mounted(dir: &Path) -> bool {
    std::fs::read_to_string("/proc/mounts")
        .expect("/proc/mounts")
        .lines()
        .any(|l| l.split_whitespace().nth(1) == Some(dir.to_str().unwrap()))
}

/// Kills the daemon and unmounts on every exit path.
struct Daemon {
    child: std::process::Child,
    dir: std::path::PathBuf,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if mounted(&self.dir) {
            let _unmounted = std::process::Command::new("fusermount3").args(["-u", "-z"]).arg(&self.dir).status();
        }
        if self.child.try_wait().ok().flatten().is_none() {
            let _killed = self.child.kill();
            let _reaped = self.child.wait();
        }
    }
}

fn mount_fs() -> (Daemon, tempfile::TempDir, (tempfile::TempDir, tempfile::TempDir)) {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let dirs = (tempfile::tempdir().expect("n1"), tempfile::tempdir().expect("n2"));
    let (n1, n2) = (pick_addr(), pick_addr());
    start_extent_node(n1, dirs.0.path().to_path_buf(), 1);
    start_extent_node(n2, dirs.1.path().to_path_buf(), 2);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.unwrap();
        register_two_nodes(&mgr, n1, n2, 266).await;
        let (log, row, meta) = create_three_streams(&mgr).await;
        upsert_partition(&mgr, 26601, log, row, meta, b"", b"\xff\xff\xff\xff").await;
        start_partition_server(266, mgr_addr, pick_addr());
        compio::time::sleep(Duration::from_millis(1500)).await;
        create_namespaces(mgr_addr, &["fs"]).await;
    });

    let mount_dir = tempfile::tempdir().expect("mountpoint");
    let log = std::fs::File::create(mount_dir.path().with_extension("fuse.log")).expect("log file");
    let log_err = log.try_clone().expect("log file");
    let child = std::process::Command::new(support_binary_path("autumn-fuse"))
        .arg("--mountpoint")
        .arg(mount_dir.path())
        .arg("--manager")
        .arg(mgr_addr.to_string())
        .arg("--allow-other")
        .stdout(log)
        .stderr(log_err)
        .spawn()
        .expect("spawn autumn-fuse");
    let mut daemon = Daemon { child, dir: mount_dir.path().to_path_buf() };
    let deadline = Instant::now() + Duration::from_secs(90);
    while !mounted(&daemon.dir) {
        if let Some(status) = daemon.child.try_wait().expect("try_wait") {
            panic!("autumn-fuse exited before mounting: {status}");
        }
        assert!(Instant::now() < deadline, "autumn-fuse never mounted");
        std::thread::sleep(Duration::from_millis(200));
    }
    (daemon, mount_dir, dirs)
}

/// `script` under `sh` as nobody:nogroup with no supplementary groups.
fn as_nobody(script: &str) {
    let out = std::process::Command::new("setpriv")
        .args(["--reuid=65534", "--regid=65534", "--clear-groups", "--", "sh", "-ec", script])
        .output()
        .expect("setpriv");
    assert!(out.status.success(), "as nobody: {script}\n{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn what_a_user_creates_is_that_user_s() {
    let (_daemon, mnt, _dirs) = mount_fs();
    let open = mnt.path().join("open");
    std::fs::create_dir(&open).unwrap();
    std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o777)).unwrap();
    let shared = mnt.path().join("shared");
    std::fs::create_dir(&shared).unwrap();
    std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o2777)).unwrap();
    assert_eq!(std::fs::metadata(&shared).unwrap().mode() & 0o7777, 0o2777);

    let o = open.display();
    let s = shared.display();
    as_nobody(&format!(
        "echo hi > {o}/f; mkdir {o}/d; ln -s f {o}/l; \
         python3 -c \"import os; os.close(os.open('{s}/g', os.O_CREAT | os.O_WRONLY, 0o2755))\"; \
         mkdir {s}/sd; \
         echo more >> {o}/f; \
         mkdir {o}/many; for i in 0 1 2 3 4 5 6 7 8 9; do echo $i > {o}/many/f$i; mkdir {o}/many/d$i; done"
    ));

    for name in ["f", "d"] {
        let m = std::fs::metadata(open.join(name)).unwrap();
        assert_eq!((m.uid(), m.gid()), (NOBODY, NOBODY), "{name} not owned by its creator");
    }
    // Ten names in one directory within a second: it is delegated to the
    // mount, and its files and directories are made in the daemon first.
    for i in 0..10 {
        for name in [format!("f{i}"), format!("d{i}")] {
            let m = std::fs::metadata(open.join("many").join(&name)).unwrap();
            assert_eq!((m.uid(), m.gid()), (NOBODY, NOBODY), "many/{name} not owned by its creator");
        }
    }
    let l = std::fs::symlink_metadata(open.join("l")).unwrap();
    assert_eq!((l.uid(), l.gid()), (NOBODY, NOBODY), "the link not owned by its creator");
    assert_eq!(std::fs::read(open.join("f")).unwrap(), b"hi\nmore\n", "the creator could not write its own file again");

    // A set-group-ID directory hands down its group; a file a non-member made
    // there loses the bit, a directory keeps it. From Linux 6.0 the kernel
    // strips the file's bit itself before asking, so only `meta::owner_tests`
    // checks the daemon's strip (older kernels rely on it).
    let g = std::fs::metadata(shared.join("g")).unwrap();
    assert_eq!((g.uid(), g.gid()), (NOBODY, 0), "g: group not inherited");
    assert_eq!(g.mode() & 0o7777, 0o755, "g: set-group-ID kept for a non-member");
    let sd = std::fs::metadata(shared.join("sd")).unwrap();
    assert_eq!((sd.uid(), sd.gid()), (NOBODY, 0), "sd: group not inherited");
    assert_eq!(sd.mode() & 0o2000, 0o2000, "sd: set-group-ID not inherited by the directory");
}
