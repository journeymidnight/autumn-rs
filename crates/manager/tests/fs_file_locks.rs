//! Whole-file locks in the fs core (`autumn_fs::file_lock`), driven through
//! the API the mount calls — no kernel mount, so these run everywhere
//! (`fuse_flock.rs` is the two-real-mount half).
//!
//! Each `FsState` is its own lease holder, so two of them are two mounts.
//!
//! Run with nextest (one process per test): the tests set process-wide holds.

mod support;

use std::ffi::OsStr;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use autumn_fs::file_lock::{self, Ctx, Kind, Outcome, DOWNGRADE_TEST_REFUSE};
use autumn_fs::state::FsState;
use autumn_fs::{dir, ino_lease, meta};
use autumn_rpc::client::RpcClient;

use support::*;

async fn boot(base: u16, part: u64) -> (String, (tempfile::TempDir, tempfile::TempDir)) {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let (n1, n2) = (pick_addr(), pick_addr());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    start_extent_node(n1, dirs.0.path().to_path_buf(), 1);
    start_extent_node(n2, dirs.1.path().to_path_buf(), 2);
    let mgr = RpcClient::connect(mgr_addr).await.unwrap();
    register_two_nodes(&mgr, n1, n2, base).await;
    let (log, row, meta_stream) = create_three_streams(&mgr).await;
    upsert_partition(&mgr, part, log, row, meta_stream, b"", b"\xff\xff\xff\xff").await;
    start_partition_server(base as u64, mgr_addr, pick_addr());
    compio::time::sleep(Duration::from_millis(1500)).await;
    create_namespaces(mgr_addr, &["fs"]).await;
    (mgr_addr.to_string(), dirs)
}

async fn mount(mgr: &str) -> FsState {
    let mut st = FsState::new(mgr).await.expect("mount");
    meta::ensure_root(&mut st).await.expect("root");
    st
}

fn granted(o: &Outcome) -> bool {
    matches!(o, Outcome::Granted)
}

/// A downgrade gives the writer slot back and asks for a shared lock, and that
/// ask can be refused — `flock(2)`: a conversion is not atomic, so it "either
/// blocks, or fails if LOCK_NB was specified". The caller must be TOLD, or two
/// mounts each believe they hold the file.
#[test]
fn a_refused_downgrade_tells_the_caller() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(268, 26801).await;
        let (mut a, mut b) = (mount(&mgr).await, mount(&mgr).await);
        let (ino, _) = dir::create(&mut a, 1, OsStr::new("kernel.lock"), 0o644).await.expect("create");
        let (ca, cb) = (Ctx::of(&a), Ctx::of(&b));

        assert!(granted(&file_lock::lock(&ca, ino, 1, Kind::Exclusive).await.expect("A locks")));

        // As if another mount took the file in the window the downgrade opens.
        DOWNGRADE_TEST_REFUSE.store(ino, Relaxed);
        let answer = file_lock::lock(&ca, ino, 1, Kind::Shared).await.expect("A downgrades");
        DOWNGRADE_TEST_REFUSE.store(0, Relaxed);
        assert!(!granted(&answer), "A was told its downgrade succeeded: {answer:?}");

        // And it really is gone: B takes it, which A's own table must agree
        // with (it holds nothing, so B is not refused locally either).
        assert!(granted(&file_lock::lock(&cb, ino, 2, Kind::Exclusive).await.expect("B locks")));
        let still_a = file_lock::lock(&ca, ino, 1, Kind::Exclusive).await.expect("A asks again");
        assert!(!granted(&still_a), "A took a lock B holds: {still_a:?}");
        drop(b);
    });
}

/// The partition forgets a shared lock at every reopen (a shared hold is
/// memory-only there, and the reopen grace cannot cover a name that is not a
/// key). The heartbeat's "not held" answer is the only notice, and asking
/// again is the only repair — a holder of a lock it already has makes no
/// further request.
#[test]
fn a_lost_lock_lease_is_asked_for_again() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(269, 26901).await;
        let (mut a, mut b) = (mount(&mgr).await, mount(&mgr).await);
        let (ino, _) = dir::create(&mut a, 1, OsStr::new("kernel.lock"), 0o644).await.expect("create");
        let (ca, cb) = (Ctx::of(&a), Ctx::of(&b));

        assert!(granted(&file_lock::lock(&ca, ino, 1, Kind::Shared).await.expect("A locks")));
        // Behind the mount's back, as a partition reopen does.
        ino_lease::release_lock(&a.client, &a.client_id, ino).await.expect("the partition forgets it");
        assert!(
            granted(&file_lock::lock(&cb, ino, 2, Kind::Exclusive).await.expect("B asks")),
            "the lock was not really lost, so this test proves nothing",
        );
        // Give it back, so what repairs A is the asking, not the sequence.
        file_lock::unlock(&cb, ino, 2).await;

        file_lock::regain(&ca, ino).await;
        // A holds it again: B's exclusive ask is refused.
        let bs = file_lock::lock(&cb, ino, 2, Kind::Exclusive).await.expect("B asks again");
        assert!(!granted(&bs), "A's lock was not asked for again: {bs:?}");
        drop(b);
    });
}

/// A clean unmount gives its locks back, instead of leaving another mount
/// refused for the rest of a lease TTL (30 s).
#[test]
fn an_unmount_gives_its_locks_back() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(270, 27001).await;
        let (mut a, mut b) = (mount(&mgr).await, mount(&mgr).await);
        let (ino, _) = dir::create(&mut a, 1, OsStr::new("kernel.lock"), 0o644).await.expect("create");
        let (ca, cb) = (Ctx::of(&a), Ctx::of(&b));

        assert!(granted(&file_lock::lock(&ca, ino, 1, Kind::Exclusive).await.expect("A locks")));
        let refused = file_lock::lock(&cb, ino, 2, Kind::Exclusive).await.expect("B asks");
        assert!(!granted(&refused), "B took A's lock: {refused:?}");

        file_lock::give_back_all(&ca, |_| true).await;
        assert!(granted(&file_lock::lock(&cb, ino, 2, Kind::Exclusive).await.expect("B asks again")));
        drop(b);
    });
}

/// One shard's unmount gives back the locks of the inodes it owns and no
/// others: another shard may be inside a request on one of its own, and an
/// entry removed under it leaves that request's grant recorded nowhere.
#[test]
fn a_shard_gives_back_only_its_own_locks() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(271, 27101).await;
        let (mut a, b) = (mount(&mgr).await, mount(&mgr).await);
        let (ino, _) = dir::create(&mut a, 1, OsStr::new("kernel.lock"), 0o644).await.expect("create");
        let (owner, other) = (a.shard(ino % 2, 2), a.shard((ino + 1) % 2, 2));
        let (ca, cb) = (Ctx::of(&a), Ctx::of(&b));

        assert!(granted(&file_lock::lock(&ca, ino, 1, Kind::Exclusive).await.expect("A locks")));
        file_lock::give_back_all(&ca, |i| other.owns(i)).await;
        let refused = file_lock::lock(&cb, ino, 2, Kind::Exclusive).await.expect("B asks");
        assert!(!granted(&refused), "a shard gave back a lock of an inode it does not own: {refused:?}");

        file_lock::give_back_all(&ca, |i| owner.owns(i)).await;
        assert!(granted(&file_lock::lock(&cb, ino, 2, Kind::Exclusive).await.expect("B asks again")));
    });
}
