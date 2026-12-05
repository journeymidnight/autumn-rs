//! Directory leases in the fs core (`autumn_fs::dir_lease`): every name
//! change is written under the parent's DIR_MUTATE; removing a directory
//! (rmdir, rename over an empty one) holds its EXCLUSIVE from the check that
//! it is empty until it is gone, so a name created in it meanwhile is not
//! lost; a DIR_MUTATE the partition dropped is asked for again; an idle one
//! is given back.
//!
//! Run with nextest (one process per test): the tests set process-wide holds
//! and parameters.

mod support;

use std::cell::Cell;
use std::ffi::OsStr;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

use autumn_client::WriteOptions;
use autumn_fs::dir::{EMPTY_DIR_TEST_HELD, EMPTY_DIR_TEST_HOLD};
use autumn_fs::state::FsState;
use autumn_fs::{dir, ino_lease, key, meta};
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

async fn wait_held() {
    let t = Instant::now();
    while !EMPTY_DIR_TEST_HELD.load(Relaxed) {
        assert!(t.elapsed() < Duration::from_secs(20), "the removal never reached its hold");
        compio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// `remove` (held right after its emptiness check) races a create in the
/// directory it removes: the create waits for the removal and then finds the
/// directory gone; no name is left in it.
async fn a_create_waits_for_the_removal(
    a: &mut FsState,
    b: &mut FsState,
    gone: u64,
    remove: impl std::future::Future<Output = anyhow::Result<()>>,
) {
    let created = Cell::new(false);
    let (removed, create, ()) = futures::join!(remove, async {
        wait_held().await;
        let r = dir::create(b, gone, OsStr::new("late"), 0o644).await;
        created.set(true);
        r
    }, async {
        wait_held().await;
        compio::time::sleep(Duration::from_millis(600)).await;
        assert!(!created.get(), "a create went in while the directory was being removed");
        EMPTY_DIR_TEST_HOLD.store(false, Relaxed);
    });
    removed.expect("the removal");
    let e = create.expect_err("a create into the removed directory");
    assert!(e.to_string().contains("ENOENT"), "{e:#}");
    let prefix = key::dirent_prefix(gone);
    assert!(a.kv_range_keys(&prefix, &prefix, 1).await.unwrap().is_empty(), "a name was left in the removed directory");
}

#[test]
fn rmdir_and_a_create_in_the_directory_lose_no_name() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(251, 25101).await;
        let (mut a, mut b) = (mount(&mgr).await, mount(&mgr).await);
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.expect("mkdir");
        EMPTY_DIR_TEST_HOLD.store(true, Relaxed);
        let mut a2 = mount(&mgr).await;
        let rm = dir::rmdir(&mut a2, 1, OsStr::new("d"));
        a_create_waits_for_the_removal(&mut a, &mut b, d, rm).await;
    });
}

#[test]
fn rename_over_a_directory_and_a_create_in_it_lose_no_name() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(252, 25201).await;
        let (mut a, mut b) = (mount(&mgr).await, mount(&mgr).await);
        dir::mkdir(&mut a, 1, OsStr::new("src"), 0o755).await.expect("mkdir src");
        let (t, _) = dir::mkdir(&mut a, 1, OsStr::new("t"), 0o755).await.expect("mkdir t");
        EMPTY_DIR_TEST_HOLD.store(true, Relaxed);
        let mut a2 = mount(&mgr).await;
        let mv = dir::rename(&mut a2, 1, OsStr::new("src"), 1, OsStr::new("t"));
        a_create_waits_for_the_removal(&mut a, &mut b, t, mv).await;
        assert!(dir::lookup_opt(&mut a, 1, OsStr::new("src")).await.unwrap().is_none());
    });
}

/// A DIR_MUTATE the partition no longer lists (given back behind the
/// session's back) refuses the next write; the session asks again and the
/// create goes through.
#[test]
fn a_dropped_directory_lease_is_asked_for_again() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(253, 25301).await;
        let mut a = mount(&mgr).await;
        dir::create(&mut a, 1, OsStr::new("one"), 0o644).await.expect("first create");
        ino_lease::release(&a.client, &a.client_id, 1).await.expect("drop the lease at the partition");
        dir::create(&mut a, 1, OsStr::new("two"), 0o644).await.expect("a create after the lease was dropped");
        assert!(dir::lookup_opt(&mut a, 1, OsStr::new("two")).await.unwrap().is_some());
    });
}

/// A DIR_MUTATE holds another client's removal of the directory off; given
/// back once idle, the removal goes through. A directory that is not empty
/// is refused at once, whoever holds it.
#[test]
fn an_idle_directory_lease_is_given_back() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        autumn_fs::params().lease_heartbeat_secs.set(1);
        let (mgr, _dirs) = boot(254, 25401).await;
        let (mut a, mut b) = (mount(&mgr).await, mount(&mgr).await);
        autumn_fs::lease_tasks::spawn_lease_background_tasks(&a, None);
        // Past the grace after the partition opened (no EXCLUSIVE before).
        compio::time::sleep(Duration::from_secs(6)).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.expect("mkdir");
        dir::create(&mut a, d, OsStr::new("f"), 0o644).await.expect("create");
        let t = Instant::now();
        let full = dir::rmdir(&mut b, 1, OsStr::new("d")).await.expect_err("removed a directory with a name in it");
        assert!(full.to_string().contains("ENOTEMPTY") && t.elapsed() < Duration::from_secs(1), "{full:#} after {:?}", t.elapsed());
        dir::unlink(&mut a, d, OsStr::new("f")).await.expect("unlink");
        b.client.set_rpc_timeout(Duration::from_secs(1));
        let busy = dir::rmdir(&mut b, 1, OsStr::new("d")).await.expect_err("removed under another's DIR_MUTATE");
        assert!(busy.to_string().contains("changing the directory"), "{busy:#}");
        b.client.set_rpc_timeout(Duration::from_secs(20));
        let t = Instant::now();
        dir::rmdir(&mut b, 1, OsStr::new("d")).await.expect("rmdir once the lease is idle");
        assert!(t.elapsed() < Duration::from_secs(10), "waited {:?}", t.elapsed());
    });
}

/// An intent record that does not decode keeps every change of its
/// directory off (nothing guesses what a batch did), and a refused create or
/// link leaves nothing behind.
#[test]
fn an_unreadable_intent_record_keeps_a_directory_from_changing() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(255, 25501).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.expect("mkdir");
        let mut k = key::intent_prefix(d);
        k.extend_from_slice(&1u64.to_be_bytes());
        a.client.put(&k, b"batch", WriteOptions::default()).await.expect("intent record");
        autumn_fs::dir_lease::give_back_all(&a).await;
        let mut b = mount(&mgr).await;
        let e = dir::create(&mut b, d, OsStr::new("f"), 0o644).await.expect_err("a create beside an unreadable intent record");
        assert!(format!("{e:#}").contains("intent record"), "{e:#}");
        let refused = b.next_inode - 1;
        assert!(b.kv_get_opt(&key::inode_key(refused)).await.unwrap().is_none(), "the refused create left inode {refused}");
        // A link into it is refused with its count unchanged.
        let (f, _) = dir::create(&mut a, 1, OsStr::new("f"), 0o644).await.expect("create f");
        dir::link(&mut b, f, d, OsStr::new("f2")).await.expect_err("a link beside an intent record");
        assert_eq!(meta::fetch_inode(&mut a, f).await.unwrap().nlink, 1, "the refused link kept its count");
    });
}

/// A move into a directory another client is removing: refused before the
/// old name goes, so the file keeps its name.
#[test]
fn a_move_into_a_directory_being_removed_keeps_its_name() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(256, 25601).await;
        let mut a = mount(&mgr).await;
        let (src, _) = dir::mkdir(&mut a, 1, OsStr::new("src"), 0o755).await.expect("mkdir src");
        let (x, _) = dir::create(&mut a, src, OsStr::new("x"), 0o644).await.expect("create x");
        let (dst, _) = dir::mkdir(&mut a, 1, OsStr::new("dst"), 0o755).await.expect("mkdir dst");
        let mut mover = mount(&mgr).await;
        mover.client.set_rpc_timeout(Duration::from_secs(2));
        EMPTY_DIR_TEST_HOLD.store(true, Relaxed);
        let mut remover = mount(&mgr).await;
        let (removed, ()) = futures::join!(dir::rmdir(&mut remover, 1, OsStr::new("dst")), async {
            wait_held().await;
            let r = dir::rename(&mut mover, src, OsStr::new("x"), dst, OsStr::new("x")).await;
            assert!(r.is_err(), "moved into a directory being removed");
            EMPTY_DIR_TEST_HOLD.store(false, Relaxed);
        });
        removed.expect("rmdir dst");
        assert_eq!(dir::lookup_opt(&mut a, src, OsStr::new("x")).await.unwrap().map(|(i, _)| i), Some(x), "the moved file lost its name");
        let prefix = key::dirent_prefix(dst);
        assert!(a.kv_range_keys(&prefix, &prefix, 1).await.unwrap().is_empty());
    });
}

/// An S3 publish (and a directory it creates) into a directory being
/// removed waits for the removal and fails, leaving no name and undoing its
/// file: S3 names are written under the directory's DIR_MUTATE too.
#[test]
fn an_s3_publish_into_a_directory_being_removed_loses_no_name() {
    use autumn_fs::publish::{self, Condition, NewFile};
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(258, 25801).await;
        let (mut a, mut b) = (mount(&mgr).await, mount(&mgr).await);
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.expect("mkdir");
        let mut f = NewFile::begin(&mut b, d, b"obj").await.expect("begin");
        f.write(&mut b, b"payload").await.unwrap();
        f.finish(&mut b).await.unwrap();
        let new_ino = f.ino;
        // Its lease on `d`, taken at the start, given back idle.
        autumn_fs::dir_lease::give_back_all(&b).await;
        EMPTY_DIR_TEST_HOLD.store(true, Relaxed);
        let mut a2 = mount(&mgr).await;
        let written = Cell::new(false);
        let (removed, (published, made), ()) = futures::join!(dir::rmdir(&mut a2, 1, OsStr::new("d")), async {
            wait_held().await;
            let p = f.publish(&mut b, Condition::None).await;
            let m = publish::ensure_dirs(&mut b, d, &[b"sub"]).await;
            written.set(true);
            (p, m)
        }, async {
            wait_held().await;
            compio::time::sleep(Duration::from_millis(600)).await;
            assert!(!written.get(), "an S3 name went in while the directory was being removed");
            EMPTY_DIR_TEST_HOLD.store(false, Relaxed);
        });
        removed.expect("the removal");
        // Refusals, nothing written: 409 at the gateway, not 500.
        assert!(matches!(published, Err(publish::PublishError::Busy(_))), "{published:?}");
        assert!(matches!(made, Err(publish::PublishError::Busy(_))), "{made:?}");
        let prefix = key::dirent_prefix(d);
        assert!(a.kv_range_keys(&prefix, &prefix, 1).await.unwrap().is_empty(), "a name was left in the removed directory");
        assert!(a.kv_get_opt(&key::inode_key(new_ino)).await.unwrap().is_none(), "the refused publish left its file");
    });
}

/// A dead session's record is recovered under its directory's EXCLUSIVE,
/// asked for once: while another client changes the directory the record
/// waits (the sweep does not block on it), and it is recovered once the
/// directory is idle.
#[test]
fn a_dead_session_in_a_busy_directory_waits_for_it() {
    use autumn_fs::publish::{self, NewFile};
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(259, 25901).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.expect("mkdir");
        let mut dead = mount(&mgr).await;
        let mut f = NewFile::begin(&mut dead, d, b"orphan").await.unwrap();
        f.write(&mut dead, b"never published").await.unwrap();
        f.finish(&mut dead).await.unwrap();
        let s = dead.session.unwrap();
        // Its leases lapse: the session's and its DIR_MUTATE on `d`.
        ino_lease::release(&dead.client, &dead.client_id, s).await.unwrap();
        ino_lease::release(&dead.client, &dead.client_id, d).await.unwrap();
        // Past the partition's grace; `a` keeps changing `d`.
        compio::time::sleep(Duration::from_secs(6)).await;
        dir::create(&mut a, d, OsStr::new("busy"), 0o644).await.unwrap();
        let mut rescuer = mount(&mgr).await;
        let t = Instant::now();
        assert_eq!(publish::recover_dead_sessions(&mut rescuer).await.unwrap(), 0, "recovered under a busy directory");
        assert!(t.elapsed() < Duration::from_secs(2), "the sweep waited {:?} for the directory", t.elapsed());
        assert!(rescuer.kv_get_opt(&key::pending_key(s, f.ino)).await.unwrap().is_some());
        autumn_fs::dir_lease::give_back_all(&a).await;
        assert_eq!(publish::recover_dead_sessions(&mut rescuer).await.unwrap(), 1);
        assert!(rescuer.kv_get_opt(&key::inode_key(f.ino)).await.unwrap().is_none(), "the dead session's file was not undone");
    });
}
