//! A file unlinked on the mount that has it open stays readable until its
//! last close, also when its lease slot went before: a failed poll drops a
//! READ slot, and a revoked slot goes at its first close; the unlink's
//! reclaim then saw nothing open (`FsState::open_here` now says it).
//! Drives `dispatch::handle_request` on one `FsState`, no kernel.

mod support;

use std::time::{Duration, Instant};

use autumn_fs::schema::{self, DirentValue, DT_REG, ROOT_INO};
use autumn_fs::state::FsState;
use autumn_fs::{key, meta};
use autumn_fuse::{bridge, dispatch};
use autumn_rpc::client::RpcClient;

use support::*;

const INO: u64 = 81;
const O_RDONLY: i32 = 0;
const O_WRONLY: i32 = 1;
const O_RDWR: i32 = 2;

async fn call<T: Send + 'static>(state: &mut FsState, make: impl FnOnce(bridge::Reply<T>) -> bridge::FsRequest) -> anyhow::Result<T> {
    let (tx, rx) = bridge::reply_channel::<T>();
    dispatch::handle_request(state, make(tx), None).await;
    rx.recv_timeout(Duration::from_secs(30)).expect("reply")
}

#[test]
fn an_unlinked_file_open_to_read_outlives_a_failed_poll() {
    let _ = tracing_subscriber::fmt().with_env_filter("autumn_fs=warn").try_init();
    autumn_fs::params().lease_heartbeat_secs.set(3);
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let (n1_addr, n2_addr) = (pick_addr(), pick_addr());
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.unwrap();
        register_two_nodes(&mgr, n1_addr, n2_addr, 129).await;
        let (log, row, meta_stream) = create_three_streams(&mgr).await;
        upsert_partition(&mgr, 12901, log, row, meta_stream, b"", b"\xff\xff\xff\xff").await;
        let ps_addr = pick_addr();
        const PS_FLAGS: &[&str] = &["--lease-ttl-secs", "15", "--lease-grace-ms", "0"];
        let mut ps = start_partition_server_killable_with(129, mgr_addr, ps_addr, PS_FLAGS);
        compio::time::sleep(Duration::from_millis(1500)).await;
        create_namespaces(mgr_addr, &["fs"]).await;

        let mut a = FsState::new(&mgr_addr.to_string()).await.expect("mount a");
        dispatch::init_root(&mut a).await.expect("init_root");
        dispatch::spawn_lease_background_tasks(&a, None);
        let m = meta::new_file_meta(0o644, 0, 0);
        meta::put_new_inode(&mut a, INO, &m).await.expect("inode");
        let dv = schema::encode_dirent(&DirentValue { child_inode: INO, file_type: DT_REG });
        a.kv_put(&key::dirent_key(ROOT_INO, b"kept.bin"), &dv).await.expect("dirent");

        // Written and closed, then open to read.
        call(&mut a, |reply| bridge::FsRequest::Open { ino: INO, flags: O_WRONLY, reply }).await.expect("open w");
        call(&mut a, |reply| bridge::FsRequest::Write { ino: INO, offset: 0, data: vec![0xAB; 4096], reply }).await.expect("write");
        call(&mut a, |reply| bridge::FsRequest::Release { ino: INO, flags: O_WRONLY, flush: true, reply }).await.expect("close w");
        call(&mut a, |reply| bridge::FsRequest::Open { ino: INO, flags: O_RDONLY, reply }).await.expect("open r");
        assert!(a.held_leases.borrow().contains_key(&INO));
        a.meta_invalidated.borrow_mut().clear();

        // The poll fails under a killed partition server; the server restarts.
        compio::time::sleep(Duration::from_secs(2)).await;
        ps.kill();
        let deadline = Instant::now() + Duration::from_secs(40);
        while !a.meta_invalidated.borrow().contains(&INO) {
            assert!(Instant::now() < deadline, "the poll never failed");
            compio::time::sleep(Duration::from_millis(100)).await;
        }
        let _ps = start_partition_server_killable_with(129, mgr_addr, ps_addr, PS_FLAGS);
        compio::time::sleep(Duration::from_secs(3)).await;
        assert!(!a.held_leases.borrow().contains_key(&INO), "the READ slot outlived the failed poll: the test proves nothing");

        // The same mount unlinks it while its read fd is open.
        call(&mut a, |reply| bridge::FsRequest::Unlink { parent: ROOT_INO, name: "kept.bin".into(), reply }).await.expect("unlink");
        compio::time::sleep(Duration::from_secs(2)).await;
        let head = autumn_fs::read::read(&mut a, INO, 0, 16).await;
        assert!(
            head.as_ref().is_ok_and(|h| h == &vec![0xABu8; 16]),
            "an open fd's file was reclaimed: read {head:?}, slot held: {}",
            a.held_leases.borrow().contains_key(&INO)
        );
        call(&mut a, |reply| bridge::FsRequest::Release { ino: INO, flags: O_RDONLY, flush: false, reply }).await.expect("close r");
        assert!(gone_soon(&mut a, INO).await, "not reclaimed at the last close");
    });
    drop((n1_dir, n2_dir));
}

async fn gone_soon(state: &mut FsState, ino: u64) -> bool {
    let until = Instant::now() + Duration::from_secs(10);
    while state.kv_get_opt(&key::inode_key(ino)).await.unwrap().is_some() {
        if Instant::now() > until {
            return false;
        }
        compio::time::sleep(Duration::from_millis(100)).await;
    }
    true
}

/// Two write fds; another client takes the file's lease by force and gives
/// it back, so the mount's writer slot is revoked and goes at the first
/// close. An unlink by the mount then waits for the second.
#[test]
fn an_unlinked_file_outlives_a_revoked_slot_s_first_close() {
    let _ = tracing_subscriber::fmt().with_env_filter("autumn_fs=warn").try_init();
    autumn_fs::params().lease_heartbeat_secs.set(3);
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let (n1_addr, n2_addr) = (pick_addr(), pick_addr());
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.unwrap();
        register_two_nodes(&mgr, n1_addr, n2_addr, 130).await;
        let (log, row, meta_stream) = create_three_streams(&mgr).await;
        upsert_partition(&mgr, 13001, log, row, meta_stream, b"", b"\xff\xff\xff\xff").await;
        let ps_addr = pick_addr();
        let _ps = start_partition_server_killable_with(130, mgr_addr, ps_addr, &["--lease-grace-ms", "0", "--lease-revoke-grace-ms", "500"]);
        compio::time::sleep(Duration::from_millis(1500)).await;
        create_namespaces(mgr_addr, &["fs"]).await;

        let mut a = FsState::new(&mgr_addr.to_string()).await.expect("mount a");
        dispatch::init_root(&mut a).await.expect("init_root");
        dispatch::spawn_lease_background_tasks(&a, None);
        let m = meta::new_file_meta(0o644, 0, 0);
        meta::put_new_inode(&mut a, INO, &m).await.expect("inode");
        let dv = schema::encode_dirent(&DirentValue { child_inode: INO, file_type: DT_REG });
        a.kv_put(&key::dirent_key(ROOT_INO, b"kept.bin"), &dv).await.expect("dirent");
        call(&mut a, |reply| bridge::FsRequest::Open { ino: INO, flags: O_WRONLY, reply }).await.expect("open w");
        call(&mut a, |reply| bridge::FsRequest::Write { ino: INO, offset: 0, data: vec![0xCD; 4096], reply }).await.expect("write");
        call(&mut a, |reply| bridge::FsRequest::Release { ino: INO, flags: O_WRONLY, flush: true, reply }).await.expect("close w");
        for _ in 0..2 {
            call(&mut a, |reply| bridge::FsRequest::Open { ino: INO, flags: O_RDWR, reply }).await.expect("open rw");
        }

        let b = FsState::new(&mgr_addr.to_string()).await.expect("client b");
        let forced = autumn_fs::ino_lease::acquire_force(&b.client, &b.client_id, INO, autumn_rpc::lease_rpc::MODE_WRITE).await.expect("force");
        assert!(matches!(forced, autumn_fs::ino_lease::AcquireResult::Granted(_)), "not granted");
        let deadline = Instant::now() + Duration::from_secs(20);
        while !a.held_leases.borrow().get(&INO).is_some_and(|l| l.revoked) {
            assert!(Instant::now() < deadline, "the slot was never revoked");
            compio::time::sleep(Duration::from_millis(100)).await;
        }
        autumn_fs::ino_lease::release(&b.client, &b.client_id, INO).await.expect("b gives it back");

        call(&mut a, |reply| bridge::FsRequest::Release { ino: INO, flags: O_RDWR, flush: false, reply }).await.expect("close 1");
        assert!(!a.held_leases.borrow().contains_key(&INO), "the revoked slot outlived its first close: the test proves nothing");
        call(&mut a, |reply| bridge::FsRequest::Unlink { parent: ROOT_INO, name: "kept.bin".into(), reply }).await.expect("unlink");
        compio::time::sleep(Duration::from_secs(2)).await;
        let head = autumn_fs::read::read(&mut a, INO, 0, 16).await;
        assert!(head.as_ref().is_ok_and(|h| h == &vec![0xCDu8; 16]), "an open fd's file was reclaimed: read {head:?}");
        call(&mut a, |reply| bridge::FsRequest::Release { ino: INO, flags: O_RDWR, flush: false, reply }).await.expect("close 2");
        assert!(gone_soon(&mut a, INO).await, "not reclaimed at the last close");
    });
    drop((n1_dir, n2_dir));
}
