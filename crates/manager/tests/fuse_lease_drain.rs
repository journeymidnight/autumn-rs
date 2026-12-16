//! A failed invalidation poll drops the mount's caches, but not a WRITE lease
//! the mount still holds: dropping and releasing the slot handed the lease to
//! the next mount that asked, and the writer's open fd failed every write from
//! then on. Mount A's poll fails when its partition server is killed (the
//! poll's reply never comes); the server restarts with A's writer slot. Drives
//! `dispatch::handle_request` on two `FsState`s, no kernel.

mod support;

use std::time::{Duration, Instant};

use autumn_fs::schema::{self, DirentValue, DT_REG, ROOT_INO};
use autumn_fs::state::FsState;
use autumn_fs::write::{flush_inode, FlushReport};
use autumn_fs::{key, meta};
use autumn_fuse::{bridge, dispatch};
use autumn_rpc::client::RpcClient;

use support::*;

const INO: u64 = 79;
const O_WRONLY: i32 = 1;

async fn seed_file(state: &mut FsState, name: &[u8], ino: u64) {
    let m = meta::new_file_meta(0o644, 0, 0);
    meta::put_new_inode(state, ino, &m).await.expect("put_inode");
    let dk = key::dirent_key(ROOT_INO, name);
    let dv = schema::encode_dirent(&DirentValue { child_inode: ino, file_type: DT_REG });
    state.kv_put(&dk, &dv).await.expect("put dirent");
}

async fn try_open(state: &mut FsState, ino: u64, flags: i32) -> anyhow::Result<(u64, u32)> {
    let (tx, rx) = bridge::reply_channel::<(u64, u32)>();
    dispatch::handle_request(state, bridge::FsRequest::Open { ino, flags, reply: tx }, None).await;
    rx.recv_timeout(Duration::from_secs(30)).expect("open reply")
}

async fn try_write(state: &mut FsState, ino: u64, data: Vec<u8>) -> anyhow::Result<u32> {
    let (tx, rx) = bridge::reply_channel::<u32>();
    dispatch::handle_request(state, bridge::FsRequest::Write { ino, offset: 0, data, reply: tx }, None).await;
    rx.recv_timeout(Duration::from_secs(10)).expect("write reply")
}

#[test]
fn a_failed_poll_keeps_the_write_lease() {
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
        register_two_nodes(&mgr, n1_addr, n2_addr, 128).await;
        let (log, row, meta_stream) = create_three_streams(&mgr).await;
        upsert_partition(&mgr, 12801, log, row, meta_stream, b"", b"\xff\xff\xff\xff").await;
        let ps_addr = pick_addr();
        const PS_FLAGS: &[&str] = &["--lease-ttl-secs", "15", "--lease-grace-ms", "0"];
        let mut ps = start_partition_server_killable_with(128, mgr_addr, ps_addr, PS_FLAGS);
        compio::time::sleep(Duration::from_millis(1500)).await;
        create_namespaces(mgr_addr, &["fs"]).await;

        let mut a = FsState::new(&mgr_addr.to_string()).await.expect("mount a");
        dispatch::spawn_lease_background_tasks(&a, None);
        let mut b = FsState::new(&mgr_addr.to_string()).await.expect("mount b");
        seed_file(&mut a, b"drained.bin", INO).await;

        // A holds the WRITE lease; its first 4096 bytes are durable.
        try_open(&mut a, INO, O_WRONLY).await.expect("a open");
        assert_eq!(try_write(&mut a, INO, vec![0xAAu8; 4096]).await.expect("a write"), 4096);
        flush_inode(&mut a, INO, FlushReport::ToApplication).await.expect("a fsync");
        a.meta_invalidated.borrow_mut().clear();

        // Kill A's partition server under its parked poll; the drain runs.
        // The server restarts with A's writer slot.
        compio::time::sleep(Duration::from_secs(2)).await;
        ps.kill();
        let deadline = Instant::now() + Duration::from_secs(40);
        while !a.meta_invalidated.borrow().contains(&INO) {
            assert!(Instant::now() < deadline, "the poll never failed");
            compio::time::sleep(Duration::from_millis(100)).await;
        }
        let _ps = start_partition_server_killable_with(128, mgr_addr, ps_addr, PS_FLAGS);

        // Past the lease TTL, B asks for the lease: A still holds it. B's OPEN
        // is served — the writer slot it could not get waits for its first
        // byte (`write::ensure_write_lease`) — and that first byte is what the
        // conflict comes back on.
        compio::time::sleep(Duration::from_secs(20)).await;
        try_open(&mut b, INO, O_WRONLY).await.expect("b open is served under a read lease");
        assert_eq!(
            b.held_leases.borrow().get(&INO).map(|s| s.mode),
            Some(autumn_rpc::lease_rpc::MODE_READ),
            "B must not have taken the writer slot A still holds"
        );
        let b_write = try_write(&mut b, INO, vec![0xBBu8; 10]).await;
        assert!(
            b_write.as_ref().is_err_and(|e| format!("{e:#}").contains("lease conflict")),
            "A's write lease was given up when its poll failed: {b_write:?}"
        );

        // A, still the writer, writes on its open fd and syncs.
        assert_eq!(try_write(&mut a, INO, vec![0xCCu8; 10]).await.expect("a late write"), 10);
        flush_inode(&mut a, INO, FlushReport::ToApplication).await.expect("a fsync");
        let mut c = FsState::new(&mgr_addr.to_string()).await.expect("mount c");
        let head = autumn_fs::read::read(&mut c, INO, 0, 16).await.expect("c read");
        assert_eq!(&head[..10], &[0xCCu8; 10]);
        assert_eq!(&head[10..], &[0xAAu8; 6]);
    });
    drop((n1_dir, n2_dir));
}
