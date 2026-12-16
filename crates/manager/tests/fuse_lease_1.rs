//! autumn-fuse mount Open/Release acquires +
//! releases an inode lease at the inode's partition. End-to-end:
//!
//! 1. Two `FsState` instances (representing two mounts) acquire
//!    leases via the fuse `Open` dispatch path. A WRITE-mode Open
//!    on the same ino from the second mount is served under a READ
//!    lease — the writer slot waits for the first byte, and that
//!    first byte is what returns Err (conflict).
//! 2. After mount A releases, mount B's write succeeds.
//! 3. Read-only Opens from N mounts coexist on the same ino.
//! 4. The held_leases bookkeeping refcounts in-mount: multiple
//!    Opens of the same ino bump the refcount; ReleaseLease fires
//!    only on the 1→0 transition.
//!
//! Drives `dispatch::handle_request` directly through the bridge
//! channel rather than through a real `fuser` mount — same code
//! path, no kernel involvement, on an in-process cluster.

mod support;

use std::time::Duration;

use autumn_client::ClusterClient;
use autumn_rpc::client::RpcClient;
use autumn_rpc::lease_rpc::{CLIENT_KIND_FUSE, MODE_READ as LEASE_MODE_READ, MODE_WRITE as LEASE_MODE_WRITE};

use autumn_fs::schema::{self, DirentValue, DT_REG, ROOT_INO};
use autumn_fs::state::FsState;
use autumn_fs::{key, meta};
use autumn_fuse::{bridge, dispatch};

use support::*;

async fn boot_cluster(
    mgr_addr: std::net::SocketAddr,
    n1_addr: std::net::SocketAddr,
    n2_addr: std::net::SocketAddr,
    base: u16,
    part_id: u64,
) -> ClusterClient {
    let mgr = RpcClient::connect(mgr_addr).await.unwrap();
    register_two_nodes(&mgr, n1_addr, n2_addr, base).await;
    let (log, row, meta) = create_three_streams(&mgr).await;
    upsert_partition(&mgr, part_id, log, row, meta, b"", b"\xff\xff\xff\xff").await;
    let ps_addr = pick_addr();
    start_partition_server(base as u64, mgr_addr, ps_addr);
    compio::time::sleep(Duration::from_millis(1500)).await;
    let _ = RpcClient::connect(ps_addr).await.unwrap();
    create_namespaces(mgr_addr, &["fs"]).await;
    let cluster = ClusterClient::connect_raw(&mgr_addr.to_string())
        .await
        .expect("ClusterClient::connect");
    cluster.set_rpc_timeout(Duration::from_secs(30));
    cluster
}

/// Seed a file inode + dirent on `state` so `dispatch::Open` finds
/// it via the inode key path.
async fn seed_file(state: &mut FsState, name: &[u8], ino: u64) {
    let m = meta::new_file_meta(0o644, 0, 0);
    meta::put_new_inode(state, ino, &m).await.expect("put_inode");
    let dk = key::dirent_key(ROOT_INO, name);
    let dv = schema::encode_dirent(&DirentValue {
        child_inode: ino,
        file_type: DT_REG,
    });
    state.kv_put(&dk, &dv).await.expect("put dirent");
}

/// Open via the dispatch path. Returns Result<(fh, FOPEN_* flags), anyhow::Error>.
async fn dispatch_open(
    state: &mut FsState,
    ino: u64,
    flags: i32,
) -> anyhow::Result<(u64, u32)> {
    let (tx, rx) = bridge::reply_channel::<(u64, u32)>();
    let req = bridge::FsRequest::Open {
        ino,
        flags,
        reply: tx,
    };
    dispatch::handle_request(state, req, None).await;
    rx.recv_timeout(Duration::from_secs(10))
        .map_err(|_| anyhow::anyhow!("reply timeout"))?
}

/// One WRITE through the dispatch path, which is where a deferred write lease
/// is taken (or refused).
async fn dispatch_write(
    state: &mut FsState,
    ino: u64,
    offset: i64,
    data: &[u8],
) -> anyhow::Result<u32> {
    let (tx, rx) = bridge::reply_channel::<u32>();
    let req = bridge::FsRequest::Write {
        ino,
        offset,
        data: data.to_vec(),
        reply: tx,
    };
    dispatch::handle_request(state, req, None).await;
    rx.recv_timeout(Duration::from_secs(10))
        .map_err(|_| anyhow::anyhow!("reply timeout"))?
}

/// `flags` are the fd's open flags, as the kernel echoes them on RELEASE —
/// they say which role's refcount this close drops.
async fn dispatch_release(state: &mut FsState, ino: u64, flags: i32) -> anyhow::Result<()> {
    let (tx, rx) = bridge::reply_channel::<()>();
    let req = bridge::FsRequest::Release {
        ino,
        flags,
        flush: false,
        reply: tx,
    };
    dispatch::handle_request(state, req, None).await;
    rx.recv_timeout(Duration::from_secs(10))
        .map_err(|_| anyhow::anyhow!("reply timeout"))?
}

#[test]
fn fuse_two_mounts_write_lease_conflict_and_release_unblocks() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);

    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot_cluster(mgr_addr, n1_addr, n2_addr, 139, 13901).await;

        // Each "mount" is its own FsState (own ClusterClient + own lease
        // holder uuid). Mirrors two daemons on different
        // hosts mounting the same partition layer.
        let mut mount_a = FsState::new(&mgr_addr.to_string())
            .await
            .expect("mount A");
        let mut mount_b = FsState::new(&mgr_addr.to_string())
            .await
            .expect("mount B");
        assert_ne!(
            mount_a.client_id.id().uuid,
            mount_b.client_id.id().uuid,
            "mounts must have distinct UUIDs"
        );
        assert_eq!(
            mount_a.client_id.id().kind,
            CLIENT_KIND_FUSE,
            "mount uses FUSE kind"
        );

        dispatch::init_root(&mut mount_a).await.expect("init_root A");
        // Root already exists; init on B is idempotent.
        dispatch::init_root(&mut mount_b).await.expect("init_root B");

        // Seed shared.bin (visible to both mounts since they share
        // the same backing partition).
        let ino = 700u64;
        seed_file(&mut mount_a, b"shared.bin", ino).await;

        // Mount A opens WRITE → granted.
        let fh_a = dispatch_open(&mut mount_a, ino, /* O_RDWR = */ 2)
            .await
            .expect("A open write");
        assert_eq!(fh_a.0, ino);
        assert_eq!(
            mount_a.held_leases.borrow().get(&ino).map(|s| s.mode),
            Some(LEASE_MODE_WRITE)
        );
        assert_eq!(
            mount_a.held_leases.borrow().get(&ino).map(|s| s.total_refs()),
            Some(1)
        );

        // Mount B opens WRITE → the writer slot is refused, so the open is
        // served under a READ lease and the write lease waits for the first
        // byte. An fd that writes nothing (a `filelock` lock file) needs no
        // more than this.
        let fh_b = dispatch_open(&mut mount_b, ino, /* O_WRONLY = */ 1)
            .await
            .expect("B open write is served under a read lease");
        assert_eq!(fh_b.0, ino);
        {
            let held = mount_b.held_leases.borrow();
            let slot = held.get(&ino).expect("B holds the read lease it opened under");
            assert_eq!(slot.mode, LEASE_MODE_READ, "B must not claim the writer slot");
            assert_eq!((slot.writer_refs, slot.reader_refs), (1, 0), "the fd is a writer");
        }

        // The first byte is where it is refused, and A still holds the slot.
        let err_b = dispatch_write(&mut mount_b, ino, 0, b"x")
            .await
            .err()
            .expect("B's first write must fail (A holds the writer lease)");
        assert!(
            err_b.to_string().contains("EBUSY"),
            "expected EBUSY in error, got: {err_b}"
        );
        assert_eq!(
            mount_b.held_leases.borrow().get(&ino).map(|s| s.mode),
            Some(LEASE_MODE_READ),
            "a refused upgrade must leave B's read lease as it was"
        );

        // A's writer slot is untouched by any of it.
        assert_eq!(
            mount_a.held_leases.borrow().get(&ino).map(|s| s.mode),
            Some(LEASE_MODE_WRITE)
        );

        // Mount A releases → B's deferred write lease is taken by its retry.
        dispatch_release(&mut mount_b, ino, /* O_WRONLY = */ 1)
            .await
            .expect("B release");
        dispatch_release(&mut mount_a, ino, /* O_RDWR = */ 2)
            .await
            .expect("A release first write fd");
        let fh_b = dispatch_open(&mut mount_b, ino, /* O_WRONLY = */ 1)
            .await
            .expect("B reopens with the slot free");
        assert_eq!(fh_b.0, ino);
        assert_eq!(
            dispatch_write(&mut mount_b, ino, 0, b"x").await.expect("B writes"),
            1
        );
        assert_eq!(
            mount_b.held_leases.borrow().get(&ino).map(|s| s.mode),
            Some(LEASE_MODE_WRITE),
            "the first byte takes the writer slot"
        );
        dispatch_release(&mut mount_b, ino, /* O_WRONLY = */ 1)
            .await
            .expect("B release after writing");
        assert!(mount_a.held_leases.borrow().get(&ino).is_none());
        assert!(mount_b.held_leases.borrow().get(&ino).is_none());

        // And with nobody holding it, a write open takes the slot at `open`,
        // the way it always did.
        let fh_b = dispatch_open(&mut mount_b, ino, /* O_RDWR = */ 2)
            .await
            .expect("B open write with the inode unheld");
        assert_eq!(fh_b.0, ino);
        assert_eq!(
            mount_b.held_leases.borrow().get(&ino).map(|s| s.mode),
            Some(LEASE_MODE_WRITE),
            "an uncontended write open still takes the writer slot at open"
        );
    });
}

#[test]
fn fuse_read_only_opens_coexist() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);

    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot_cluster(mgr_addr, n1_addr, n2_addr, 140, 14001).await;

        let mut mount_a = FsState::new(&mgr_addr.to_string())
            .await
            .expect("mount A");
        let mut mount_b = FsState::new(&mgr_addr.to_string())
            .await
            .expect("mount B");
        dispatch::init_root(&mut mount_a).await.expect("init A");
        dispatch::init_root(&mut mount_b).await.expect("init B");

        let ino = 800u64;
        seed_file(&mut mount_a, b"readonly.bin", ino).await;

        // Both mounts open RDONLY → both granted.
        let _fh_a = dispatch_open(&mut mount_a, ino, /* O_RDONLY = */ 0)
            .await
            .expect("A open ro");
        let _fh_b = dispatch_open(&mut mount_b, ino, /* O_RDONLY = */ 0)
            .await
            .expect("B open ro");
        assert_eq!(
            mount_a.held_leases.borrow().get(&ino).map(|s| s.mode),
            Some(LEASE_MODE_READ)
        );
        assert_eq!(
            mount_b.held_leases.borrow().get(&ino).map(|s| s.mode),
            Some(LEASE_MODE_READ)
        );
    });
}

#[test]
fn fuse_refcount_only_last_release_fires_releaselease() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);

    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot_cluster(mgr_addr, n1_addr, n2_addr, 141, 14101).await;

        let mut mount = FsState::new(&mgr_addr.to_string())
            .await
            .expect("mount");
        dispatch::init_root(&mut mount).await.expect("init");
        let ino = 900u64;
        seed_file(&mut mount, b"refcount.bin", ino).await;

        // Open the same ino twice in WRITE mode within the same mount.
        let _ = dispatch_open(&mut mount, ino, /* O_RDWR = */ 2)
            .await
            .expect("first open");
        let _ = dispatch_open(&mut mount, ino, /* O_RDWR = */ 2)
            .await
            .expect("second open (refcount)");
        assert_eq!(
            mount.held_leases.borrow().get(&ino).map(|s| s.total_refs()),
            Some(2),
            "two opens in same mount → refcount=2"
        );

        // First release → refcount drops to 1; manager-side lease
        // still held (proven by heartbeat round-trip below).
        dispatch_release(&mut mount, ino, /* O_RDWR = */ 2)
            .await
            .expect("first release");
        assert_eq!(
            mount.held_leases.borrow().get(&ino).map(|s| s.total_refs()),
            Some(1),
            "first release → refcount=1, lease still held"
        );
        // Manager still recognises the writer (heartbeat Renewed).
        assert!(ino_leases::held(&mount.client, &mount.client_id, ino).await, "still held");

        // Second release → refcount→0 → ReleaseLease fires.
        dispatch_release(&mut mount, ino, /* O_RDWR = */ 2)
            .await
            .expect("second release");
        assert!(mount.held_leases.borrow().get(&ino).is_none());

        // Manager now NotHeld.
        assert!(!ino_leases::held(&mount.client, &mount.client_id, ino).await, "not held");
    });
}

/// A write fd and a read fd on the SAME file in the same mount must coexist.
///
/// This is ffmpeg's MP4 faststart: it keeps the write handle open and reopens
/// the file `O_RDONLY` to move the moov atom to the front. The mount used to
/// refuse that second open with EBUSY — one `mode` slot per inode could not
/// describe a writer and a reader at once — so every ComfyUI SaveVideo failed
/// with "Device or resource busy". The lease never had that limit: readers
/// coexist with a writer, and only a DIFFERENT client's writer conflicts.
///
/// Ablation: restore the `slot.mode != req_mode` refusal in `dispatch`'s Open
/// arm and the READ open below fails with "lease mode mismatch".
#[test]
fn fuse_write_open_then_read_open_in_same_mount_coexist() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);

    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot_cluster(mgr_addr, n1_addr, n2_addr, 142, 14201).await;

        let mut mount = FsState::new(&mgr_addr.to_string())
            .await
            .expect("mount");
        dispatch::init_root(&mut mount).await.expect("init");
        let ino = 950u64;
        seed_file(&mut mount, b"faststart.mp4", ino).await;

        // open(W) — the encoder's output handle.
        let _ = dispatch_open(&mut mount, ino, /* O_RDWR = */ 2)
            .await
            .expect("write open");
        // open(R) while the writer is still open — the faststart reopen.
        let _ = dispatch_open(&mut mount, ino, /* O_RDONLY = */ 0)
            .await
            .expect("a read open alongside this mount's own writer must be allowed");
        {
            let held = mount.held_leases.borrow();
            let slot = held.get(&ino).expect("lease held");
            assert_eq!(
                (slot.writer_refs, slot.reader_refs),
                (1, 1),
                "both fds are counted, in their own roles"
            );
            assert_eq!(
                slot.mode, LEASE_MODE_WRITE,
                "the mount still holds the WRITE lease while a writer fd is open"
            );
        }
        // Writes keep flowing on the write fd while the reader is open.
        assert_eq!(dispatch::check_write_allowed(&mount.held_leases.borrow(), ino), Ok(()));

        // close(R) — the writer is untouched.
        dispatch_release(&mut mount, ino, /* O_RDONLY = */ 0)
            .await
            .expect("release reader");
        assert_eq!(
            mount.held_leases.borrow().get(&ino).map(|s| (s.writer_refs, s.reader_refs)),
            Some((1, 0))
        );
        assert!(
            ino_leases::held(&mount.client, &mount.client_id, ino).await,
            "closing the reader must not release the mount's lease"
        );

        // close(W) — last fd, lease goes back.
        dispatch_release(&mut mount, ino, /* O_RDWR = */ 2)
            .await
            .expect("release writer");
        assert!(mount.held_leases.borrow().get(&ino).is_none());
        assert!(!ino_leases::held(&mount.client, &mount.client_id, ino).await, "not held");
    });
}

/// Closing the last WRITE fd while a read fd stays open hands the writer slot
/// back to its partition. Without that downgrade a `tail -f` outliving the
/// writing process would hold the inode's single writer slot for as long as it
/// stayed open, and every other mount's writer would get EBUSY.
#[test]
fn fuse_last_writer_close_downgrades_and_frees_the_writer_slot() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);

    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot_cluster(mgr_addr, n1_addr, n2_addr, 143, 14301).await;

        let mut mount_a = FsState::new(&mgr_addr.to_string()).await.expect("mount A");
        dispatch::init_root(&mut mount_a).await.expect("init");
        let mut mount_b = FsState::new(&mgr_addr.to_string()).await.expect("mount B");
        let ino = 951u64;
        seed_file(&mut mount_a, b"downgrade.bin", ino).await;

        // A: writer + reader, then close the writer.
        let _ = dispatch_open(&mut mount_a, ino, /* O_RDWR = */ 2)
            .await
            .expect("A write open");
        let _ = dispatch_open(&mut mount_a, ino, /* O_RDONLY = */ 0)
            .await
            .expect("A read open");
        dispatch_release(&mut mount_a, ino, /* O_RDWR = */ 2)
            .await
            .expect("A release writer");

        {
            let held = mount_a.held_leases.borrow();
            let slot = held.get(&ino).expect("A still holds a lease for its read fd");
            assert_eq!((slot.writer_refs, slot.reader_refs), (0, 1));
            assert_eq!(slot.mode, LEASE_MODE_READ, "downgraded to a read lease");
        }
        // A's stale write fd can no longer write.
        assert_eq!(
            dispatch::check_write_allowed(&mount_a.held_leases.borrow(), ino),
            Err("wrong mode")
        );

        // B can now take the writer slot even though A's reader is still open.
        let _ = dispatch_open(&mut mount_b, ino, /* O_WRONLY = */ 1)
            .await
            .expect("B must get the writer slot A gave back");

        dispatch_release(&mut mount_b, ino, /* O_WRONLY = */ 1)
            .await
            .expect("B release");
        dispatch_release(&mut mount_a, ino, /* O_RDONLY = */ 0)
            .await
            .expect("A release reader");
        assert!(mount_a.held_leases.borrow().get(&ino).is_none());
    });
}

/// A read-only opener on ANOTHER machine is a separate client with its own
/// lease, so the two mounts must not interfere: the remote reader neither
/// blocks this mount's writer (a partition conflicts writers only with a
/// DIFFERENT client's writer, never with readers) nor loses its close-to-open
/// signal when this mount's writer closes while a local reader keeps the inode
/// open — that downgrade goes through `lease::release`, which bumps the inode
/// version and pushes `WriterClosed` to every registered reader.
#[test]
fn fuse_remote_reader_coexists_with_a_local_dual_open_and_sees_writer_closed() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);

    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot_cluster(mgr_addr, n1_addr, n2_addr, 144, 14401).await;

        // The "other machine": its own FsState, hence its own client identity.
        let mut remote = FsState::new(&mgr_addr.to_string()).await.expect("remote mount");
        dispatch::init_root(&mut remote).await.expect("init");
        let mut local = FsState::new(&mgr_addr.to_string()).await.expect("local mount");
        let ino = 952u64;
        seed_file(&mut remote, b"shared.bin", ino).await;

        // Remote holds the file O_RDONLY for the whole test.
        let _ = dispatch_open(&mut remote, ino, /* O_RDONLY = */ 0)
            .await
            .expect("remote read open");
        let _ = ino_leases::events(&remote.client, &remote.client_id, ino, Duration::ZERO).await; // drain

        // The local mount's writer must be granted anyway: readers never take
        // the writer slot.
        let _ = dispatch_open(&mut local, ino, /* O_RDWR = */ 2)
            .await
            .expect("a remote READER must not block this mount's writer");
        // ...and the local faststart reopen still works on top of that.
        let _ = dispatch_open(&mut local, ino, /* O_RDONLY = */ 0)
            .await
            .expect("local read open alongside the local writer");

        // Local writer closes; a local reader remains, so this is the DOWNGRADE
        // path rather than a full release.
        dispatch_release(&mut local, ino, /* O_RDWR = */ 2)
            .await
            .expect("local release writer");
        assert_eq!(
            local.held_leases.borrow().get(&ino).map(|s| (s.writer_refs, s.mode)),
            Some((0, LEASE_MODE_READ)),
            "downgraded, so the writer slot went back to the manager"
        );

        // The remote reader must learn that the writer closed.
        let events = ino_leases::events(&remote.client, &remote.client_id, ino, Duration::from_secs(5)).await;
        assert!(
            events.iter().any(|e| e.0 == ino),
            "the remote reader must get a close-to-open invalidation for ino {ino}; got {events:?}"
        );

        // And the writer slot is genuinely free: the remote mount can take it
        // while its own read fd and the local read fd are still open.
        let _ = dispatch_open(&mut remote, ino, /* O_WRONLY = */ 1)
            .await
            .expect("remote must be able to take the freed writer slot");
    });
}

async fn dispatch_create(
    state: &mut FsState,
    parent: u64,
    name: &str,
    flags: i32,
) -> anyhow::Result<(autumn_fuse::fuser::FileAttr, u64)> {
    let (tx, rx) = bridge::reply_channel::<(autumn_fuse::fuser::FileAttr, u64)>();
    let req = bridge::FsRequest::Create { by: autumn_fs::meta::Creator::Process,
        parent,
        name: name.into(),
        mode: 0o644,
        flags,
        reply: tx,
    };
    dispatch::handle_request(state, req, None).await;
    rx.recv_timeout(Duration::from_secs(10))
        .map_err(|_| anyhow::anyhow!("reply timeout"))?
}

#[test]
fn fuse_create_acquires_writer_lease() {
    // Regression: `FsRequest::Create` used to
    // bypass the lease layer entirely, so a freshly-created
    // writeable fd had no manager-side lease — a concurrent
    // mount could acquire the writer lease on the same ino.
    // Post-fix: Create runs the same AcquireLease path as Open.
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);

    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot_cluster(mgr_addr, n1_addr, n2_addr, 143, 14301).await;

        let mut mount_a = FsState::new(&mgr_addr.to_string())
            .await
            .expect("mount A");
        let mut mount_b = FsState::new(&mgr_addr.to_string())
            .await
            .expect("mount B");
        dispatch::init_root(&mut mount_a).await.expect("init A");
        dispatch::init_root(&mut mount_b).await.expect("init B");

        // Mount A creates the file. Create with O_WRONLY → WRITE
        // lease. After Create returns, A's held_leases MUST
        // contain the new ino with WRITE mode.
        let (attr, fh) = dispatch_create(&mut mount_a, ROOT_INO, "fresh.bin", /* O_WRONLY */ 1)
            .await
            .expect("A create");
        assert_eq!(fh, attr.ino);
        let ino = attr.ino;
        assert_eq!(
            mount_a.held_leases.borrow().get(&ino).map(|s| s.mode),
            Some(LEASE_MODE_WRITE),
            "Create with O_WRONLY MUST acquire WRITE lease"
        );

        // Mount B tries to open the new file WRITE → the writer slot is A's, so
        // B is served under a read lease and its first byte is refused.
        // (B has to lookup the name first via Open — but our
        // simplified test uses ino directly; manager-side the
        // lease state is what matters.)
        dispatch_open(&mut mount_b, ino, /* O_RDWR = */ 2)
            .await
            .expect("B open WRITE is served under a read lease");
        assert_eq!(
            mount_b.held_leases.borrow().get(&ino).map(|s| s.mode),
            Some(LEASE_MODE_READ),
            "A's Create-acquired writer slot must not be shared"
        );
        let err = dispatch_write(&mut mount_b, ino, 0, b"x")
            .await
            .err()
            .expect("B's write must conflict with A's Create-acquired lease");
        assert!(
            err.to_string().contains("EBUSY"),
            "expected EBUSY, got: {err}"
        );
    });
}

/// The deferred write lease on the TRUNCATE path, GRANTED. Found by review:
/// `ensure_write_lease` re-reads the inode under the lease, and `truncate_held`
/// reaches for that cache unconditionally at its commit point — with the
/// upgrade merely dropping it, this panicked the shard task (and `segmented`
/// and `old_size` were read from a copy the upgrade had declared stale). The
/// refused branch cannot catch any of it: `?` returns before those lines.
#[test]
fn a_deferred_truncate_takes_the_lease_once_the_slot_frees() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);

    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot_cluster(mgr_addr, n1_addr, n2_addr, 144, 14401).await;

        let mut mount_a = FsState::new(&mgr_addr.to_string()).await.expect("mount A");
        let mut mount_b = FsState::new(&mgr_addr.to_string()).await.expect("mount B");
        dispatch::init_root(&mut mount_a).await.expect("init A");
        dispatch::init_root(&mut mount_b).await.expect("init B");

        let ino = 701u64;
        seed_file(&mut mount_a, b"trunc.bin", ino).await;

        // A writes 100 bytes and publishes them.
        dispatch_open(&mut mount_a, ino, /* O_RDWR = */ 2).await.expect("A open");
        dispatch_write(&mut mount_a, ino, 0, &[0xAAu8; 100]).await.expect("A write");
        autumn_fs::write::flush_inode(&mut mount_a, ino, autumn_fs::write::FlushReport::ToApplication)
            .await
            .expect("A fsync");

        // B opens for writing: refused the slot, served under a read lease.
        dispatch_open(&mut mount_b, ino, /* O_RDWR = */ 2).await.expect("B open");
        assert_eq!(
            mount_b.held_leases.borrow().get(&ino).map(|s| (s.mode, s.writer_refs)),
            Some((LEASE_MODE_READ, 1)),
            "B must hold a read lease with a write fd counted on it"
        );

        // A writes 100 MORE bytes and publishes them. B is not a reader the
        // partition pushes to here, so B's cached size stays 100 while the
        // store says 200 — the copy the upgrade exists to replace.
        dispatch_write(&mut mount_a, ino, 100, &[0xBBu8; 100]).await.expect("A write 2");
        autumn_fs::write::flush_inode(&mut mount_a, ino, autumn_fs::write::FlushReport::ToApplication)
            .await
            .expect("A fsync 2");
        assert_eq!(
            mount_b.inodes.get(&ino).map(|is| is.meta.size),
            Some(100),
            "harness: B's cache is supposed to be behind here"
        );

        // A hands the slot back; B's truncate is the first thing that needs it.
        // 150 is between B's stale size and the real one on purpose: read from
        // the stale copy it is a GROW, and the grow sweeps every extent past
        // 100 — A's second 100 bytes — before widening the size over them.
        dispatch_release(&mut mount_a, ino, /* O_RDWR = */ 2).await.expect("A release");
        autumn_fs::write::truncate(&mut mount_b, ino, 150).await.expect("B truncate");
        assert_eq!(
            mount_b.held_leases.borrow().get(&ino).map(|s| s.mode),
            Some(LEASE_MODE_WRITE),
            "the truncate must have taken the writer slot"
        );

        // The size is the truncate's, and A's bytes under it are all there.
        let mut mount_c = FsState::new(&mgr_addr.to_string()).await.expect("mount C");
        let meta = autumn_fs::meta::get_inode(&mut mount_c, ino).await.expect("C getattr");
        assert_eq!(meta.size, 150, "the truncate did not land");
        let got = autumn_fs::read::read(&mut mount_c, ino, 0, 150).await.expect("C read");
        assert_eq!(got.len(), 150, "short read after the truncate");
        assert_eq!(&got[..100], &[0xAAu8; 100], "A's first bytes are gone");
        assert_eq!(&got[100..], &[0xBBu8; 50], "A's bytes past B's stale size were swept away");
    });
}

/// A deferred slot goes READ → WRITE on its first byte with NO intervening
/// close — the granted upgrade itself, which the conflict tests cannot show.
#[test]
fn a_deferred_write_fd_upgrades_in_place_on_its_first_byte() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);

    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot_cluster(mgr_addr, n1_addr, n2_addr, 145, 14501).await;

        let mut mount_a = FsState::new(&mgr_addr.to_string()).await.expect("mount A");
        let mut mount_b = FsState::new(&mgr_addr.to_string()).await.expect("mount B");
        dispatch::init_root(&mut mount_a).await.expect("init A");
        dispatch::init_root(&mut mount_b).await.expect("init B");

        let ino = 702u64;
        seed_file(&mut mount_a, b"upgrade.bin", ino).await;

        dispatch_open(&mut mount_a, ino, /* O_RDWR = */ 2).await.expect("A open");
        dispatch_open(&mut mount_b, ino, /* O_RDWR = */ 2).await.expect("B open");
        let epoch_read = mount_b
            .held_leases
            .borrow()
            .get(&ino)
            .map(|s| s.lease_epoch)
            .expect("B holds a read lease");

        // The fd stays open across the hand-over: no close, no reopen.
        dispatch_release(&mut mount_a, ino, /* O_RDWR = */ 2).await.expect("A release");
        assert_eq!(dispatch_write(&mut mount_b, ino, 0, b"hello").await.expect("B write"), 5);
        let slot = mount_b.held_leases.borrow().get(&ino).cloned().expect("B still holds a lease");
        assert_eq!(slot.mode, LEASE_MODE_WRITE, "the first byte did not upgrade the slot");
        assert_eq!((slot.writer_refs, slot.reader_refs), (1, 0), "the open fd was not kept");
        assert!(slot.lease_epoch >= epoch_read, "the upgrade did not take a fresh epoch");
    });
}
