//! `--write-behind`: a close is answered before its data is durable; each shard
//! writes closed files out in batches (`write::flush_many`), and fsync, a
//! request naming a waiting file, or Destroy writes the batch first.
//!
//! The mount's shards are driven directly (`autumn_fuse::shard::Shards`), no
//! kernel involved; the parameters are process-wide, set once here.

mod support;

use std::time::{Duration, Instant};

use autumn_fs::ino_lease as lease;
use autumn_client::{AutumnError, ClusterClient};
use autumn_rpc::lease_rpc::MODE_WRITE as LEASE_MODE_WRITE;
use autumn_fs::schema::{self, ROOT_INO};
use autumn_fs::state::FsState;
use autumn_fs::key;
use autumn_fuse::bridge::{self, FsRequest};
use autumn_fuse::dispatch;
use autumn_fuse::shard::Shards;
use autumn_rpc::client::RpcClient;

use support::*;

const O_RDWR: i32 = 2;

async fn boot(id: u16) -> (std::net::SocketAddr, Vec<tempfile::TempDir>) {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let mut dirs = Vec::new();
    let (n1, n2) = (pick_addr(), pick_addr());
    for (addr, n) in [(n1, 1), (n2, 2)] {
        let dir = tempfile::tempdir().expect("node dir");
        start_extent_node(addr, dir.path().to_path_buf(), n);
        dirs.push(dir);
    }
    let mgr = RpcClient::connect(mgr_addr).await.unwrap();
    register_two_nodes(&mgr, n1, n2, id).await;
    let (log, row, meta) = create_three_streams(&mgr).await;
    upsert_partition(&mgr, id as u64 * 100 + 1, log, row, meta, b"", b"\xff\xff\xff\xff").await;
    let ps_addr = pick_addr();
    start_partition_server(id as u64, mgr_addr, ps_addr);
    compio::time::sleep(Duration::from_millis(1500)).await;
    let _ = RpcClient::connect(ps_addr).await.unwrap();
    create_namespaces(mgr_addr, &["fs"]).await;
    drop(ClusterClient::connect_raw(&mgr_addr.to_string()).await.expect("connect"));
    (mgr_addr, dirs)
}

async fn mount(mgr_addr: std::net::SocketAddr) -> Shards {
    let p = autumn_fuse::params();
    p.write_behind.set(true);
    // Long enough to look before the batch goes out on its own.
    p.write_behind_delay_ms.set(1000);
    // Write-behind is the path of files in directories not delegated.
    p.dir_delegation.set(false);
    let mut base = FsState::new(&mgr_addr.to_string()).await.expect("FsState::new");
    dispatch::init_root(&mut base).await.expect("init_root");
    base.pipelined_writes = true;
    Shards::spawn(&base, 4, None, Duration::from_secs(30))
}

/// The reply, if it comes within 10 s. Polls: it is sent on this thread.
async fn wait<T>(rx: std::sync::mpsc::Receiver<T>) -> T {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(v) = rx.try_recv() {
            return v;
        }
        assert!(Instant::now() < until, "no reply in 10 s");
        compio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn send<T: Send + 'static>(shards: &Shards, make: impl FnOnce(bridge::Reply<T>) -> FsRequest) -> anyhow::Result<T> {
    let (reply, rx) = bridge::reply_channel();
    shards.send(make(reply));
    wait(rx).await
}

/// Create `name`, write `len` bytes and close it; answered by now.
async fn write_file(shards: &Shards, name: &str, len: usize) -> u64 {
    let ino = send(shards, |reply| FsRequest::Create { by: autumn_fs::meta::Creator::Process, parent: ROOT_INO, name: name.into(), mode: 0o644, flags: O_RDWR, reply })
        .await
        .expect("create")
        .1;
    send(shards, |reply| FsRequest::Write { ino, offset: 0, data: vec![7; len], reply }).await.expect("write");
    send(shards, |reply| FsRequest::Flush { ino, reply }).await.expect("flush");
    send(shards, |reply| FsRequest::Release { ino, flags: O_RDWR, flush: true, reply }).await.expect("release");
    ino
}

/// The stored size of `ino`.
async fn stored_size(probe: &mut FsState, ino: u64) -> u64 {
    let raw = probe.kv_get(&key::inode_key(ino)).await.expect("inode");
    schema::decode_inode_meta(&raw).expect("decode").size
}

#[test]
fn closes_answer_first_and_the_batch_lands_after() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot(205).await;
        let shards = mount(mgr_addr).await;
        let mut probe = FsState::new(&mgr_addr.to_string()).await.expect("probe");

        // Half under 64 KiB (one MSG_BATCH_PUT frame for several files), half over
        // (each its own put).
        let size = |i: usize| if i % 2 == 0 { 3_000 + i * 100 } else { 70_000 + i * 1000 };
        let inos: Vec<u64> = {
            let mut v = Vec::new();
            for i in 0..8 {
                v.push(write_file(&shards, &format!("f{i}"), size(i)).await);
            }
            v
        };
        let waiting = stored_size(&mut probe, inos[0]).await;
        assert_eq!(waiting, 0, "the close waited for its data");

        let until = Instant::now() + Duration::from_secs(10);
        for (i, ino) in inos.iter().enumerate() {
            while stored_size(&mut probe, *ino).await != size(i) as u64 {
                assert!(Instant::now() < until, "file {i} was never written out");
                compio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        // The data is there, not only the size.
        for (i, ino) in inos.iter().enumerate() {
            let raw = probe.kv_get(&key::inode_key(*ino)).await.expect("inode");
            let stripe = schema::decode_inode_meta(&raw).expect("decode").stripe.expect("a new file is striped");
            let data = probe.kv_get(&stripe.key(*ino, 0)).await.expect("extent");
            assert_eq!(data, vec![7; size(i)], "file {i}'s data");
        }

        // fsync waits for durability, the close before it notwithstanding.
        let ino = send(&shards, |reply| FsRequest::Create { by: autumn_fs::meta::Creator::Process, parent: ROOT_INO, name: "synced".into(), mode: 0o644, flags: O_RDWR, reply })
            .await
            .expect("create")
            .1;
        send(&shards, |reply| FsRequest::Write { ino, offset: 0, data: vec![9; 5000], reply }).await.expect("write");
        send(&shards, |reply| FsRequest::Flush { ino, reply }).await.expect("flush");
        assert_eq!(stored_size(&mut probe, ino).await, 0);
        send(&shards, |reply| FsRequest::Fsync { ino, datasync: false, reply }).await.expect("fsync");
        assert_eq!(stored_size(&mut probe, ino).await, 5000, "fsync answered before the data was durable");
        send(&shards, |reply| FsRequest::Release { ino, flags: O_RDWR, flush: true, reply }).await.expect("release");

        // Destroy writes what waits, its RELEASE included: the write lease goes.
        let last = write_file(&shards, "last", 3000).await;
        shards.send(FsRequest::Destroy);
        shards.join().await;
        assert_eq!(stored_size(&mut probe, last).await, 3000, "Destroy left a closed file unwritten");
        let other = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("connect");
        let id = lease::LeaseHolder::new(autumn_rpc::lease_rpc::CLIENT_KIND_FUSE, "other");
        let got = lease::acquire(&other, &id, last, LEASE_MODE_WRITE).await.expect("acquire");
        assert!(matches!(got, lease::AcquireResult::Granted(_)), "Destroy left the waiting RELEASE unrun: {got:?}");
    });
}

#[test]
fn each_file_in_a_batch_is_fenced_on_its_own_lease() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot(206).await;
        let client = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("connect");
        let (x, y) = (900_001u64, 900_002u64);
        // X's writer slot is someone else's epoch now; Y's is the batch's.
        let holder = lease::LeaseHolder::new(autumn_rpc::lease_rpc::CLIENT_KIND_TOOL, "writer");
        let epoch = |r| match r {
            lease::AcquireResult::Granted(g) => g.version,
            other => panic!("writer slot: {other:?}"),
        };
        let vx = epoch(lease::acquire(&client, &holder, x, LEASE_MODE_WRITE).await.expect("acquire x"));
        let vy = epoch(lease::acquire(&client, &holder, y, LEASE_MODE_WRITE).await.expect("acquire y"));
        let items: Vec<(&[u8], bytes::Bytes)> =
            vec![(b"x-late", bytes::Bytes::from_static(b"old")), (b"y", bytes::Bytes::from_static(b"fine"))];
        let leases = [lease::write_lease(x, vx + 1), lease::write_lease(y, vy)];
        let r = client.put_many_leased(&items, &leases).await;
        assert!(matches!(r[0], Err(AutumnError::Fenced(_))), "the stale writer's item landed: {:?}", r[0]);
        assert!(r[1].is_ok(), "the other file's item was refused: {:?}", r[1]);
        assert_eq!(client.get(b"x-late").await.expect("get"), None);
        assert_eq!(client.get(b"y").await.expect("get"), Some(b"fine".to_vec()));
    });
}
