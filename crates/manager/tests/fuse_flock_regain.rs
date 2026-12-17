//! A lock lease the heartbeat finds lost is asked for again ON THE INODE'S
//! SHARD (`FsRequest::RegainLk`), behind and ahead of that inode's own lock
//! requests. Asked from the heartbeat task instead, an unlock ran inside the
//! ask: it found no lease to give back, removed the entry, and the grant that
//! followed was recorded nowhere — held at the partition until its TTL, with
//! every other mount refused meanwhile.
//!
//! Drives the mount's shards directly; no kernel mount.

mod support;

use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

use autumn_fs::file_lock::{self, Ctx, Kind, Outcome, REGAIN_TEST_HOLD};
use autumn_fs::ino_lease;
use autumn_fs::schema::ROOT_INO;
use autumn_fs::state::FsState;
use autumn_fuse::bridge::{self, FsRequest};
use autumn_fuse::dispatch;
use autumn_fuse::shard::Shards;
use autumn_rpc::client::RpcClient;

use support::*;

const O_RDWR: i32 = 2;

async fn boot(base_id: u16) -> (String, Vec<tempfile::TempDir>) {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let (n1, n2) = (pick_addr(), pick_addr());
    let mut dirs = Vec::new();
    for (addr, id) in [(n1, 1), (n2, 2)] {
        let dir = tempfile::tempdir().expect("node dir");
        start_extent_node(addr, dir.path().to_path_buf(), id);
        dirs.push(dir);
    }
    let mgr = RpcClient::connect(mgr_addr).await.unwrap();
    register_two_nodes(&mgr, n1, n2, base_id).await;
    let (log, row, meta) = create_three_streams(&mgr).await;
    upsert_partition(&mgr, base_id as u64 * 100 + 1, log, row, meta, b"", b"\xff\xff\xff\xff").await;
    start_partition_server(base_id as u64, mgr_addr, pick_addr());
    compio::time::sleep(Duration::from_millis(1500)).await;
    create_namespaces(mgr_addr, &["fs"]).await;
    (mgr_addr.to_string(), dirs)
}

/// The reply, if it comes within 10 s. Polls: it is sent on this thread.
async fn wait<T>(rx: &std::sync::mpsc::Receiver<T>) -> Option<T> {
    let until = Instant::now() + Duration::from_secs(10);
    while Instant::now() < until {
        if let Ok(v) = rx.try_recv() {
            return Some(v);
        }
        compio::time::sleep(Duration::from_millis(5)).await;
    }
    None
}

fn set_lk(shards: &Shards, ino: u64, kind: Option<Kind>) -> std::sync::mpsc::Receiver<anyhow::Result<()>> {
    let (reply, rx) = bridge::reply_channel();
    shards.send(FsRequest::SetLk { ino, owner: 1, kind, deadline: None, wait: Duration::ZERO, reply });
    rx
}

#[test]
fn a_lost_lock_is_asked_for_again_on_its_inode_s_shard() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(272).await;
        autumn_fuse::params().dir_delegation.set(false);
        autumn_fs::params().lease_heartbeat_secs.set(1);
        let mut base = FsState::new(&mgr).await.expect("mount A");
        dispatch::init_root(&mut base).await.expect("init_root");
        dispatch::spawn_lease_background_tasks(&base, None);
        let shards = Shards::spawn(&base, 16, None, Duration::from_secs(30));
        let b = FsState::new(&mgr).await.expect("mount B");

        let (reply, rx) = bridge::reply_channel();
        shards.send(FsRequest::Create {
            by: autumn_fs::meta::Creator::Process,
            parent: ROOT_INO,
            name: "kernel.lock".into(),
            mode: 0o644,
            flags: O_RDWR,
            reply,
        });
        let ino = wait(&rx).await.expect("create reply").expect("create").1;
        wait(&set_lk(&shards, ino, Some(Kind::Shared))).await.expect("lock reply").expect("A locks");

        // The partition forgets the lock, as a reopen forgets a shared one;
        // the next heartbeat finds it gone and the regain stops before its ask.
        REGAIN_TEST_HOLD.store(ino, Relaxed);
        ino_lease::release_lock(&base.client, &base.client_id, ino).await.expect("the partition forgets it");
        let until = Instant::now() + Duration::from_secs(10);
        while file_lock::leased(&base.file_locks).contains(&ino) {
            assert!(Instant::now() < until, "the heartbeat never asked for the lost lock again");
            compio::time::sleep(Duration::from_millis(20)).await;
        }

        // The unlock is the inode's next request: it waits for the regain.
        let unlocked = set_lk(&shards, ino, None);
        compio::time::sleep(Duration::from_secs(1)).await;
        let ran_beside = unlocked.try_recv().is_ok();
        REGAIN_TEST_HOLD.store(0, Relaxed);
        assert!(!ran_beside, "the unlock ran inside the regain's ask");
        wait(&unlocked).await.expect("unlock reply").expect("A unlocks");

        // Nothing of A's is left at the partition.
        let got = file_lock::lock(&Ctx::of(&b), ino, 2, Kind::Exclusive).await.expect("B asks");
        assert!(matches!(got, Outcome::Granted), "A's regain left a lease no entry names: {got:?}");
    });
}
