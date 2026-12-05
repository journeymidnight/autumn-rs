//! `--dir-delegation`, the read side (`autumn_fuse::deleg`): a directory the
//! mount changes three times within a second is delegated, its names read
//! once; LOOKUP and READDIR are answered from them, the mount's own changes
//! keep them right, and another client changing the directory recalls it.
//!
//! The mount's shards are driven directly (`autumn_fuse::shard::Shards`), no
//! kernel involved, with the lease tasks running so recalls arrive.

mod support;

use std::cell::OnceCell;
use std::ffi::OsStr;
use std::rc::Rc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

use autumn_client::ClusterClient;
use autumn_client::WriteOptions;
use autumn_fs::schema::{self, DirentValue, IntentInode, IntentName, IntentRecord, ROOT_INO, DT_REG};
use autumn_fs::state::FsState;
use autumn_fs::{dir, ino_lease, key, meta};
use autumn_fuse::bridge::{self, FsRequest};
use autumn_fuse::deleg::{Delegations, LOCAL_ANSWERS};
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

struct Mount {
    shards: Shards,
    client: Rc<ClusterClient>,
    id: Rc<autumn_client::lease::LeaseHolder>,
}

/// A mount with delegation on and its lease tasks telling the delegations
/// of recalls.
async fn mount(mgr_addr: std::net::SocketAddr) -> Mount {
    autumn_fuse::params().dir_delegation.set(true);
    let mut base = FsState::new(&mgr_addr.to_string()).await.expect("FsState::new");
    dispatch::init_root(&mut base).await.expect("init_root");
    let slot: Rc<OnceCell<Rc<Delegations>>> = Rc::default();
    let to = slot.clone();
    let inv: autumn_fs::lease_tasks::InodeInvalidator = Rc::new(move |ino| {
        if let Some(d) = to.get() {
            d.lease_event(ino);
        }
    });
    dispatch::spawn_lease_background_tasks(&base, Some(inv));
    let shards = Shards::spawn(&base, 4, None, Duration::from_secs(30));
    assert!(slot.set(shards.delegations()).is_ok());
    Mount { shards, client: base.client.clone(), id: base.client_id.clone() }
}

async fn wait<T>(rx: std::sync::mpsc::Receiver<T>) -> T {
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(v) = rx.try_recv() {
            return v;
        }
        assert!(Instant::now() < until, "no reply in 20 s");
        compio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn send<T: Send + 'static>(m: &Mount, make: impl FnOnce(bridge::Reply<T>) -> FsRequest) -> anyhow::Result<T> {
    let (reply, rx) = bridge::reply_channel();
    m.shards.send(make(reply));
    wait(rx).await
}

async fn mkdir(m: &Mount, parent: u64, name: &str) -> u64 {
    send(m, |reply| FsRequest::Mkdir { parent, name: name.into(), mode: 0o755, reply }).await.expect("mkdir").ino
}

async fn create(m: &Mount, parent: u64, name: &str) -> u64 {
    let ino = send(m, |reply| FsRequest::Create { parent, name: name.into(), mode: 0o644, flags: O_RDWR, reply }).await.expect("create").1;
    send(m, |reply| FsRequest::Release { ino, flags: O_RDWR, flush: true, reply }).await.expect("release");
    ino
}

async fn lookup(m: &Mount, parent: u64, name: &str) -> Option<u64> {
    match send(m, |reply| FsRequest::Lookup { parent, name: name.into(), reply }).await {
        Ok((_, ino)) => Some(ino),
        Err(e) if e.to_string().contains("ENOENT") => None,
        Err(e) => panic!("lookup {name}: {e:#}"),
    }
}

/// The names READDIR lists, `.` and `..` left out.
async fn listed(m: &Mount, dir: u64) -> Vec<String> {
    let mut names = Vec::new();
    let mut offset = 0;
    loop {
        let page = send(m, |reply| FsRequest::Readdir { ino: dir, offset, reply }).await.expect("readdir");
        let Some(last) = page.last() else { break };
        offset = last.offset;
        names.extend(page.iter().map(|e| e.name.to_string_lossy().into_owned()).filter(|n| n != "." && n != ".."));
    }
    names
}

/// The names stored under `dir`, read by another client.
async fn stored(probe: &mut FsState, dir: u64) -> Vec<String> {
    let all = dir::all_children(probe, dir, 1 << 20).await.unwrap().unwrap();
    all.into_iter().map(|c| String::from_utf8(c.name).unwrap()).collect()
}

/// Waits (up to 3 s) for `d`'s delegation: it is asked for once the other
/// shards ran what they had, after the change that asked for it.
async fn until_held(m: &Mount, d: u64) {
    let until = Instant::now() + Duration::from_secs(3);
    while !m.shards.delegations().held(d) {
        assert!(Instant::now() < until, "{d} not delegated after three changes");
        compio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// `d` made and changed three times, so the mount holds its delegation.
async fn delegated_dir(m: &Mount, name: &str) -> u64 {
    let d = mkdir(m, ROOT_INO, name).await;
    for f in ["a", "b", "c"] {
        create(m, d, f).await;
    }
    until_held(m, d).await;
    d
}

/// Lookups and listings come from the set, and the mount's own changes
/// (create, unlink, rename, mkdir, rmdir) keep it equal to what is stored,
/// an unlink finished on another shard (the inode's owner) included.
#[test]
fn a_directory_changed_often_is_answered_locally() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(240).await;
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = mkdir(&m, ROOT_INO, "d").await;
        // Made before the delegation, by whatever shards their names went to,
        // two at a time so they do not ask for it.
        let mut early = Vec::new();
        for pair in [["p0", "p1"], ["p2", "p3"]] {
            for n in pair {
                early.push((n, create(&m, d, n).await));
            }
            compio::time::sleep(Duration::from_millis(1100)).await;
        }
        assert!(!m.shards.delegations().held(d));
        for f in ["a", "b", "c"] {
            create(&m, d, f).await;
        }
        until_held(&m, d).await;
        let own = autumn_fs::state::ino_shard(d, 4);
        let (victim, _) = *early.iter().find(|(_, ino)| autumn_fs::state::ino_shard(*ino, 4) != own).expect("a file another shard owns");
        let before = LOCAL_ANSWERS.load(Relaxed);
        assert_eq!(lookup(&m, d, "nope").await, None);
        assert!(lookup(&m, d, "a").await.is_some());
        assert_eq!(LOCAL_ANSWERS.load(Relaxed), before + 2, "lookups went to the partition");
        create(&m, d, "e").await;
        send(&m, |reply| FsRequest::Unlink { parent: d, name: victim.into(), reply }).await.expect("unlink");
        send(&m, |reply| FsRequest::Unlink { parent: d, name: "a".into(), reply }).await.expect("unlink");
        send(&m, |reply| FsRequest::Rename { old_parent: d, old_name: "b".into(), new_parent: d, new_name: "b2".into(), reply })
            .await
            .expect("rename");
        let sub = mkdir(&m, d, "sub").await;
        mkdir(&m, d, "gone").await;
        send(&m, |reply| FsRequest::Rmdir { parent: d, name: "gone".into(), reply }).await.expect("rmdir");
        let mut want = stored(&mut probe, d).await;
        want.sort();
        assert!(!want.iter().any(|n| n == victim || n == "a" || n == "b" || n == "gone"), "{want:?}");
        assert_eq!(listed(&m, d).await, want, "the set left what is stored");
        assert_eq!(lookup(&m, d, "sub").await, Some(sub));
        assert_eq!(lookup(&m, d, victim).await, None);
        assert!(m.shards.delegations().held(d));
    });
}

/// Another client's change recalls the delegation: the mount gives it back
/// at once (not after the 5 s grace) and then sees the other client's name.
#[test]
fn another_client_recalls_the_delegation() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(241).await;
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        let mut b = FsState::new(&mgr.to_string()).await.unwrap();
        let t = Instant::now();
        dir::create(&mut b, d, OsStr::new("theirs"), 0o644).await.expect("the other client's create");
        assert!(t.elapsed() < Duration::from_secs(3), "the recall took {:?}", t.elapsed());
        assert!(lookup(&m, d, "theirs").await.is_some(), "the mount missed the other client's name");
        assert!(!m.shards.delegations().held(d));
    });
}

/// Intent records found when the delegation is asked for are settled first.
#[test]
fn records_are_settled_before_the_delegation() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(242).await;
        let m = mount(mgr).await;
        let d = mkdir(&m, ROOT_INO, "d").await;
        create(&m, d, "a").await;
        create(&m, d, "b").await;
        // A delegation's batch cut off: a file whose name never landed.
        let mut b = FsState::new(&mgr.to_string()).await.unwrap();
        let f = meta::alloc_inode(&mut b).await.unwrap();
        meta::put_new_inode(&mut b, f, &meta::new_file_meta(0o644, 0, 0)).await.unwrap();
        let r = IntentRecord {
            names: vec![IntentName { name: b"p".to_vec(), before: None, after: Some(DirentValue { child_inode: f, file_type: DT_REG }) }],
            new_inodes: vec![IntentInode { ino: f, is_dir: false }],
            links: vec![],
        };
        b.client.put(&key::intent_key(d, 1), schema::encode_intent(&r), WriteOptions::default()).await.unwrap();
        create(&m, d, "c").await;
        until_held(&m, d).await;
        assert_eq!(lookup(&m, d, "p").await, Some(f), "the record was not settled into the set");
        let p = key::intent_prefix(d);
        assert!(b.kv_range_keys(&p, &p, 1).await.unwrap().is_empty());
    });
}

/// A delegation the partition dropped behind the mount's back: the next
/// change goes out under a new DIR_MUTATE, the set is dropped, and another
/// client's names show.
#[test]
fn a_delegation_lost_under_a_write_is_dropped() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(243).await;
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        ino_lease::release(&m.client, &m.id, d).await.expect("drop it at the partition");
        create(&m, d, "after").await;
        let mut b = FsState::new(&mgr.to_string()).await.unwrap();
        dir::create(&mut b, d, OsStr::new("theirs"), 0o644).await.unwrap();
        assert!(lookup(&m, d, "theirs").await.is_some(), "answered from a set the delegation no longer covers");
        assert!(lookup(&m, d, "after").await.is_some());
    });
}

/// A move out of a delegated directory gives the delegation up (its set
/// lives on its own shard).
#[test]
fn a_move_out_gives_the_delegation_up() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(244).await;
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        let e = mkdir(&m, ROOT_INO, "e").await;
        send(&m, |reply| FsRequest::Rename { old_parent: d, old_name: "c".into(), new_parent: e, new_name: "c".into(), reply })
            .await
            .expect("rename");
        assert!(!m.shards.delegations().held(d));
        assert_eq!(lookup(&m, d, "c").await, None);
        assert!(lookup(&m, e, "c").await.is_some());
    });
}

/// Two directories of different shards delegated at once: neither shard
/// waits for the other (the barriers run off the shards).
#[test]
fn two_shards_delegate_at_once() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(245).await;
        let m = mount(mgr).await;
        let d1 = mkdir(&m, ROOT_INO, "d1").await;
        let mut d2 = mkdir(&m, ROOT_INO, "d2").await;
        let mut k = 0;
        while autumn_fs::state::ino_shard(d2, 4) == autumn_fs::state::ino_shard(d1, 4) {
            k += 1;
            d2 = mkdir(&m, ROOT_INO, &format!("d2_{k}")).await;
        }
        // Three creates in each, all sent before any is answered.
        let mut waits = Vec::new();
        for f in ["a", "b", "c"] {
            for d in [d1, d2] {
                let (reply, rx) = bridge::reply_channel();
                m.shards.send(FsRequest::Create { parent: d, name: f.into(), mode: 0o644, flags: O_RDWR, reply });
                waits.push(rx);
            }
        }
        let t = Instant::now();
        for rx in waits {
            wait(rx).await.expect("create");
        }
        assert!(t.elapsed() < Duration::from_secs(5), "the creates took {:?}", t.elapsed());
        until_held(&m, d1).await;
        until_held(&m, d2).await;
    });
}

/// A name this mount made while the delegation was asked for, removed by
/// another client before the grant: the names read after the grant have
/// it gone, and nothing logged before the grant brings it back.
#[test]
fn a_change_before_the_grant_is_read_not_replayed() {
    use autumn_fuse::deleg::DELEGATE_TEST_HOLD;
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(246).await;
        let m = mount(mgr).await;
        let d = mkdir(&m, ROOT_INO, "d").await;
        DELEGATE_TEST_HOLD.store(1, Relaxed);
        create(&m, d, "a").await;
        create(&m, d, "b").await;
        // Its close would queue behind the held delegation on the same shard.
        let c = send(&m, |reply| FsRequest::Create { parent: d, name: "c".into(), mode: 0o644, flags: O_RDWR, reply }).await.expect("create").1;
        let until = Instant::now() + Duration::from_secs(5);
        while DELEGATE_TEST_HOLD.load(Relaxed) != 2 {
            assert!(Instant::now() < until, "the delegation never reached the hold");
            compio::time::sleep(Duration::from_millis(5)).await;
        }
        let mut b = FsState::new(&mgr.to_string()).await.unwrap();
        dir::unlink(&mut b, d, OsStr::new("c")).await.expect("the other client's unlink");
        // Done with `d`: its DIR_MUTATE would refuse the delegation.
        autumn_fs::dir_lease::give_back_all(&b).await;
        DELEGATE_TEST_HOLD.store(0, Relaxed);
        send(&m, |reply| FsRequest::Release { ino: c, flags: O_RDWR, flush: true, reply }).await.expect("release");
        until_held(&m, d).await;
        assert_eq!(lookup(&m, d, "c").await, None, "a name another client removed came back");
        assert!(lookup(&m, d, "a").await.is_some());
    });
}

/// An unlink that removed the name and then failed (the inode already gone,
/// a dangling name): the set does not keep the name.
#[test]
fn a_change_failing_after_its_write_drops_the_set() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(247).await;
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        let x = create(&m, d, "x").await;
        let mut b = FsState::new(&mgr.to_string()).await.unwrap();
        b.client.delete(&key::inode_key(x), WriteOptions::default()).await.unwrap();
        let r = send(&m, |reply| FsRequest::Unlink { parent: d, name: "x".into(), reply }).await;
        assert!(r.is_err(), "the unlink of a dangling name answered {r:?}");
        assert!(b.kv_get_opt(&key::dirent_key(d, b"x")).await.unwrap().is_none(), "the name was not removed");
        assert_eq!(lookup(&m, d, "x").await, None, "the set kept a removed name");
    });
}
