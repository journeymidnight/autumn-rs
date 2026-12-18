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
    mount_syncing(mgr_addr, Duration::from_secs(30)).await
}

/// `mount`, its periodic sync every `sync_every`.
async fn mount_syncing(mgr_addr: std::net::SocketAddr, sync_every: Duration) -> Mount {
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
    let shards = Shards::spawn(&base, 4, None, sync_every);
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
    send(m, |reply| FsRequest::Mkdir { by: autumn_fs::meta::Creator::Process, parent, name: name.into(), mode: 0o755, reply }).await.expect("mkdir").ino
}

async fn create(m: &Mount, parent: u64, name: &str) -> u64 {
    let ino = send(m, |reply| FsRequest::Create { by: autumn_fs::meta::Creator::Process, parent, name: name.into(), mode: 0o644, flags: O_RDWR, reply }).await.expect("create").1;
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

/// `d`'s pending batch written: asked for, then a request queued behind it
/// answered (both on `d`'s shard).
async fn written(m: &Mount, d: u64) {
    m.shards.send(FsRequest::DelegCommit { dir: d, wait: true });
    let (reply, rx) = bridge::reply_channel();
    m.shards.send(FsRequest::Readdir { ino: d, offset: 0, reply });
    wait(rx).await.expect("readdir");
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
    // Its three files stored (made locally once the root is delegated too).
    written(m, d).await;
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
        // A change written the stored way (a create or a mkdir is answered
        // locally and finds out only when its batch is refused).
        send(&m, |reply| FsRequest::Symlink { by: autumn_fs::meta::Creator::Process, parent: d, name: "after".into(), target: b"t".to_vec(), reply }).await.expect("symlink");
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
                m.shards.send(FsRequest::Create { by: autumn_fs::meta::Creator::Process, parent: d, name: f.into(), mode: 0o644, flags: O_RDWR, reply });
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
        let c = send(&m, |reply| FsRequest::Create { by: autumn_fs::meta::Creator::Process, parent: d, name: "c".into(), mode: 0o644, flags: O_RDWR, reply }).await.expect("create").1;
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

/// A local unlink of a name whose inode is already gone (dangling): the
/// name goes with its batch, from the store and the set.
#[test]
fn a_dangling_name_is_unlinked_by_its_batch() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(247).await;
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        let x = create(&m, d, "x").await;
        written(&m, d).await;
        let mut b = FsState::new(&mgr.to_string()).await.unwrap();
        b.client.delete(&key::inode_key(x), WriteOptions::default()).await.unwrap();
        send(&m, |reply| FsRequest::Unlink { parent: d, name: "x".into(), reply }).await.expect("unlink");
        written(&m, d).await;
        assert!(b.kv_get_opt(&key::dirent_key(d, b"x")).await.unwrap().is_none(), "the name was not removed");
        assert_eq!(lookup(&m, d, "x").await, None);
    });
}

// ── Local changes and their batches (`autumn_fuse::local`) ──

async fn write(m: &Mount, ino: u64, offset: i64, data: Vec<u8>) {
    send(m, |reply| FsRequest::Write { ino, offset, data, reply }).await.expect("write");
}

async fn close(m: &Mount, ino: u64) {
    send(m, |reply| FsRequest::Release { ino, flags: O_RDWR, flush: true, reply }).await.expect("release");
}

async fn open_file(m: &Mount, parent: u64, name: &str) -> u64 {
    send(m, |reply| FsRequest::Create { by: autumn_fs::meta::Creator::Process, parent, name: name.into(), mode: 0o644, flags: O_RDWR, reply }).await.expect("create").1
}

/// The stored inode, if any.
async fn stored_inode(probe: &mut FsState, ino: u64) -> Option<schema::InodeMeta> {
    probe.kv_get_opt(&key::inode_key(ino)).await.unwrap().map(|b| schema::decode_inode_meta(&b).unwrap())
}

/// The stored first unit of a file.
async fn first_unit(probe: &mut FsState, ino: u64) -> Vec<u8> {
    let m = stored_inode(probe, ino).await.expect("inode");
    probe.kv_get_opt(&m.stripe.expect("striped").key(ino, 0)).await.unwrap().unwrap_or_default()
}

async fn gone_soon(probe: &mut FsState, ino: u64) -> bool {
    let until = Instant::now() + Duration::from_secs(10);
    while stored_inode(probe, ino).await.is_some() {
        if Instant::now() > until {
            return false;
        }
        compio::time::sleep(Duration::from_millis(50)).await;
    }
    true
}

/// Files made, written, chmodded and closed in a delegated directory are
/// answered locally and stored together by one batch.
#[test]
fn local_files_are_written_together() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(248).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let batches = autumn_fuse::local::BATCHES.load(Relaxed);
        let mut files = Vec::new();
        for i in 0..20u8 {
            let ino = open_file(&m, d, &format!("f{i}")).await;
            write(&m, ino, 0, vec![i; 1000 + i as usize]).await;
            send(&m, |reply| FsRequest::SetAttr { ino, mode: Some(0o600), uid: None, gid: None, size: None, atime: None, mtime: None, reply })
                .await
                .expect("chmod");
            close(&m, ino).await;
            files.push(ino);
        }
        assert!(stored_inode(&mut probe, files[0]).await.is_none(), "written before its batch");
        assert!(!stored(&mut probe, d).await.iter().any(|n| n.starts_with('f')));
        assert_eq!(lookup(&m, d, "f3").await, Some(files[3]));
        let attr = send(&m, |reply| FsRequest::GetAttr { ino: files[3], reply }).await.expect("getattr");
        assert_eq!(attr.size, 1003);
        written(&m, d).await;
        assert_eq!(autumn_fuse::local::BATCHES.load(Relaxed) - batches, 1, "not one batch");
        for (i, ino) in files.iter().enumerate() {
            let meta = stored_inode(&mut probe, *ino).await.expect("stored");
            assert_eq!(meta.size, 1000 + i as u64);
            assert_eq!(meta.mode & 0o777, 0o600);
            assert_eq!(first_unit(&mut probe, *ino).await, vec![i as u8; 1000 + i]);
        }
        assert_eq!(stored(&mut probe, d).await.iter().filter(|n| n.starts_with('f')).count(), 20);
    });
}

/// A rename, a rename over a file, and an unlink are written with the batch;
/// the inodes that lost their only name are reclaimed.
#[test]
fn unlinks_and_renames_are_written_with_the_batch() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(249).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let (ia, ib, ic) = (lookup(&m, d, "a").await.unwrap(), lookup(&m, d, "b").await.unwrap(), lookup(&m, d, "c").await.unwrap());
        let n = open_file(&m, d, "n").await;
        write(&m, n, 0, b"new".to_vec()).await;
        close(&m, n).await;
        let mv = |o: &str, w: &str| {
            let (o, w) = (o.to_string(), w.to_string());
            move |reply| FsRequest::Rename { old_parent: d, old_name: o.into(), new_parent: d, new_name: w.into(), reply }
        };
        send(&m, mv("a", "a2")).await.expect("rename");
        send(&m, mv("n", "b")).await.expect("rename over b");
        send(&m, |reply| FsRequest::Unlink { parent: d, name: "c".into(), reply }).await.expect("unlink");
        written(&m, d).await;
        assert_eq!(named(&mut probe, d, "a2").await, Some(ia));
        assert_eq!(named(&mut probe, d, "b").await, Some(n));
        assert_eq!(named(&mut probe, d, "a").await, None);
        assert_eq!(named(&mut probe, d, "c").await, None);
        assert_eq!(named(&mut probe, d, "n").await, None);
        assert_eq!(first_unit(&mut probe, n).await, b"new");
        assert!(gone_soon(&mut probe, ib).await, "the replaced file was not reclaimed");
        assert!(gone_soon(&mut probe, ic).await, "the unlinked file was not reclaimed");
        assert!(p_empty(&mut probe, d).await);
    });
}

/// A delegated directory under the root whose name hashes to another shard
/// than its own, so its rmdir runs elsewhere; its name.
async fn delegated_dir_off_shard(m: &Mount, prefix: &str) -> (u64, String) {
    for i in 0..16 {
        let name = format!("{prefix}{i}");
        let d = delegated_dir(m, &name).await;
        // The rmdir runs on the root's shard once the root is delegated too.
        let rmdir_on = match m.shards.delegations().is_on(ROOT_INO) {
            true => ROOT_INO % 4,
            false => autumn_fuse::shard::name_shard(ROOT_INO, OsStr::new(&name), 4),
        };
        if d % 4 != rmdir_on {
            return (d, name);
        }
    }
    panic!("no name on another shard");
}

async fn named(probe: &mut FsState, d: u64, name: &str) -> Option<u64> {
    let v = probe.kv_get_opt(&key::dirent_key(d, name.as_bytes())).await.unwrap()?;
    Some(schema::decode_dirent(&v).unwrap().child_inode)
}

async fn p_empty(probe: &mut FsState, d: u64) -> bool {
    let p = key::intent_prefix(d);
    probe.kv_range_keys(&p, &p, 1).await.unwrap().is_empty()
}

/// A recall writes what waits before giving the delegation back: the other
/// client finds the mount's names.
#[test]
fn a_recall_writes_the_batch_first() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(250).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        let f = open_file(&m, d, "mine").await;
        write(&m, f, 0, b"data".to_vec()).await;
        close(&m, f).await;
        let mut b = FsState::new(&mgr.to_string()).await.unwrap();
        dir::create(&mut b, d, OsStr::new("theirs"), 0o644).await.expect("the other client's create");
        let names = stored(&mut b, d).await;
        assert!(names.iter().any(|n| n == "mine") && names.iter().any(|n| n == "theirs"), "{names:?}");
        assert_eq!(first_unit(&mut b, f).await, b"data");
    });
}

/// A file still open when its batch is written goes on as any other file:
/// later writes land too.
#[test]
fn a_file_open_across_its_batch_goes_on() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(251).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let f = open_file(&m, d, "open").await;
        write(&m, f, 0, vec![b'a'; 100]).await;
        written(&m, d).await;
        write(&m, f, 100, vec![b'b'; 100]).await;
        send(&m, |reply| FsRequest::Flush { ino: f, reply }).await.expect("flush");
        close(&m, f).await;
        assert_eq!(stored_inode(&mut probe, f).await.expect("stored").size, 200);
        let mut want = vec![b'a'; 100];
        want.extend(vec![b'b'; 100]);
        assert_eq!(first_unit(&mut probe, f).await, want);
    });
}

/// A batch cut off: the next client to change the directory settles it.
/// After its inodes, the names are finished (their inodes and data are
/// there); after its data units or its record alone, the names are dropped
/// (a file of 64 KiB or more has its units sent apart from its inode, so an
/// inode is written only after them).
#[test]
fn a_batch_cut_off_is_settled_by_the_next_client() {
    use autumn_fs::batch::BATCH_TEST_STOP;
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(252).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut b = FsState::new(&mgr.to_string()).await.unwrap();
        for (stop, kept) in [(2u8, true), (3, false), (1, false)] {
            let d = delegated_dir(&m, &format!("d{stop}")).await;
            let name = format!("stopped_{stop}");
            let data: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8 ^ stop).collect();
            let f = open_file(&m, d, &name).await;
            write(&m, f, 0, data.clone()).await;
            close(&m, f).await;
            BATCH_TEST_STOP.store(stop, Relaxed);
            written(&m, d).await;
            BATCH_TEST_STOP.store(0, Relaxed);
            assert!(!m.shards.delegations().held(d), "a failed batch kept the delegation");
            dir::create(&mut b, d, OsStr::new("theirs"), 0o644).await.expect("the other client's create");
            assert!(p_empty(&mut b, d).await, "the record was not settled");
            let names = stored(&mut b, d).await;
            assert_eq!(names.iter().any(|n| *n == name), kept, "{name}: {names:?}");
            if kept {
                assert_eq!(first_unit(&mut b, f).await, data);
            } else {
                assert!(stored_inode(&mut b, f).await.is_none(), "{name}: an inode no name holds");
            }
            autumn_fs::dir_lease::give_back_all(&b).await;
        }
    });
}

/// A link into a delegated directory waits for the batch written on the
/// directory's shard: a name made there and not written yet is taken.
#[test]
fn a_link_into_a_delegated_directory_sees_its_names_not_written_yet() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(253).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let x = open_file(&m, d, "x").await;
        write(&m, x, 0, b"mine".to_vec()).await;
        close(&m, x).await;
        let g = create(&m, ROOT_INO, "g").await;
        let linked = send(&m, |reply| FsRequest::Link { ino: g, parent: d, name: "x".into(), reply }).await;
        assert!(linked.as_ref().is_err_and(|e| e.to_string().contains("EEXIST")), "{:?}", linked.map(|a| a.ino));
        assert_eq!(named(&mut probe, d, "x").await, Some(x));
        assert_eq!(first_unit(&mut probe, x).await, b"mine");
    });
}

/// `rm -r` of a delegated directory: its names, removed locally, are
/// written before the rmdir checks it is empty. A name made there and not
/// written yet keeps it from going.
#[test]
fn a_directory_emptied_locally_is_removed() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(254).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let (c, cname) = delegated_dir_off_shard(&m, "c").await;
        for f in ["a", "b", "c"] {
            send(&m, |reply| FsRequest::Unlink { parent: c, name: f.into(), reply }).await.expect("unlink");
        }
        send(&m, |reply| FsRequest::Rmdir { parent: ROOT_INO, name: cname.clone().into(), reply }).await.expect("rmdir of an emptied directory");
        assert_eq!(named(&mut probe, ROOT_INO, &cname).await, None);
        let e = delegated_dir(&m, "e").await;
        let z = open_file(&m, e, "z").await;
        close(&m, z).await;
        for f in ["a", "b", "c"] {
            send(&m, |reply| FsRequest::Unlink { parent: e, name: f.into(), reply }).await.expect("unlink");
        }
        let r = send(&m, |reply| FsRequest::Rmdir { parent: ROOT_INO, name: "e".into(), reply }).await;
        assert!(r.as_ref().is_err_and(|e| e.to_string().contains("ENOTEMPTY")), "{r:?}");
        assert_eq!(named(&mut probe, e, "z").await, Some(z));
    });
}

/// A new file truncated past what waits in memory is written first and
/// grown in the store.
#[test]
fn a_new_file_grown_past_the_memory_cap_goes_to_the_store() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(255).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let f = open_file(&m, d, "big").await;
        let size = 100u64 << 20;
        let attr = send(&m, |reply| FsRequest::SetAttr { ino: f, mode: None, uid: None, gid: None, size: Some(size), atime: None, mtime: None, reply })
            .await
            .expect("truncate up");
        assert_eq!(attr.size, size);
        assert_eq!(stored_inode(&mut probe, f).await.expect("written").size, size);
        close(&m, f).await;
    });
}

/// The request that asked for the batch is also the one that finds the
/// file lost. `on_file`'s arms that write the batch first hand the request
/// back, and for a name the directory's own shard owns there is no shard
/// behind it whose entry would answer EIO: it falls through to the stored
/// path, where the inode the refused batch never wrote is simply absent.
#[test]
fn the_setattr_that_loses_the_file_reports_it_on_the_directorys_own_shard() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(288).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        // Its inode is the directory's shard's, so nothing forwards it.
        let name = (0..64).map(|i| format!("f{i}")).find(|n| autumn_fuse::shard::name_shard(d, OsStr::new(n), 4) == d % 4).expect("a name on the directory's shard");
        let f = open_file(&m, d, &name).await;
        write(&m, f, 0, b"lost".to_vec()).await;
        assert_eq!(autumn_fs::state::ino_shard(f, 4), d % 4, "another shard answers for it");
        // Every write of the batch this SETATTR asks for is refused, so the
        // wait inside it is what loses the file.
        ino_lease::release(&m.client, &m.id, d).await.expect("drop it at the partition");
        // Else the heartbeat gave it up first and the entry check answers,
        // which passes without the fix.
        assert!(m.shards.delegations().held(d), "it was given up before the SETATTR");
        let r = send(&m, |reply| FsRequest::SetAttr { ino: f, mode: None, uid: None, gid: None, size: Some(100 << 20), atime: None, mtime: None, reply }).await;
        assert!(r.as_ref().is_err_and(|e| e.to_string().contains("EIO")), "{:?}", r.map(|a| a.size));
        close(&m, f).await;
    });
}

/// A directory's fsync writes its batch.
#[test]
fn fsyncdir_writes_the_batch() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(256).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let f = open_file(&m, d, "f").await;
        close(&m, f).await;
        send(&m, |reply| FsRequest::Rename { old_parent: d, old_name: "a".into(), new_parent: d, new_name: "a2".into(), reply }).await.expect("rename");
        assert_eq!(named(&mut probe, d, "f").await, None);
        send(&m, |reply| FsRequest::FsyncDir { ino: d, reply }).await.expect("fsyncdir");
        assert_eq!(named(&mut probe, d, "f").await, Some(f));
        assert!(named(&mut probe, d, "a2").await.is_some());
    });
}

/// A file open to write and to read across its batch counts each fd in its
/// role: once both are closed another client can write it.
#[test]
fn a_reader_open_across_the_batch_lets_the_file_go() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(257).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        let f = open_file(&m, d, "f").await;
        send(&m, |reply| FsRequest::Open { ino: f, flags: 0, reply }).await.expect("open to read");
        // A writer and a reader open across the batch.
        written(&m, d).await;
        send(&m, |reply| FsRequest::Release { ino: f, flags: 0, flush: false, reply }).await.expect("close the reader");
        close(&m, f).await;
        let b = FsState::new(&mgr.to_string()).await.unwrap();
        let r = ino_lease::acquire(&b.client, &b.client_id, f, autumn_rpc::lease_rpc::MODE_WRITE).await.expect("ask");
        assert!(matches!(r, ino_lease::AcquireResult::Granted(_)), "the mount still holds the file");
    });
}

/// A batch refused (the delegation lost at the partition) drops the files
/// it held: the mount no longer answers for them.
#[test]
fn a_lost_delegation_drops_its_files_not_written() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(258).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        let f = open_file(&m, d, "f").await;
        write(&m, f, 0, b"lost".to_vec()).await;
        ino_lease::release(&m.client, &m.id, d).await.expect("drop it at the partition");
        written(&m, d).await;
        assert!(!m.shards.delegations().held(d));
        assert!(send(&m, |reply| FsRequest::GetAttr { ino: f, reply }).await.is_err(), "a file never written still answered");
    });
}


/// A new file unlinked while open (a temporary file) is written first and
/// goes on as a file unlinked while open: the delegation given back does
/// not take it, and its last close reclaims it.
#[test]
fn a_new_file_unlinked_while_open_outlives_the_delegation() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(259).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut b = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let t = open_file(&m, d, "tmp").await;
        write(&m, t, 0, b"abc".to_vec()).await;
        send(&m, |reply| FsRequest::Unlink { parent: d, name: "tmp".into(), reply }).await.expect("unlink");
        // Another client's change recalls the delegation.
        dir::create(&mut b, d, OsStr::new("theirs"), 0o644).await.expect("the other client's create");
        assert!(!m.shards.delegations().held(d));
        write(&m, t, 3, b"def".to_vec()).await;
        send(&m, |reply| FsRequest::Fsync { ino: t, datasync: false, reply }).await.expect("fsync");
        assert_eq!(first_unit(&mut b, t).await, b"abcdef");
        assert_eq!(named(&mut b, d, "tmp").await, None);
        close(&m, t).await;
        assert!(gone_soon(&mut b, t).await, "not reclaimed at its last close");
    });
}

/// A request held back for a directory waits for a batch being written,
/// not only for one waiting: an rmdir right behind the batch of the
/// directory's last unlinks finds it empty.
#[test]
fn an_rmdir_waits_for_the_batch_being_written() {
    use autumn_fs::batch::{BATCH_TEST_HELD, BATCH_TEST_HOLD};
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(260).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let (c, cname) = delegated_dir_off_shard(&m, "c").await;
        for f in ["a", "b", "c"] {
            send(&m, |reply| FsRequest::Unlink { parent: c, name: f.into(), reply }).await.expect("unlink");
        }
        BATCH_TEST_HOLD.store(true, Relaxed);
        m.shards.send(FsRequest::DelegCommit { dir: c, wait: false });
        let until = Instant::now() + Duration::from_secs(10);
        while !BATCH_TEST_HELD.load(Relaxed) {
            assert!(Instant::now() < until, "the batch never reached the hold");
            compio::time::sleep(Duration::from_millis(5)).await;
        }
        let (reply, rx) = bridge::reply_channel();
        m.shards.send(FsRequest::Rmdir { parent: ROOT_INO, name: cname.clone().into(), reply });
        compio::time::sleep(Duration::from_millis(300)).await;
        BATCH_TEST_HOLD.store(false, Relaxed);
        wait(rx).await.expect("rmdir of a directory emptied by the batch in flight");
        assert_eq!(named(&mut probe, ROOT_INO, &cname).await, None);
    });
}

/// A batch that fails gives the delegation back before the change that
/// needed it goes the stored way: that change settles the record first.
#[test]
fn a_failed_batch_is_settled_before_the_next_change() {
    use autumn_fs::batch::BATCH_TEST_STOP;
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(261).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let x = open_file(&m, d, "x").await;
        close(&m, x).await;
        BATCH_TEST_STOP.store(2, Relaxed);
        // A symlink goes the stored way on the directory's own shard.
        let l = send(&m, |reply| FsRequest::Symlink { by: autumn_fs::meta::Creator::Process, parent: d, name: "l".into(), target: b"x".to_vec(), reply }).await.expect("symlink").ino;
        BATCH_TEST_STOP.store(0, Relaxed);
        assert!(p_empty(&mut probe, d).await, "the symlink wrote with the record unsettled");
        assert_eq!(named(&mut probe, d, "x").await, Some(x));
        assert_eq!(named(&mut probe, d, "l").await, Some(l));
    });
}

/// Subdirectories made in a delegated directory belong to the shards their
/// names hash to, not all to the directory's: delegated in turn, they do
/// not share one shard.
#[test]
fn subdirectories_of_a_delegated_directory_spread_over_the_shards() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(262).await;
        let m = mount(mgr).await;
        let w = delegated_dir(&m, "w").await;
        for i in 0..8 {
            let name = format!("s{i}");
            let ino = mkdir(&m, w, &name).await;
            assert_eq!(ino % 4, autumn_fuse::shard::name_shard(w, OsStr::new(&name), 4), "{name} ({ino}) on the wrong shard");
        }
    });
}

/// A rename over a delegated subdirectory whose batch is being written
/// waits for it: the subdirectory emptied by that batch is replaced. Only
/// the subdirectory's batch is held (the parent's goes on), so nothing but
/// the wait for it can make the rename find it empty.
#[test]
fn a_rename_over_a_subdirectory_waits_for_its_batch_in_flight() {
    use autumn_fs::batch::{BATCH_TEST_HELD, BATCH_TEST_HOLD, BATCH_TEST_HOLD_DIR};
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(263).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        // A subdirectory on another shard than d's.
        let n = (0..64).map(|i| format!("c{i}")).find(|n| autumn_fuse::shard::name_shard(d, OsStr::new(n), 4) != d % 4).unwrap();
        let c = mkdir(&m, d, &n).await;
        for f in ["a", "b", "c"] {
            create(&m, c, f).await;
        }
        until_held(&m, c).await;
        // Stored first, so the batch held below removes names the stored
        // rename would read.
        written(&m, c).await;
        assert_eq!(stored(&mut probe, c).await.len(), 3);
        for f in ["a", "b", "c"] {
            send(&m, |reply| FsRequest::Unlink { parent: c, name: f.into(), reply }).await.expect("unlink");
        }
        let x = mkdir(&m, d, "x").await;
        BATCH_TEST_HOLD_DIR.store(c, Relaxed);
        BATCH_TEST_HOLD.store(true, Relaxed);
        m.shards.send(FsRequest::DelegCommit { dir: c, wait: false });
        let until = Instant::now() + Duration::from_secs(10);
        while !BATCH_TEST_HELD.load(Relaxed) {
            assert!(Instant::now() < until, "the batch never reached the hold");
            compio::time::sleep(Duration::from_millis(5)).await;
        }
        let (reply, rx) = bridge::reply_channel();
        m.shards.send(FsRequest::Rename { old_parent: d, old_name: "x".into(), new_parent: d, new_name: n.clone().into(), reply });
        compio::time::sleep(Duration::from_millis(300)).await;
        assert!(rx.try_recv().is_err(), "the rename was answered before the subdirectory's batch landed");
        BATCH_TEST_HOLD.store(false, Relaxed);
        wait(rx).await.expect("rename over the subdirectory emptied by the batch in flight");
        assert_eq!(named(&mut probe, d, &n).await, Some(x));
    });
}

/// A change made the stored way in a delegated directory (a symlink)
/// writes the batch first: a name made there and not written yet is taken.
#[test]
fn a_stored_change_sees_the_names_not_written_yet() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(264).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let x = open_file(&m, d, "x").await;
        close(&m, x).await;
        let r = send(&m, |reply| FsRequest::Symlink { by: autumn_fs::meta::Creator::Process, parent: d, name: "x".into(), target: b"t".to_vec(), reply }).await;
        assert!(r.as_ref().is_err_and(|e| e.to_string().contains("EEXIST")), "{:?}", r.map(|a| a.ino));
        assert_eq!(named(&mut probe, d, "x").await, Some(x));
    });
}

/// A file made in a delegated directory belongs to the shard its name
/// hashes to (as without delegation), is served on the directory's shard
/// until its batch, and then goes on on its own: one open across the batch
/// is written to, stat'ed, closed and removed there.
#[test]
fn a_new_file_belongs_to_its_name_s_shard() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(265).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let n = (0..64).map(|i| format!("f{i}")).find(|n| autumn_fuse::shard::name_shard(d, OsStr::new(n), 4) != d % 4).unwrap();
        let f = open_file(&m, d, &n).await;
        assert_eq!(f % 4, autumn_fuse::shard::name_shard(d, OsStr::new(&n), 4), "not owned by its name's shard");
        write(&m, f, 0, vec![b'a'; 100]).await;
        written(&m, d).await;
        write(&m, f, 100, vec![b'b'; 100]).await;
        let attr = send(&m, |reply| FsRequest::GetAttr { ino: f, reply }).await.expect("getattr");
        assert_eq!(attr.size, 200);
        close(&m, f).await;
        let mut want = vec![b'a'; 100];
        want.extend(vec![b'b'; 100]);
        assert_eq!(first_unit(&mut probe, f).await, want);
        send(&m, |reply| FsRequest::Unlink { parent: d, name: n.clone().into(), reply }).await.expect("unlink");
        written(&m, d).await;
        assert!(gone_soon(&mut probe, f).await, "not reclaimed");
    });
}

/// A write to a new file sent while its batch is being written waits for
/// the batch (the file is served on its directory's shard until then) and
/// then lands on the file's own shard: nothing is lost. The file replaces a
/// stored name, so it goes with a batch written in the background although
/// it is open for writing.
#[test]
fn a_write_during_the_batch_lands_after_it() {
    use autumn_fs::batch::{BATCH_TEST_HELD, BATCH_TEST_HOLD};
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(266).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let n = (0..64).map(|i| format!("f{i}")).find(|n| autumn_fuse::shard::name_shard(d, OsStr::new(n), 4) != d % 4).unwrap();
        let f = open_file(&m, d, &n).await;
        write(&m, f, 0, vec![b'a'; 100]).await;
        send(&m, |reply| FsRequest::Rename { old_parent: d, old_name: n.clone().into(), new_parent: d, new_name: "a".into(), reply }).await.expect("rename over a");
        BATCH_TEST_HOLD.store(true, Relaxed);
        m.shards.send(FsRequest::DelegCommit { dir: d, wait: false });
        let until = Instant::now() + Duration::from_secs(10);
        while !BATCH_TEST_HELD.load(Relaxed) {
            assert!(Instant::now() < until, "the batch never reached the hold");
            compio::time::sleep(Duration::from_millis(5)).await;
        }
        let (reply, rx) = bridge::reply_channel();
        m.shards.send(FsRequest::Write { ino: f, offset: 100, data: vec![b'b'; 100], reply });
        compio::time::sleep(Duration::from_millis(300)).await;
        BATCH_TEST_HOLD.store(false, Relaxed);
        assert_eq!(wait(rx).await.expect("write"), 100);
        send(&m, |reply| FsRequest::Flush { ino: f, reply }).await.expect("flush");
        close(&m, f).await;
        let mut want = vec![b'a'; 100];
        want.extend(vec![b'b'; 100]);
        assert_eq!(first_unit(&mut probe, f).await, want);
    });
}

// ── Local MKDIR ──

async fn mkdir_req(m: &Mount, parent: u64, name: &str) -> anyhow::Result<u64> {
    send(m, |reply| FsRequest::Mkdir { by: autumn_fs::meta::Creator::Process, parent, name: name.into(), mode: 0o755, reply }).await.map(|a| a.ino)
}

/// A mkdir in a delegated directory is answered locally: the new directory
/// is looked up, stat'ed and listed (empty) before anything is stored; its
/// batch writes it with the parent's count, and it is delegated from then.
#[test]
fn a_mkdir_is_answered_locally_and_written_with_the_batch() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(267).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let nlink_before = stored_inode(&mut probe, d).await.expect("d").nlink;
        let sub = mkdir_req(&m, d, "sub").await.expect("mkdir");
        assert_eq!(named(&mut probe, d, "sub").await, None, "stored before its batch");
        assert_eq!(lookup(&m, d, "sub").await, Some(sub));
        let attr = send(&m, |reply| FsRequest::GetAttr { ino: sub, reply }).await.expect("getattr");
        assert_eq!(attr.nlink, 2, "not a new directory's attributes");
        assert_eq!(listed(&m, sub).await, Vec::<String>::new());
        assert_eq!(lookup(&m, sub, "x").await, None);
        written(&m, d).await;
        assert_eq!(named(&mut probe, d, "sub").await, Some(sub));
        let sm = stored_inode(&mut probe, sub).await.expect("the new directory's inode");
        assert_eq!(sm.mode & meta::S_IFMT, meta::S_IFDIR);
        assert_eq!(stored_inode(&mut probe, d).await.expect("d").nlink, nlink_before + 1, "the parent's count");
        assert!(p_empty(&mut probe, d).await);
        assert!(m.shards.delegations().held(sub), "the new directory is not delegated");
    });
}

/// The first change inside a directory made here writes the batch naming
/// it, then goes on: a tree made in one go (`mkdir -p a/b`, a file in b)
/// ends up stored whole.
#[test]
fn the_first_change_in_a_new_directory_writes_its_parent_first() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(268).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let a = mkdir_req(&m, d, "ta").await.expect("mkdir ta");
        let b = mkdir_req(&m, a, "tb").await.expect("mkdir ta/tb");
        assert_eq!(named(&mut probe, d, "ta").await, Some(a), "ta's batch not written before the change inside it");
        let f = open_file(&m, b, "f").await;
        write(&m, f, 0, b"deep".to_vec()).await;
        close(&m, f).await;
        assert_eq!(named(&mut probe, a, "tb").await, Some(b));
        for dir in [d, a, b] {
            send(&m, |reply| FsRequest::FsyncDir { ino: dir, reply }).await.expect("fsyncdir");
        }
        assert_eq!(named(&mut probe, b, "f").await, Some(f));
        assert_eq!(first_unit(&mut probe, f).await, b"deep");
        assert_eq!(stored_inode(&mut probe, a).await.expect("a").nlink, 3);
    });
}

/// A batch with a new directory cut off: after its inodes the settler
/// names it and counts it in the parent; after its record alone neither.
#[test]
fn a_batch_with_a_new_directory_cut_off_settles_the_parent_s_count() {
    use autumn_fs::batch::BATCH_TEST_STOP;
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(269).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut b = FsState::new(&mgr.to_string()).await.unwrap();
        for (stop, kept) in [(2u8, true), (1, false)] {
            let d = delegated_dir(&m, &format!("d{stop}")).await;
            let nlink_before = stored_inode(&mut b, d).await.expect("d").nlink;
            let sub = mkdir_req(&m, d, "sub").await.expect("mkdir");
            BATCH_TEST_STOP.store(stop, Relaxed);
            written(&m, d).await;
            BATCH_TEST_STOP.store(0, Relaxed);
            dir::create(&mut b, d, OsStr::new("theirs"), 0o644).await.expect("the other client's create");
            assert!(p_empty(&mut b, d).await, "the record was not settled");
            assert_eq!(named(&mut b, d, "sub").await.is_some(), kept, "stop {stop}");
            assert_eq!(stored_inode(&mut b, sub).await.is_some(), kept, "stop {stop}: the new directory's inode");
            assert_eq!(stored_inode(&mut b, d).await.expect("d").nlink, nlink_before + kept as u32, "stop {stop}: the parent's count");
            autumn_fs::dir_lease::give_back_all(&b).await;
        }
    });
}

/// A mkdir in a directory asked for but not held yet goes to the name's
/// shard and is made there (not sent back to the directory's shard because
/// the directory is in the table): answered while another shard holds the
/// delegation's barrier up.
#[test]
fn a_mkdir_while_the_delegation_is_asked_for_is_made_on_the_name_s_shard() {
    use autumn_fuse::shard::test_stall;
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(270).await;
        let m = mount(mgr).await;
        let d = mkdir(&m, ROOT_INO, "d").await;
        // A file on a shard other than d's, to stall.
        let mut stall = 0;
        for i in 0..32 {
            let ino = create(&m, ROOT_INO, &format!("x{i}")).await;
            if ino % 4 != d % 4 {
                stall = ino;
                break;
            }
        }
        assert!(stall != 0);
        test_stall::STALL_INO.store(stall, Relaxed);
        let (ra, rx_stalled) = bridge::reply_channel();
        m.shards.send(FsRequest::GetAttr { ino: stall, reply: ra });
        // Three changes (names away from the stalled shard): asked for; the
        // barrier waits on the stalled shard.
        let names: Vec<String> = (0..64).map(|i| format!("f{i}")).filter(|n| autumn_fuse::shard::name_shard(d, OsStr::new(n), 4) != stall % 4).take(3).collect();
        for n in &names {
            send(&m, |reply| FsRequest::Create { by: autumn_fs::meta::Creator::Process, parent: d, name: n.clone().into(), mode: 0o644, flags: O_RDWR, reply }).await.expect("create");
        }
        assert!(m.shards.delegations().is_on(d) && !m.shards.delegations().held(d), "not asked for");
        let n = (0..64)
            .map(|i| format!("s{i}"))
            .find(|n| {
                let s = autumn_fuse::shard::name_shard(d, OsStr::new(n), 4);
                s != d % 4 && s != stall % 4
            })
            .unwrap();
        let (reply, rx) = bridge::reply_channel();
        m.shards.send(FsRequest::Mkdir { by: autumn_fs::meta::Creator::Process, parent: d, name: n.clone().into(), mode: 0o755, reply });
        let until = Instant::now() + Duration::from_secs(5);
        let made = loop {
            if let Ok(r) = rx.try_recv() {
                break Some(r);
            }
            if Instant::now() > until {
                break None;
            }
            compio::time::sleep(Duration::from_millis(10)).await;
        };
        test_stall::STALL_INO.store(0, Relaxed);
        wait(rx_stalled).await.expect("the stalled getattr");
        let made = made.expect("the mkdir was not answered while the delegation was asked for").expect("mkdir");
        assert_eq!(made.ino % 4, autumn_fuse::shard::name_shard(d, OsStr::new(&n), 4));
    });
}

// ── Forced revocation, seen by the application ──

type Recorded = (Rc<std::cell::RefCell<Vec<u64>>>, Rc<std::cell::RefCell<Vec<(u64, std::ffi::OsString)>>>);

/// Records what the delegations ask the kernel to drop.
fn record_kernel(m: &Mount) -> Recorded {
    let inodes: Rc<std::cell::RefCell<Vec<u64>>> = Rc::default();
    let entries: Rc<std::cell::RefCell<Vec<(u64, std::ffi::OsString)>>> = Rc::default();
    let (i, e) = (inodes.clone(), entries.clone());
    m.shards.delegations().set_kernel(Rc::new(move |ino| i.borrow_mut().push(ino)), Rc::new(move |p, n| e.borrow_mut().push((p, n))));
    (inodes, entries)
}

/// Changes answered locally and lost with the delegation (its batch
/// refused) are reported as a writeback error is on Linux: the new file's
/// fd answers EIO, the directory's next fsync answers EIO once, the kernel
/// drops the names' entries and the directory's attributes, and a name
/// unlinked here is back.
#[test]
fn changes_lost_with_the_delegation_are_reported() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(271).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let (inodes, entries) = record_kernel(&m);
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let f = open_file(&m, d, "f").await;
        write(&m, f, 0, b"lost".to_vec()).await;
        send(&m, |reply| FsRequest::Unlink { parent: d, name: "a".into(), reply }).await.expect("unlink");
        let lost_before = autumn_fuse::deleg::LOST_TOTAL.load(Relaxed);
        ino_lease::release(&m.client, &m.id, d).await.expect("drop it at the partition");
        written(&m, d).await;
        assert!(!m.shards.delegations().held(d));
        let w = send(&m, |reply| FsRequest::Write { ino: f, offset: 4, data: b"x".to_vec(), reply }).await;
        assert!(w.as_ref().is_err_and(|e| e.to_string().contains("EIO")), "{w:?}");
        let g = send(&m, |reply| FsRequest::GetAttr { ino: f, reply }).await;
        assert!(g.as_ref().is_err_and(|e| e.to_string().contains("EIO")), "{:?}", g.map(|a| a.ino));
        let s1 = send(&m, |reply| FsRequest::FsyncDir { ino: d, reply }).await;
        assert!(s1.as_ref().is_err_and(|e| e.to_string().contains("EIO")), "{s1:?}");
        send(&m, |reply| FsRequest::FsyncDir { ino: d, reply }).await.expect("the second fsync");
        assert_eq!(autumn_fuse::deleg::LOST_TOTAL.load(Relaxed) - lost_before, 2);
        let dropped: Vec<String> = entries.borrow().iter().filter(|(p, _)| *p == d).map(|(_, n)| n.to_string_lossy().into_owned()).collect();
        assert!(dropped.contains(&"f".to_string()) && dropped.contains(&"a".to_string()), "{dropped:?}");
        assert!(inodes.borrow().contains(&d), "the directory's attributes not dropped");
        assert!(inodes.borrow().contains(&f), "the lost file's pages and attributes not dropped");
        assert!(named(&mut probe, d, "a").await.is_some(), "the lost unlink removed the name");
        assert_eq!(named(&mut probe, d, "f").await, None);
        close(&m, f).await;
    });
}

/// A recalled holder writing a batch that takes longer than the grace says
/// it is flushing, and the partition holds the deposition off: the batch
/// lands whole, and the other client gets the directory after it.
#[test]
fn a_recalled_holder_flushing_a_slow_batch_is_not_deposed() {
    use autumn_fs::batch::{BATCH_TEST_HELD, BATCH_TEST_HOLD};
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(272).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let f = open_file(&m, d, "f").await;
        close(&m, f).await;
        // A removal after the hold: a deposed holder's batch fails there.
        send(&m, |reply| FsRequest::Unlink { parent: d, name: "a".into(), reply }).await.expect("unlink");
        let lost_before = autumn_fuse::deleg::LOST_TOTAL.load(Relaxed);
        BATCH_TEST_HOLD.store(true, Relaxed);
        m.shards.send(FsRequest::DelegCommit { dir: d, wait: false });
        let until = Instant::now() + Duration::from_secs(10);
        while !BATCH_TEST_HELD.load(Relaxed) {
            assert!(Instant::now() < until, "the batch never reached the hold");
            compio::time::sleep(Duration::from_millis(5)).await;
        }
        let other = compio::runtime::spawn(async move {
            let mut b = FsState::new(&mgr.to_string()).await.unwrap();
            let r = dir::create(&mut b, d, OsStr::new("theirs"), 0o644).await.map(|_| ());
            autumn_fs::dir_lease::give_back_all(&b).await;
            (r, Instant::now())
        });
        // Past the 5 s grace.
        compio::time::sleep(Duration::from_secs(8)).await;
        let released = Instant::now();
        BATCH_TEST_HOLD.store(false, Relaxed);
        let (r, done) = other.await.expect("join");
        r.expect("the other client's create");
        assert!(done >= released, "the holder was deposed while flushing: the other client went ahead after the grace");
        // The batch finished and the delegation went back (the recall).
        let until = Instant::now() + Duration::from_secs(10);
        while m.shards.delegations().is_on(d) {
            assert!(Instant::now() < until, "the delegation was not given back");
            compio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(autumn_fuse::deleg::LOST_TOTAL.load(Relaxed), lost_before, "the batch was refused");
        assert_eq!(named(&mut probe, d, "f").await, Some(f));
        assert_eq!(named(&mut probe, d, "a").await, None, "the unlink did not land");
        assert!(named(&mut probe, d, "theirs").await.is_some());
    });
}

/// An fsync of the directory whose own batch is refused answers EIO for it,
/// and the next fsync has nothing more to report.
#[test]
fn a_loss_reported_by_an_fsync_is_reported_once() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(273).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        let f = open_file(&m, d, "f").await;
        close(&m, f).await;
        ino_lease::release(&m.client, &m.id, d).await.expect("drop it at the partition");
        let s1 = send(&m, |reply| FsRequest::FsyncDir { ino: d, reply }).await;
        assert!(s1.as_ref().is_err_and(|e| e.to_string().contains("EIO")), "{s1:?}");
        send(&m, |reply| FsRequest::FsyncDir { ino: d, reply }).await.expect("the loss reported twice");
    });
}

// ── A delegated directory whose partition does not answer ──

/// Waits up to `secs` for a reply on `rx`.
async fn reply_within<T>(rx: &std::sync::mpsc::Receiver<T>, secs: f64) -> Option<T> {
    let until = Instant::now() + Duration::from_secs_f64(secs);
    loop {
        if let Ok(v) = rx.try_recv() {
            return Some(v);
        }
        if Instant::now() > until {
            return None;
        }
        compio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A delegated directory whose heartbeats go unanswered past the grace is
/// not answered from memory (another client may have it now): a lookup
/// waits, and is answered once a heartbeat shows the delegation held.
#[test]
fn requests_wait_while_the_partition_does_not_answer_heartbeats() {
    use autumn_fs::lease_tasks::HEARTBEAT_TEST_FAIL;
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(274).await;
        autumn_fs::params().lease_heartbeat_secs.set(1);
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        let a = lookup(&m, d, "a").await.expect("a");
        HEARTBEAT_TEST_FAIL.store(d, Relaxed);
        // Past a heartbeat period and the grace.
        compio::time::sleep(Duration::from_secs(7)).await;
        let (reply, rx) = bridge::reply_channel();
        m.shards.send(FsRequest::Lookup { parent: d, name: "a".into(), reply });
        assert!(reply_within(&rx, 1.5).await.is_none(), "answered from a set whose delegation is not shown held");
        HEARTBEAT_TEST_FAIL.store(0, Relaxed);
        let (_, ino) = reply_within(&rx, 5.0).await.expect("no answer once a heartbeat got through").expect("lookup");
        assert_eq!(ino, a);
        assert!(m.shards.delegations().held(d), "still the holder: the delegation goes on");
    });
}

/// Past the reply timeout with no heartbeat answered, the delegation is
/// given up and the request goes the stored way.
#[test]
fn a_delegation_not_shown_held_within_the_reply_timeout_is_given_up() {
    use autumn_fs::lease_tasks::HEARTBEAT_TEST_FAIL;
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(275).await;
        autumn_fs::params().lease_heartbeat_secs.set(1);
        autumn_fuse::params().reply_timeout_secs.set(3);
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        let a = lookup(&m, d, "a").await.expect("a");
        HEARTBEAT_TEST_FAIL.store(d, Relaxed);
        compio::time::sleep(Duration::from_secs(7)).await;
        let (reply, rx) = bridge::reply_channel();
        m.shards.send(FsRequest::Lookup { parent: d, name: "a".into(), reply });
        let (_, ino) = reply_within(&rx, 8.0).await.expect("not answered after the give-up").expect("lookup");
        assert_eq!(ino, a);
        assert!(!m.shards.delegations().held(d), "the delegation was kept");
        HEARTBEAT_TEST_FAIL.store(0, Relaxed);
    });
}

/// A slow session heartbeat (another partition slow or unreachable) does
/// not hold a delegated directory up: its own partition is asked alone,
/// and the request is answered at once.
#[test]
fn a_slow_heartbeat_elsewhere_does_not_hold_a_delegation_up() {
    use autumn_fs::lease_tasks::HEARTBEAT_TEST_SLOW_MS;
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(276).await;
        autumn_fs::params().lease_heartbeat_secs.set(1);
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        let a = lookup(&m, d, "a").await.expect("a");
        HEARTBEAT_TEST_SLOW_MS.store(20_000, Relaxed);
        compio::time::sleep(Duration::from_secs(7)).await;
        let (reply, rx) = bridge::reply_channel();
        m.shards.send(FsRequest::Lookup { parent: d, name: "a".into(), reply });
        let (_, ino) = reply_within(&rx, 3.0).await.expect("held up by the session's slow heartbeat").expect("lookup");
        assert_eq!(ino, a);
        assert!(m.shards.delegations().held(d));
        HEARTBEAT_TEST_SLOW_MS.store(0, Relaxed);
    });
}

/// The fsync that FINDS the delegation lost is the one that reports it.
/// A FSYNCDIR arriving while the delegation still looks held passes the
/// entry's check of the writeback error, and the probe behind it is what
/// finds the delegation gone and discards the changes -- so answering that
/// one `Ok` says those changes are durable at the moment they were thrown
/// away. Linux reports a writeback error to the call that discovers it.
#[test]
fn the_fsync_that_finds_the_delegation_lost_reports_it() {
    use autumn_fs::lease_tasks::HEARTBEAT_TEST_FAIL;
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(287).await;
        autumn_fs::params().lease_heartbeat_secs.set(1);
        // Never written while the test runs: what the loss discards.
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        create(&m, d, "f").await;
        // Its heartbeats fail, so the slot is not dropped and the mount
        // stops being shown the delegation; then the partition forgets it.
        HEARTBEAT_TEST_FAIL.store(d, Relaxed);
        compio::time::sleep(Duration::from_secs(7)).await;
        ino_lease::release(&m.client, &m.id, d).await.expect("drop it at the partition");
        HEARTBEAT_TEST_FAIL.store(0, Relaxed);
        // The premise: the fsync below is what gives the delegation up. The
        // idle give-back would also lose the changes, and then the entry
        // check reports them and this passes without the fix.
        assert!(m.shards.delegations().held(d), "it was given back first; nothing left for the fsync to find");
        let sent = Instant::now();
        let first = send(&m, |reply| FsRequest::FsyncDir { ino: d, reply }).await;
        // Probes answer again, and this one answers NOT HELD at once, so the
        // give-up took that arm and not the one that waits out `until`.
        assert!(sent.elapsed() < Duration::from_secs(3), "the fsync waited {:?}, so it gave up on the deadline instead", sent.elapsed());
        assert!(!m.shards.delegations().held(d), "the delegation was kept, so nothing was lost here");
        assert!(first.is_err(), "the fsync that lost the directory's changes answered Ok");
        // Once, as Linux's errseq is: the next one is clean.
        send(&m, |reply| FsRequest::FsyncDir { ino: d, reply }).await.expect("reported twice");
    });
}

// ── Batches written in the background ──

/// Waits up to `secs` for `name` to be stored under `d`.
async fn until_named(probe: &mut FsState, d: u64, name: &str, secs: u64) -> Option<u64> {
    let until = Instant::now() + Duration::from_secs(secs);
    loop {
        if let Some(ino) = named(probe, d, name).await {
            return Some(ino);
        }
        if Instant::now() > until {
            return None;
        }
        compio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// While a directory's batch is being written its shard goes on answering
/// local changes; an attribute change to a file in that batch lands on the
/// stored file after it, and the changes made meanwhile are written by the
/// next batch, which nothing has to ask for.
#[test]
fn local_changes_are_answered_while_a_batch_is_written() {
    use autumn_fs::batch::{BATCH_TEST_HELD, BATCH_TEST_HOLD};
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(280).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let f = create(&m, d, "f").await;
        BATCH_TEST_HOLD.store(true, Relaxed);
        m.shards.send(FsRequest::DelegCommit { dir: d, wait: false });
        let until = Instant::now() + Duration::from_secs(10);
        while !BATCH_TEST_HELD.load(Relaxed) {
            assert!(Instant::now() < until, "the batch never reached the hold");
            compio::time::sleep(Duration::from_millis(5)).await;
        }
        let (reply, rx) = bridge::reply_channel();
        m.shards.send(FsRequest::Create { by: autumn_fs::meta::Creator::Process, parent: d, name: "z".into(), mode: 0o644, flags: O_RDWR, reply });
        let made = reply_within(&rx, 2.0).await;
        let (reply, rx) = bridge::reply_channel();
        m.shards.send(FsRequest::SetAttr { ino: f, mode: Some(0o600), uid: None, gid: None, size: None, atime: None, mtime: None, reply });
        let chmod = reply_within(&rx, 2.0).await;
        BATCH_TEST_HOLD.store(false, Relaxed);
        let z = made.expect("a create waited for the batch being written").expect("create").1;
        assert_eq!(chmod.expect("a chmod waited for the batch being written").expect("chmod").perm, 0o600);
        close(&m, z).await;
        // Within 2 s: an idle delegation is given back (its batch written)
        // after 5.
        assert_eq!(until_named(&mut probe, d, "z", 2).await, Some(z), "the change made meanwhile was not written by the next batch");
        let until = Instant::now() + Duration::from_secs(10);
        while stored_inode(&mut probe, f).await.expect("inode").mode & 0o777 != 0o600 {
            assert!(Instant::now() < until, "the chmod made while the batch was written did not land");
            compio::time::sleep(Duration::from_millis(20)).await;
        }
    });
}

/// A file still open for writing is left out of a batch written in the
/// background (it would only make the batch wait), and is written once its
/// last writer closes it.
#[test]
fn a_file_open_for_writing_waits_for_the_next_batch() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(281).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let w = open_file(&m, d, "w").await;
        write(&m, w, 0, b"abc".to_vec()).await;
        let g = create(&m, d, "g").await;
        m.shards.send(FsRequest::DelegCommit { dir: d, wait: false });
        assert_eq!(until_named(&mut probe, d, "g", 10).await, Some(g));
        assert_eq!(named(&mut probe, d, "w").await, None, "a file open for writing went with the batch");
        autumn_fuse::params().deleg_batch_delay_ms.set(2);
        close(&m, w).await;
        assert_eq!(until_named(&mut probe, d, "w", 10).await, Some(w), "not written after its last close");
        assert_eq!(first_unit(&mut probe, w).await, b"abc");
    });
}

/// A new file's writes in memory, each shape: the first write taken as it
/// came, an append, an overwrite inside, a write past the end (a hole of
/// zeros between), a write at the start of a file that has bytes.
#[test]
fn local_writes_of_every_shape_keep_their_bytes() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(282).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let f = open_file(&m, d, "f").await;
        write(&m, f, 0, b"aaaa".to_vec()).await;
        write(&m, f, 4, b"bb".to_vec()).await;
        write(&m, f, 1, b"X".to_vec()).await;
        write(&m, f, 10, b"Z".to_vec()).await;
        write(&m, f, 0, b"Q".to_vec()).await;
        close(&m, f).await;
        written(&m, d).await;
        assert_eq!(first_unit(&mut probe, f).await, b"QXaabb\0\0\0\0Z".to_vec());
        assert_eq!(stored_inode(&mut probe, f).await.expect("stored").size, 11);
    });
}

/// Everything changed before an FSYNCDIR is written before it answers,
/// including the batch that starts on its own when the one in flight lands
/// (the changes made meanwhile): here that batch fails, so the fsync must
/// answer EIO, not success with the batch still out.
#[test]
fn fsyncdir_waits_for_the_batch_started_when_the_one_in_flight_lands() {
    use autumn_fs::batch::{BATCH_TEST_HELD, BATCH_TEST_HOLD, BATCH_TEST_STOP};
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(283).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let d = delegated_dir(&m, "d").await;
        create(&m, d, "y").await;
        BATCH_TEST_HOLD.store(true, Relaxed);
        m.shards.send(FsRequest::DelegCommit { dir: d, wait: false });
        let until = Instant::now() + Duration::from_secs(10);
        while !BATCH_TEST_HELD.load(Relaxed) {
            assert!(Instant::now() < until, "the batch never reached the hold");
            compio::time::sleep(Duration::from_millis(5)).await;
        }
        // Made while y's batch is out: the next batch's.
        create(&m, d, "z").await;
        let (reply, rx) = bridge::reply_channel();
        m.shards.send(FsRequest::FsyncDir { ino: d, reply });
        compio::time::sleep(Duration::from_millis(100)).await;
        // The held batch is past this step; the next one stops there.
        BATCH_TEST_STOP.store(2, Relaxed);
        BATCH_TEST_HOLD.store(false, Relaxed);
        let r = wait(rx).await;
        BATCH_TEST_STOP.store(0, Relaxed);
        assert!(r.is_err(), "fsyncdir answered before the batch holding z landed (it then failed)");
    });
}

/// A give-back that meets a batch in flight waits for everything, the
/// batch `finish_batch` starts from what waited meanwhile included: nothing
/// is reported lost and both names are stored. Giving the delegation back
/// under a live batch moves the name's version at the partition, so that
/// batch's writes are fenced and its names are given up (the shape seen in
/// a 4-mount run: "changes were lost" and "lease epoch N is not admitted"
/// in the same millisecond). `Undelegate` is what a recall event forwards
/// (`Delegations::lease_event`); sent here so the interleaving is exact.
#[test]
fn a_give_back_during_a_batch_loses_nothing() {
    use autumn_fs::batch::{BATCH_TEST_HELD, BATCH_TEST_HOLD};
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(284).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(60_000);
        let m = mount(mgr).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let p = create(&m, d, "p").await;
        BATCH_TEST_HOLD.store(true, Relaxed);
        m.shards.send(FsRequest::DelegCommit { dir: d, wait: false });
        let until = Instant::now() + Duration::from_secs(10);
        while !BATCH_TEST_HELD.load(Relaxed) {
            assert!(Instant::now() < until, "the batch never reached the hold");
            compio::time::sleep(Duration::from_millis(5)).await;
        }
        // Made while p's batch is out: the batch `finish_batch` starts.
        let q = create(&m, d, "q").await;
        let lost_before = autumn_fuse::deleg::LOST_TOTAL.load(Relaxed);
        m.shards.send(FsRequest::Undelegate { dir: d, recalled: true });
        compio::time::sleep(Duration::from_millis(200)).await;
        BATCH_TEST_HOLD.store(false, Relaxed);
        let until = Instant::now() + Duration::from_secs(10);
        while m.shards.delegations().held(d) {
            assert!(Instant::now() < until, "the delegation was not given back");
            compio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(autumn_fuse::deleg::LOST_TOTAL.load(Relaxed), lost_before, "changes were reported lost");
        assert_eq!(named(&mut probe, d, "p").await, Some(p));
        assert_eq!(named(&mut probe, d, "q").await, Some(q), "the batch started when the first one landed was fenced");
    });
}

/// A new file kept open for writing in a delegated directory whose names
/// keep changing is written by the periodic sync, as a file outside one is:
/// its name and bytes are stored within a sync interval while it stays open,
/// and later writes to it after that. The other files made meanwhile go out
/// in batches that leave the open one for later.
#[test]
fn a_new_file_kept_open_is_written_by_the_periodic_sync() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(285).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(2);
        let m = mount_syncing(mgr, Duration::from_secs(1)).await;
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let log = open_file(&m, d, "log").await;
        let first: Vec<u8> = (0..3000u32).map(|i| i as u8).collect();
        write(&m, log, 0, first.clone()).await;

        // The directory stays in use, so it is never given back as idle.
        let mut others = 0;
        let until = Instant::now() + Duration::from_secs(4);
        // The name is written last, after the inode and the data.
        while named(&mut probe, d, "log").await.is_none() {
            if Instant::now() > until {
                let o0 = named(&mut probe, d, "o0").await.is_some();
                panic!("the open file is not stored 4 s after its write (o0, made after it, stored: {o0})");
            }
            create(&m, d, &format!("o{others}")).await;
            others += 1;
            compio::time::sleep(Duration::from_millis(250)).await;
        }
        assert!(stored_inode(&mut probe, log).await.is_some());
        assert_eq!(first_unit(&mut probe, log).await, first);
        assert!(m.shards.delegations().held(d), "given back, not synced");

        let second = vec![7u8; 2000];
        write(&m, log, first.len() as i64, second.clone()).await;
        let until = Instant::now() + Duration::from_secs(4);
        while stored_inode(&mut probe, log).await.map(|m| m.size) != Some(5000) {
            assert!(Instant::now() < until, "a later write to the open file is not stored");
            create(&m, d, &format!("o{others}")).await;
            others += 1;
            compio::time::sleep(Duration::from_millis(250)).await;
        }
        assert_eq!(first_unit(&mut probe, log).await, [first, second].concat());
        close(&m, log).await;
    });
}

/// A sync that meets a batch in flight has the next batch take the open
/// file: the one `finish_batch` starts when the flight lands would leave it
/// out, so the file waited for the next sync. Syncs every 5 s from the
/// shards' start, so the only one before the release falls while p's batch
/// is held with an unlink of `a` waiting behind it; released, the file is
/// stored well before the next sync.
#[test]
fn a_sync_meeting_a_batch_in_flight_has_the_next_batch_take_the_open_file() {
    use autumn_fs::batch::{BATCH_TEST_HELD, BATCH_TEST_HOLD};
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(286).await;
        autumn_fuse::params().deleg_batch_delay_ms.set(2);
        let every = Duration::from_secs(5);
        let m = mount_syncing(mgr, every).await;
        // The shards start their sync clocks at their first poll, after this.
        let mounted = Instant::now();
        let mut probe = FsState::new(&mgr.to_string()).await.unwrap();
        let d = delegated_dir(&m, "d").await;
        let log = open_file(&m, d, "log").await;
        write(&m, log, 0, vec![5u8; 3000]).await;
        BATCH_TEST_HOLD.store(true, Relaxed);
        create(&m, d, "p").await;
        let until = Instant::now() + Duration::from_secs(10);
        while !BATCH_TEST_HELD.load(Relaxed) {
            assert!(Instant::now() < until, "p's batch never reached the hold");
            compio::time::sleep(Duration::from_millis(5)).await;
        }
        send(&m, |reply| FsRequest::Unlink { parent: d, name: "a".into(), reply }).await.expect("unlink");
        assert!(mounted.elapsed() < every - Duration::from_millis(500), "set up after the first sync: {:?}", mounted.elapsed());
        // In use (lookups), so not given back as idle while held.
        while mounted.elapsed() < every + Duration::from_millis(700) {
            lookup(&m, d, "b").await;
            compio::time::sleep(Duration::from_millis(300)).await;
        }
        BATCH_TEST_HOLD.store(false, Relaxed);
        let released = Instant::now();
        while named(&mut probe, d, "log").await.is_none() {
            assert!(released.elapsed() < Duration::from_secs(2), "the open file waited for the next sync");
            compio::time::sleep(Duration::from_millis(10)).await;
        }
        // A batch writes its names before it removes any, so the unlink's
        // name outlives the file's by that much; what it must not wait for
        // is the next sync.
        while named(&mut probe, d, "a").await.is_some() {
            assert!(mounted.elapsed() < every * 2, "the unlink queued behind the flight is still there at {:?}: it waited for the next sync, or its batch failed", mounted.elapsed());
            compio::time::sleep(Duration::from_millis(10)).await;
        }
        close(&m, log).await;
    });
}
