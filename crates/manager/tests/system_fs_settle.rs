//! Intent records left in a directory are settled before anyone changes it
//! (`autumn_fs::settle`): each name is finished where what the batch put
//! there exists and left where it cannot be; an inode the batch created
//! that no name holds is reclaimed; a link count moves by what the names
//! came to, once. The records are made by hand here, standing for a
//! delegation's batch cut off at each point.

mod support;

use std::ffi::OsStr;
use std::time::Duration;

use autumn_client::WriteOptions;
use autumn_fs::schema::{self, DirentValue, IntentInode, IntentLink, IntentName, IntentRecord, DT_DIR, DT_REG};
use autumn_fs::state::FsState;
use autumn_fs::{dir, dir_lease, key, meta, settle};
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

fn file(ino: u64) -> Option<DirentValue> {
    Some(DirentValue { child_inode: ino, file_type: DT_REG })
}

fn name(n: &str, before: Option<DirentValue>, after: Option<DirentValue>) -> IntentName {
    IntentName { name: n.as_bytes().to_vec(), before, after }
}

/// Leaves `r` in `d` as a delegation cut off would: no other client holds
/// the directory then (a delegation excludes DIR_MUTATE holders).
async fn record(st: &mut FsState, d: u64, batch: u64, r: &IntentRecord) {
    st.client.put(&key::intent_key(d, batch), schema::encode_intent(r), WriteOptions::default()).await.expect("intent record");
    dir_lease::give_back_all(st).await;
}

/// `ino`'s count and ctime as stored now: the record's value before.
async fn link_before(st: &mut FsState, ino: u64) -> IntentLink {
    let b = st.kv_get_opt(&key::inode_key(ino)).await.unwrap().expect("inode");
    let m = schema::decode_inode_meta(&b).unwrap();
    IntentLink { ino, nlink_before: m.nlink, ctime_secs_before: m.ctime_secs, ctime_nsecs_before: m.ctime_nsecs }
}

/// A new file's inode, written but named by nothing.
async fn unnamed_file(st: &mut FsState) -> u64 {
    let ino = meta::alloc_inode(st).await.unwrap();
    meta::put_new_inode(st, ino, &meta::new_file_meta(0o644, 0, 0)).await.unwrap();
    ino
}

async fn named(st: &mut FsState, d: u64, n: &str) -> Option<u64> {
    dir::lookup_opt(st, d, OsStr::new(n)).await.unwrap().map(|(i, _)| i)
}

async fn exists(st: &mut FsState, ino: u64) -> bool {
    st.kv_get_opt(&key::inode_key(ino)).await.unwrap().is_some()
}

async fn nlink(st: &mut FsState, ino: u64) -> u32 {
    meta::fetch_inode(st, ino).await.unwrap().nlink
}

async fn no_records(st: &mut FsState, d: u64) -> bool {
    let p = key::intent_prefix(d);
    st.kv_range_keys(&p, &p, 1).await.unwrap().is_empty()
}

/// Creates: a name whose inode landed is finished, one whose inode did not
/// is left absent, and a name another client took since keeps its value
/// while the batch's inode is reclaimed.
#[test]
fn creates_are_finished_or_dropped() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(261, 26101).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let landed = unnamed_file(&mut a).await;
        let lost = meta::alloc_inode(&mut a).await.unwrap();
        let orphan = unnamed_file(&mut a).await;
        let (taken, _) = dir::create(&mut a, d, OsStr::new("taken"), 0o644).await.unwrap();
        let r = IntentRecord {
            names: vec![name("landed", None, file(landed)), name("lost", None, file(lost)), name("taken", None, file(orphan))],
            new_inodes: [landed, lost, orphan].iter().map(|&ino| IntentInode { ino, is_dir: false }).collect(),
            links: vec![],
        };
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        assert_eq!(named(&mut b, d, "landed").await, Some(landed));
        assert_eq!(named(&mut b, d, "lost").await, None);
        assert_eq!(named(&mut b, d, "taken").await, Some(taken), "another client's name was overwritten");
        assert!(!exists(&mut b, orphan).await, "the batch's unnamed inode was left");
        assert!(exists(&mut b, landed).await);
        assert!(no_records(&mut b, d).await);
    });
}

/// An unlink cut off before or after its name went: the name goes and the
/// count reaches zero once, the inode reclaimed. Settling the same record
/// again (a settler that stopped before deleting it) changes nothing, also
/// for a file with a second name.
#[test]
fn unlinks_are_finished_once() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(262, 26201).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (g, _) = dir::create(&mut a, d, OsStr::new("g"), 0o644).await.unwrap();
        let (h, _) = dir::create(&mut a, d, OsStr::new("h"), 0o644).await.unwrap();
        dir::link(&mut a, h, d, OsStr::new("h2")).await.unwrap();
        // h's name already went; g's did not.
        a.client.delete(&key::dirent_key(d, b"h"), WriteOptions::default()).await.unwrap();
        let r = IntentRecord {
            names: vec![name("g", file(g), None), name("h", file(h), None)],
            new_inodes: vec![],
            links: vec![link_before(&mut a, g).await, link_before(&mut a, h).await],
        };
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        let x = dir_lease::exclusive(&mut b, d).await.unwrap().expect("d");
        assert_eq!(named(&mut b, d, "g").await, None);
        assert!(!exists(&mut b, g).await, "the unlinked file was not reclaimed");
        assert_eq!(nlink(&mut b, h).await, 1);
        // Once more, as if the settler stopped before deleting the record.
        record(&mut b, d, 1, &r).await;
        settle::settle_dir(&mut b, d, x).await.expect("settle again");
        assert_eq!(nlink(&mut b, h).await, 1, "a second settlement moved the count again");
        assert_eq!(named(&mut b, d, "h2").await, Some(h));
        dir_lease::give_back(&b, d).await;
    });
}

/// A count another client moved since the batch (a link from another
/// directory) is left as it is: setting it to the batch's target would
/// reclaim a file that still has a name.
#[test]
fn a_count_moved_since_is_left() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(265, 26501).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (g, _) = dir::create(&mut a, d, OsStr::new("g"), 0o644).await.unwrap();
        // The batch unlinked g (count 1 -> 0); another client linked it from
        // the root since.
        let r = IntentRecord { names: vec![name("g", file(g), None)], new_inodes: vec![], links: vec![link_before(&mut a, g).await] };
        dir::link(&mut a, g, 1, OsStr::new("elsewhere")).await.unwrap();
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        assert_eq!(named(&mut b, d, "g").await, None);
        assert!(exists(&mut b, g).await, "a file named elsewhere was reclaimed");
        assert_eq!(named(&mut b, 1, "elsewhere").await, Some(g));
    });
}

/// A mkdir cut off before its name: finished, and the parent counts the
/// new subdirectory once.
#[test]
fn a_mkdir_is_finished_with_the_parent_count() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(263, 26301).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let before = nlink(&mut a, d).await;
        let sub = meta::alloc_inode(&mut a).await.unwrap();
        meta::put_new_inode(&mut a, sub, &meta::new_dir_meta(0o755, 0, 0)).await.unwrap();
        let r = IntentRecord {
            names: vec![name("sub", None, Some(DirentValue { child_inode: sub, file_type: DT_DIR }))],
            new_inodes: vec![IntentInode { ino: sub, is_dir: true }],
            links: vec![link_before(&mut a, d).await],
        };
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        assert_eq!(named(&mut b, d, "sub").await, Some(sub));
        assert_eq!(nlink(&mut b, d).await, before + 1);
    });
}

/// An rmdir settles first: a create the batch left unfinished lands, and the
/// directory is then not empty.
#[test]
fn rmdir_settles_before_it_checks() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(264, 26401).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let f = unnamed_file(&mut a).await;
        let r = IntentRecord { names: vec![name("f", None, file(f))], new_inodes: vec![IntentInode { ino: f, is_dir: false }], links: vec![] };
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        // Past the grace after the partition opened (EXCLUSIVE waits it out).
        compio::time::sleep(Duration::from_secs(5)).await;
        let e = dir::rmdir(&mut b, 1, OsStr::new("d")).await.expect_err("removed a directory a batch was filling");
        assert!(e.to_string().contains("ENOTEMPTY"), "{e:#}");
        assert_eq!(named(&mut b, d, "f").await, Some(f));
    });
}

/// A link the batch made of a file named elsewhere, cut off before its name,
/// while another client linked the file meanwhile: the count must cover every
/// name the file ends up with.
#[test]
fn a_link_cut_off_counts_every_name() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(266, 26601).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (g, _) = dir::create(&mut a, 1, OsStr::new("g"), 0o644).await.unwrap();
        let r = IntentRecord { names: vec![name("x", None, file(g))], new_inodes: vec![], links: vec![link_before(&mut a, g).await] };
        dir::link(&mut a, g, 1, OsStr::new("g2")).await.unwrap();
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        let names = [named(&mut b, 1, "g").await, named(&mut b, 1, "g2").await, named(&mut b, d, "x").await];
        let n = names.iter().filter(|v| **v == Some(g)).count() as u32;
        assert_eq!(nlink(&mut b, g).await, n, "names {names:?}");
    });
}

/// A rename that also links (net one name more), its count moved since: the
/// whole move stays undone, the old name kept, so the file is never left
/// with fewer names than its count.
#[test]
fn a_held_back_move_keeps_its_old_name() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(268, 26801).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (h, _) = dir::create(&mut a, d, OsStr::new("h"), 0o644).await.unwrap();
        let r = IntentRecord {
            names: vec![name("h", file(h), None), name("h_new", None, file(h)), name("h_link", None, file(h))],
            new_inodes: vec![],
            links: vec![link_before(&mut a, h).await],
        };
        dir::link(&mut a, h, 1, OsStr::new("elsewhere")).await.unwrap();
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        assert_eq!(named(&mut b, d, "h").await, Some(h), "the old name went with the new ones held back");
        assert_eq!(named(&mut b, d, "h_new").await, None);
        assert_eq!(nlink(&mut b, h).await, 2);
    });
}

/// An rmdir cut off before its name went: settled, an empty subdirectory
/// goes whole (name and inode); one another client put a name in since keeps
/// its name and what is in it.
#[test]
fn a_removed_subdirectory_goes_only_when_empty() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(267, 26701).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (empty, _) = dir::mkdir(&mut a, d, OsStr::new("empty"), 0o755).await.unwrap();
        let (full, _) = dir::mkdir(&mut a, d, OsStr::new("full"), 0o755).await.unwrap();
        let before = nlink(&mut a, d).await;
        let sub = |ino| Some(DirentValue { child_inode: ino, file_type: DT_DIR });
        let r = IntentRecord {
            names: vec![name("empty", sub(empty), None), name("full", sub(full), None)],
            new_inodes: vec![],
            links: vec![link_before(&mut a, d).await],
        };
        // Another client fills one after the holder checked them empty.
        let (f, _) = dir::create(&mut a, full, OsStr::new("f"), 0o644).await.unwrap();
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        compio::time::sleep(Duration::from_secs(5)).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        assert_eq!(named(&mut b, d, "full").await, Some(full), "a directory with a name in it lost its name");
        assert_eq!(named(&mut b, full, "f").await, Some(f));
        assert_eq!(named(&mut b, d, "empty").await, None);
        assert!(!exists(&mut b, empty).await, "the removed directory's inode was left");
        assert_eq!(nlink(&mut b, d).await, before - 1);
    });
}

fn dir_ent(ino: u64) -> Option<DirentValue> {
    Some(DirentValue { child_inode: ino, file_type: DT_DIR })
}

/// A rename of a subdirectory within the directory is a move, not a
/// removal: cut off before its names and after them, the subdirectory keeps
/// one name and its inode.
#[test]
fn a_renamed_subdirectory_is_moved_not_removed() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(269, 26901).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (s1, _) = dir::mkdir(&mut a, d, OsStr::new("s1"), 0o755).await.unwrap();
        let (s2, _) = dir::mkdir(&mut a, d, OsStr::new("s2"), 0o755).await.unwrap();
        let before = nlink(&mut a, d).await;
        let mv = |from: &str, to: &str, ino| vec![name(from, dir_ent(ino), None), name(to, None, dir_ent(ino))];
        // s1's names not written yet; s2's already moved.
        a.client.delete(&key::dirent_key(d, b"s2"), WriteOptions::default()).await.unwrap();
        a.client.put(&key::dirent_key(d, b"t2"), schema::encode_dirent(&DirentValue { child_inode: s2, file_type: DT_DIR }), WriteOptions::default()).await.unwrap();
        let ld = link_before(&mut a, d).await;
        record(&mut a, d, 1, &IntentRecord { names: mv("s1", "t1", s1), new_inodes: vec![], links: vec![ld.clone()] }).await;
        record(&mut a, d, 2, &IntentRecord { names: mv("s2", "t2", s2), new_inodes: vec![], links: vec![ld] }).await;
        let mut b = mount(&mgr).await;
        compio::time::sleep(Duration::from_secs(5)).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        for (old, new, ino) in [("s1", "t1", s1), ("s2", "t2", s2)] {
            assert!(exists(&mut b, ino).await, "the moved directory {new} lost its inode");
            assert_eq!(named(&mut b, d, new).await, Some(ino));
            assert_eq!(named(&mut b, d, old).await, None);
        }
        assert_eq!(nlink(&mut b, d).await, before);
    });
}

/// A directory renamed over an empty one that another client filled since:
/// the move stays undone whole, both directories keep their names.
#[test]
fn a_move_over_a_filled_directory_is_undone_whole() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(270, 27001).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (y, _) = dir::mkdir(&mut a, d, OsStr::new("a"), 0o755).await.unwrap();
        let (sub, _) = dir::mkdir(&mut a, d, OsStr::new("b"), 0o755).await.unwrap();
        let before = nlink(&mut a, d).await;
        let r = IntentRecord {
            names: vec![name("a", dir_ent(y), None), name("b", dir_ent(sub), dir_ent(y))],
            new_inodes: vec![],
            links: vec![link_before(&mut a, d).await],
        };
        let (f, _) = dir::create(&mut a, sub, OsStr::new("f"), 0o644).await.unwrap();
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        compio::time::sleep(Duration::from_secs(5)).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        assert_eq!(named(&mut b, d, "a").await, Some(y), "the moved directory lost its only name");
        assert_eq!(named(&mut b, d, "b").await, Some(sub));
        assert_eq!(named(&mut b, sub, "f").await, Some(f));
        assert_eq!(nlink(&mut b, d).await, before);
    });
}

/// A file renamed away and a new file created under its old name, the new
/// inode never written, while another client linked the first: the move
/// stays undone with the create, and the count covers every name.
#[test]
fn a_move_tied_to_a_lost_create_is_undone() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(271, 27101).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (h, _) = dir::create(&mut a, d, OsStr::new("p"), 0o644).await.unwrap();
        let lost = meta::alloc_inode(&mut a).await.unwrap();
        let r = IntentRecord {
            names: vec![name("q", None, file(h)), name("p", file(h), file(lost))],
            new_inodes: vec![IntentInode { ino: lost, is_dir: false }],
            links: vec![link_before(&mut a, h).await],
        };
        dir::link(&mut a, h, 1, OsStr::new("elsewhere")).await.unwrap();
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        let names = [named(&mut b, d, "p").await, named(&mut b, d, "q").await, named(&mut b, 1, "elsewhere").await];
        let n = names.iter().filter(|v| **v == Some(h)).count() as u32;
        assert_eq!(nlink(&mut b, h).await, n, "names {names:?}");
    });
}

/// A move with one more name than it removes, cut off after the count was
/// raised and some names written: finished, not held back over the names
/// already there.
#[test]
fn a_move_partly_written_is_finished() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(272, 27201).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (h, _) = dir::create(&mut a, d, OsStr::new("h1"), 0o644).await.unwrap();
        dir::link(&mut a, h, d, OsStr::new("h2")).await.unwrap();
        let r = IntentRecord {
            names: vec![
                name("h1", file(h), None),
                name("n1", None, file(h)),
                name("h2", file(h), None),
                name("n2", None, file(h)),
                name("n3", None, file(h)),
            ],
            new_inodes: vec![],
            links: vec![link_before(&mut a, h).await],
        };
        // The count raised, n1 and n2 written.
        meta::change_links(&mut a, h, 1).await.unwrap();
        for n in [&b"n1"[..], b"n2"] {
            a.client.put(&key::dirent_key(d, n), schema::encode_dirent(&DirentValue { child_inode: h, file_type: DT_REG }), WriteOptions::default()).await.unwrap();
        }
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        for n in ["n1", "n2", "n3"] {
            assert_eq!(named(&mut b, d, n).await, Some(h), "{n}");
        }
        for n in ["h1", "h2"] {
            assert_eq!(named(&mut b, d, n).await, None, "{n}");
        }
        assert_eq!(nlink(&mut b, h).await, 3);
    });
}

/// A removed subdirectory another client is filling keeps its name at once:
/// the settlement does not wait for that client's lease.
#[test]
fn a_filled_subdirectory_does_not_hold_the_settlement() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(273, 27301).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (sub, _) = dir::mkdir(&mut a, d, OsStr::new("s"), 0o755).await.unwrap();
        let before = nlink(&mut a, d).await;
        let r = IntentRecord { names: vec![name("s", dir_ent(sub), None)], new_inodes: vec![], links: vec![link_before(&mut a, d).await] };
        record(&mut a, d, 1, &r).await;
        compio::time::sleep(Duration::from_secs(6)).await;
        // Another client changing it now holds its DIR_MUTATE.
        let mut c = mount(&mgr).await;
        dir::create(&mut c, sub, OsStr::new("f"), 0o644).await.unwrap();
        let mut b = mount(&mgr).await;
        let t = std::time::Instant::now();
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        assert!(t.elapsed() < Duration::from_secs(3), "the settlement waited {:?} for the subdirectory's lease", t.elapsed());
        assert_eq!(named(&mut b, d, "s").await, Some(sub));
    });
}

/// A removal whose name went but whose inode stayed: the empty directory's
/// inode is deleted.
#[test]
fn a_removed_subdirectory_left_without_its_name_is_deleted() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(274, 27401).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (sub, _) = dir::mkdir(&mut a, d, OsStr::new("s"), 0o755).await.unwrap();
        let before = nlink(&mut a, d).await;
        a.client.delete(&key::dirent_key(d, b"s"), WriteOptions::default()).await.unwrap();
        let r = IntentRecord { names: vec![name("s", dir_ent(sub), None)], new_inodes: vec![], links: vec![link_before(&mut a, d).await] };
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        compio::time::sleep(Duration::from_secs(5)).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        assert!(!exists(&mut b, sub).await, "the removed directory's inode was left");
        assert_eq!(nlink(&mut b, d).await, before - 1);
    });
}

/// A rename onto a name another client took since: the move stays undone
/// whole, the file keeps its old name.
#[test]
fn a_move_onto_a_taken_name_is_undone() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(275, 27501).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (h, _) = dir::create(&mut a, d, OsStr::new("p"), 0o644).await.unwrap();
        let r = IntentRecord { names: vec![name("p", file(h), None), name("q", None, file(h))], new_inodes: vec![], links: vec![link_before(&mut a, h).await] };
        let (other, _) = dir::create(&mut a, d, OsStr::new("q"), 0o644).await.unwrap();
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        assert_eq!(named(&mut b, d, "p").await, Some(h), "the file lost its only name");
        assert_eq!(named(&mut b, d, "q").await, Some(other));
        assert_eq!(nlink(&mut b, h).await, 1);
    });
}

/// An unlink whose name went and whose count was lowered, the file linked
/// again from elsewhere since (its count back at the value before): the
/// count is not lowered a second time.
#[test]
fn a_count_lowered_and_raised_again_is_left() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(276, 27601).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (f, _) = dir::create(&mut a, d, OsStr::new("x"), 0o644).await.unwrap();
        dir::link(&mut a, f, 1, OsStr::new("y")).await.unwrap();
        let r = IntentRecord { names: vec![name("x", file(f), None)], new_inodes: vec![], links: vec![link_before(&mut a, f).await] };
        // The batch removed x and lowered the count; another client then
        // linked the file again.
        a.client.delete(&key::dirent_key(d, b"x"), WriteOptions::default()).await.unwrap();
        meta::change_links(&mut a, f, -1).await.unwrap();
        dir::link(&mut a, f, 1, OsStr::new("z")).await.unwrap();
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        let names = [named(&mut b, 1, "y").await, named(&mut b, 1, "z").await];
        let n = names.iter().filter(|v| **v == Some(f)).count() as u32;
        assert!(exists(&mut b, f).await, "a file with names was reclaimed");
        assert!(nlink(&mut b, f).await >= n, "count {} below {n} names", nlink(&mut b, f).await);
    });
}

/// The ABA again, with the link from a client whose clock is behind and a
/// writer's flush putting back the ctime it read: the count is still not
/// lowered a second time, every count change writing a ctime after the
/// stored one.
#[test]
fn a_count_raised_back_by_a_slow_clock_is_left() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(277, 27701).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (f, _) = dir::create(&mut a, d, OsStr::new("x"), 0o644).await.unwrap();
        dir::link(&mut a, f, 1, OsStr::new("y")).await.unwrap();
        let r = IntentRecord { names: vec![name("x", file(f), None)], new_inodes: vec![], links: vec![link_before(&mut a, f).await] };
        // A writer's copy of the inode as it was.
        let stale = schema::decode_inode_meta(&a.kv_get_opt(&key::inode_key(f)).await.unwrap().unwrap()).unwrap();
        a.client.delete(&key::dirent_key(d, b"x"), WriteOptions::default()).await.unwrap();
        meta::change_links(&mut a, f, -1).await.unwrap();
        meta::NOW_TS_TEST_SKEW_SECS.store(-3600, std::sync::atomic::Ordering::Relaxed);
        let linked = dir::link(&mut a, f, 1, OsStr::new("z")).await;
        meta::NOW_TS_TEST_SKEW_SECS.store(0, std::sync::atomic::Ordering::Relaxed);
        linked.unwrap();
        meta::put_inode(&mut a, f, &stale).await.unwrap();
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        let names = [named(&mut b, 1, "y").await, named(&mut b, 1, "z").await];
        let n = names.iter().filter(|v| **v == Some(f)).count() as u32;
        assert!(nlink(&mut b, f).await >= n, "count {} below {n} names", nlink(&mut b, f).await);
    });
}

/// A new inode a settler already tombstoned (then deposed, its reclaim not
/// done) is gone to the next settler: no name is given to it.
#[test]
fn a_tombstoned_new_inode_is_not_named() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(278, 27801).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let f = unnamed_file(&mut a).await;
        a.client.put(&key::unlink_tombstone_key(f), b"1".to_vec(), WriteOptions::default()).await.unwrap();
        let r = IntentRecord { names: vec![name("p", None, file(f))], new_inodes: vec![IntentInode { ino: f, is_dir: false }], links: vec![] };
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        assert_eq!(named(&mut b, d, "p").await, None, "a name given to an inode being reclaimed");
    });
}

/// An unlink cut off after its count reached zero, before its tombstone:
/// the file is reclaimed.
#[test]
fn a_count_at_zero_is_reclaimed() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(279, 27901).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let (f, _) = dir::create(&mut a, d, OsStr::new("x"), 0o644).await.unwrap();
        let r = IntentRecord { names: vec![name("x", file(f), None)], new_inodes: vec![], links: vec![link_before(&mut a, f).await] };
        a.client.delete(&key::dirent_key(d, b"x"), WriteOptions::default()).await.unwrap();
        meta::change_links(&mut a, f, -1).await.unwrap();
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        compio::time::sleep(Duration::from_secs(5)).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        assert!(!exists(&mut b, f).await, "a file with no name and no count was left");
    });
}

/// A new subdirectory whose name another client took: its group stays
/// undone and its inode is deleted.
#[test]
fn an_unnamed_new_subdirectory_is_deleted() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(280, 28001).await;
        let mut a = mount(&mgr).await;
        let (d, _) = dir::mkdir(&mut a, 1, OsStr::new("d"), 0o755).await.unwrap();
        let sub = meta::alloc_inode(&mut a).await.unwrap();
        meta::put_new_inode(&mut a, sub, &meta::new_dir_meta(0o755, 0, 0)).await.unwrap();
        let r = IntentRecord {
            names: vec![name("s", None, Some(DirentValue { child_inode: sub, file_type: DT_DIR }))],
            new_inodes: vec![IntentInode { ino: sub, is_dir: true }],
            links: vec![link_before(&mut a, d).await],
        };
        let (other, _) = dir::create(&mut a, d, OsStr::new("s"), 0o644).await.unwrap();
        record(&mut a, d, 1, &r).await;
        let mut b = mount(&mgr).await;
        compio::time::sleep(Duration::from_secs(5)).await;
        dir::create(&mut b, d, OsStr::new("next"), 0o644).await.expect("a create after settling");
        assert_eq!(named(&mut b, d, "s").await, Some(other));
        assert!(!exists(&mut b, sub).await, "the unnamed new directory was left");
    });
}
