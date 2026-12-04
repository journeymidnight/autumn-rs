//! Striped files written in place (`schema::FileStripe`): every new file is
//! striped, its first unit beside its inode and the others spread over the
//! lanes from `ino % lanes`, and the write path keeps a striped file's bytes
//! right through overwrites, appends from inside a unit, sparse writes, shrinks
//! and grows, also with the first unit split away from its inode. Keys that
//! landed past the size are bounded by `reach`: a grow removes them first and
//! a reclaim deletes up to it. And `convert_v7` turns a schema-5 tree into one
//! this build mounts, again after an interrupted run.
//!
//! Driven through `FsState`; no kernel involved.

mod support;

use std::time::Duration;

use autumn_client::{ClusterClient, WriteOptions};
use autumn_rpc::client::RpcClient;

use autumn_fs::convert_v7::{self, InodeMetaV5, Report};
use autumn_fs::schema::{self, DirentValue, StripeLayout, DT_REG, MAX_EXTENT, ROOT_INO};
use autumn_fs::state::FsState;
use autumn_fs::write::FlushReport;
use autumn_fs::{dir, extent, key, meta, read, write};

use support::*;

const MIB: u64 = 1 << 20;
const UNIT: u64 = MAX_EXTENT as u64;

async fn boot(base: u16) -> (std::net::SocketAddr, Vec<tempfile::TempDir>) {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let mut dirs = Vec::new();
    let (n1, n2) = (pick_addr(), pick_addr());
    for (addr, id) in [(n1, 1), (n2, 2)] {
        let dir = tempfile::tempdir().expect("node dir");
        start_extent_node(addr, dir.path().to_path_buf(), id);
        dirs.push(dir);
    }
    let mgr = RpcClient::connect(mgr_addr).await.unwrap();
    register_two_nodes(&mgr, n1, n2, base).await;
    let (log, row, meta) = create_three_streams(&mgr).await;
    upsert_partition(&mgr, base as u64 * 100 + 1, log, row, meta, b"", b"\xff\xff\xff\xff").await;
    let ps_addr = pick_addr();
    start_partition_server(base as u64, mgr_addr, ps_addr);
    compio::time::sleep(Duration::from_millis(1500)).await;
    let _ = RpcClient::connect(ps_addr).await.unwrap();
    create_namespaces(mgr_addr, &["fs"]).await;
    drop(ClusterClient::connect_raw(&mgr_addr.to_string()).await.expect("connect"));
    (mgr_addr, dirs)
}

async fn mount(mgr_addr: std::net::SocketAddr) -> FsState {
    let mut state = FsState::new(&mgr_addr.to_string()).await.expect("FsState::new");
    meta::ensure_root(&mut state).await.expect("ensure_root");
    state
}

fn pattern(seed: u64, len: usize) -> Vec<u8> {
    (0..len).map(|i| ((i as u64).wrapping_mul(2654435761).wrapping_add(seed) >> 7) as u8).collect()
}

/// Write `data` at `off` in 1 MiB calls, then flush as a close does.
async fn put(state: &mut FsState, ino: u64, off: u64, data: &[u8]) {
    for (i, c) in data.chunks(MIB as usize).enumerate() {
        write::write(state, ino, (off + i as u64 * MIB) as i64, c).await.expect("write");
    }
    write::flush_inode(state, ino, FlushReport::ToApplication).await.expect("flush");
}

fn apply(model: &mut Vec<u8>, off: u64, data: &[u8]) {
    let end = off as usize + data.len();
    if model.len() < end {
        model.resize(end, 0);
    }
    model[off as usize..end].copy_from_slice(data);
}

/// The file as this state and a fresh one read it.
async fn check(state: &mut FsState, mgr_addr: std::net::SocketAddr, ino: u64, model: &[u8], what: &str) {
    let got = read::read(state, ino, 0, model.len() as u32 + 4096).await.expect("read");
    assert!(got == model, "{what}: this session reads {} bytes, first difference at {:?}", got.len(), first_diff(&got, model));
    let mut fresh = mount(mgr_addr).await;
    let got = read::read(&mut fresh, ino, 0, model.len() as u32 + 4096).await.expect("read fresh");
    assert!(got == model, "{what}: a fresh session reads {} bytes, first difference at {:?}", got.len(), first_diff(&got, model));
}

fn first_diff(a: &[u8], b: &[u8]) -> Option<usize> {
    (0..a.len().max(b.len())).find(|&i| a.get(i) != b.get(i))
}

async fn stored(state: &mut FsState, ino: u64) -> schema::InodeMeta {
    let raw = state.kv_get(&key::inode_key(ino)).await.expect("inode");
    schema::decode_inode_meta(&raw).expect("decode")
}

async fn create(state: &mut FsState, name: &str) -> u64 {
    dir::create(state, ROOT_INO, name.as_ref(), 0o644).await.expect("create").0
}

#[test]
fn a_new_file_s_first_unit_is_beside_its_inode_and_the_rest_on_lanes() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot(231).await;
        let mut state = mount(mgr_addr).await;
        let mut hashes = std::collections::BTreeSet::new();
        for i in 0..12 {
            let ino = create(&mut state, &format!("small{i}")).await;
            let data = pattern(i, 260_000);
            put(&mut state, ino, 0, &data).await;
            let s = stored(&mut state, ino).await.stripe.expect("a new file is striped");
            assert_eq!((s.lanes, s.unit_bytes, s.first_lane), (24, MAX_EXTENT as u32, (ino % 24) as u8));
            assert_eq!(state.kv_get(&key::first_unit_key(ino)).await.expect("first unit"), data, "file {i}'s one extent");
            hashes.insert(key::meta_hash(ino));
            // Nothing on a lane, nothing in the single-partition layout.
            let lane0 = key::extent_key_striped(ino, 0, 24, MAX_EXTENT as u32, s.first_lane);
            assert!(state.kv_get_opt(&lane0).await.expect("probe").is_none(), "file {i}'s first unit is on a lane");
            let (legacy, _) = state.kv_range_page(&key::extent_prefix(ino), &key::extent_prefix(ino), 16).await.expect("scan");
            assert!(legacy.iter().all(|k| key::parse_extent_key(k).is_none()), "file {i} wrote unstriped keys");
        }
        assert!(hashes.len() >= 10, "12 one-unit files in {} hash runs: {hashes:?}", hashes.len());

        // A two-unit file: the second unit on the lane after its first lane.
        let ino = create(&mut state, "two").await;
        let data = pattern(99, (UNIT + 5) as usize);
        put(&mut state, ino, 0, &data).await;
        let s = stored(&mut state, ino).await.stripe.unwrap();
        assert_eq!(state.kv_get(&key::first_unit_key(ino)).await.expect("first unit"), &data[..UNIT as usize]);
        let k1 = key::extent_key_striped(ino, UNIT, 24, MAX_EXTENT as u32, s.first_lane);
        assert_eq!(k1[1], ((ino + 1) % 24) as u8);
        assert_eq!(state.kv_get(&k1).await.expect("second unit"), &data[UNIT as usize..]);
    });
}

/// The partition holding the wire key `key`.
async fn part_of(mgr: &RpcClient, key: &[u8]) -> u64 {
    let regions = get_regions(mgr).await;
    regions
        .regions
        .iter()
        .find(|(_, r)| {
            let rg = r.rg.as_ref().expect("range");
            rg.start_key.as_slice() <= key && (rg.end_key.is_empty() || key < rg.end_key.as_slice())
        })
        .map(|(id, _)| *id)
        .expect("a partition holds the key")
}

#[test]
fn a_file_split_from_its_first_unit_reads_and_writes_as_before() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot(238).await;
        let mut state = mount(mgr_addr).await;
        let ino = create(&mut state, "f").await;
        let mut model = pattern(20, (UNIT + 3 * MIB) as usize);
        put(&mut state, ino, 0, &model).await;

        // Cut exactly between the inode and its first unit.
        let mut cut = b"fs/".to_vec();
        cut.extend_from_slice(&key::first_unit_key(ino));
        let mgr = RpcClient::connect(mgr_addr).await.unwrap();
        let mut inode_wire = b"fs/".to_vec();
        inode_wire.extend_from_slice(&key::inode_key(ino));
        let part = part_of(&mgr, &cut).await;
        let admin = ClusterClient::connect_admin(&mgr_addr.to_string()).await.expect("admin");
        admin.split_at(part, Some(cut.clone())).await.expect("split");
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while part_of(&mgr, &cut).await == part_of(&mgr, &inode_wire).await {
            assert!(std::time::Instant::now() < deadline, "the split did not land");
            compio::time::sleep(Duration::from_millis(200)).await;
        }

        // A fresh session reads it, then the first unit is rewritten in place,
        // shrunk into and grown, all through the partition the inode is not in.
        let mut b = mount(mgr_addr).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            match read::read(&mut b, ino, 0, model.len() as u32 + 10).await {
                Ok(got) if got == model => break,
                r => {
                    assert!(std::time::Instant::now() < deadline, "the right child never served: {:?}", r.map(|g| g.len()));
                    compio::time::sleep(Duration::from_millis(300)).await;
                }
            }
        }
        let data = pattern(21, 4096);
        put(&mut b, ino, 100, &data).await;
        apply(&mut model, 100, &data);
        check(&mut b, mgr_addr, ino, &model, "a rewrite of the split-off first unit").await;
        let first = b.kv_get(&key::first_unit_key(ino)).await.expect("first unit");
        assert!(first == model[..UNIT as usize], "the first unit is not at the split-off key");
        write::truncate(&mut b, ino, 5000).await.expect("shrink");
        model.truncate(5000);
        check(&mut b, mgr_addr, ino, &model, "a shrink into the first unit").await;
        dir::unlink(&mut b, ROOT_INO, "f".as_ref()).await.expect("unlink");
        assert!(b.kv_get_opt(&key::first_unit_key(ino)).await.expect("probe").is_none(), "the first unit outlived the reclaim");
    });
}

#[test]
fn a_striped_file_keeps_its_bytes_through_every_kind_of_write() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot(232).await;
        let mut state = mount(mgr_addr).await;
        let ino = create(&mut state, "f").await;
        let mut model = Vec::new();

        let first = pattern(1, (2 * UNIT + 3 * MIB + 123) as usize);
        put(&mut state, ino, 0, &first).await;
        apply(&mut model, 0, &first);
        check(&mut state, mgr_addr, ino, &model, "sequential").await;
        let s = stored(&mut state, ino).await.stripe.expect("striped");
        assert_eq!(s.key(ino, 0), key::first_unit_key(ino));
        for k in 1..3u64 {
            assert_eq!(s.key(ino, k * UNIT)[1], ((s.first_lane as u64 + k) % 24) as u8, "unit {k}'s lane");
        }

        for (seed, off, len) in [
            (2, UNIT - 100, 300),             // across a unit boundary
            (3, 3 * MIB, 10),                 // inside a unit
            (4, model.len() as u64, 5000),    // append from inside a unit
            (5, 5 * UNIT + 7, 1000),          // sparse, past the end
            (6, 4 * UNIT, UNIT as usize + 9), // a whole unit inside the hole, and on
        ] {
            let data = pattern(seed, len as usize);
            put(&mut state, ino, off, &data).await;
            apply(&mut model, off, &data);
            check(&mut state, mgr_addr, ino, &model, &format!("write {seed}")).await;
        }

        // Shrink into a unit, then grow over what was cut.
        write::truncate(&mut state, ino, UNIT + 5).await.expect("shrink");
        model.truncate((UNIT + 5) as usize);
        check(&mut state, mgr_addr, ino, &model, "shrink").await;
        let old_size = UNIT * 5 + 7 + 1000;
        assert!(stored(&mut state, ino).await.stripe.unwrap().reach >= old_size, "the shrink's commit gave up its bound");
        write::truncate(&mut state, ino, 4 * UNIT).await.expect("grow");
        model.resize((4 * UNIT) as usize, 0);
        check(&mut state, mgr_addr, ino, &model, "grow").await;
        assert!(stored(&mut state, ino).await.stripe.unwrap().reach < old_size, "the cleaned bound was not lowered");
        let data = pattern(7, (2 * MIB) as usize);
        put(&mut state, ino, 4 * UNIT - MIB, &data).await;
        apply(&mut model, 4 * UNIT - MIB, &data);
        check(&mut state, mgr_addr, ino, &model, "write across the end").await;

        // A stream starting inside a unit: its first buffer ends at the unit.
        let data = pattern(8, (2 * UNIT + 3 * MIB) as usize);
        put(&mut state, ino, 3 * UNIT + 100, &data).await;
        apply(&mut model, 3 * UNIT + 100, &data);
        check(&mut state, mgr_addr, ino, &model, "a stream from inside a unit").await;
    });
}

/// A shrink whose extents past the new size are still there, as a crash right
/// after its commit leaves them.
async fn crashed_shrink(state: &mut FsState, ino: u64, to: u64) {
    let mut m = stored(state, ino).await;
    let s = m.stripe.as_mut().expect("striped");
    s.reach = s.keys_end(m.size);
    m.size = to;
    state.kv_put(&key::inode_key(ino), &schema::encode_inode_meta(&m)).await.expect("put inode");
}

#[test]
fn leftovers_of_an_unfinished_shrink_never_show_and_are_reclaimed() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot(233).await;
        let mut state = mount(mgr_addr).await;
        let old = pattern(9, (2 * UNIT + MIB) as usize);

        // A grow by truncate.
        let a = create(&mut state, "a").await;
        put(&mut state, a, 0, &old).await;
        crashed_shrink(&mut state, a, MIB + 3).await;
        let mut b = mount(mgr_addr).await;
        write::truncate(&mut b, a, old.len() as u64).await.expect("grow");
        let mut model = old[..(MIB + 3) as usize].to_vec();
        model.resize(old.len(), 0);
        check(&mut b, mgr_addr, a, &model, "grown by truncate").await;

        // A grow by an append that is not sparse.
        let c = create(&mut state, "c").await;
        put(&mut state, c, 0, &old).await;
        crashed_shrink(&mut state, c, MIB + 3).await;
        let mut b = mount(mgr_addr).await;
        put(&mut b, c, MIB + 3, b"tail").await;
        write::truncate(&mut b, c, old.len() as u64).await.expect("grow");
        let mut model = old[..(MIB + 3) as usize].to_vec();
        model.extend_from_slice(b"tail");
        model.resize(old.len(), 0);
        check(&mut b, mgr_addr, c, &model, "grown by an append").await;

        // A reclaim deletes up to the bound.
        let d = create(&mut state, "d").await;
        put(&mut state, d, 0, &old).await;
        crashed_shrink(&mut state, d, 10).await;
        let s = stored(&mut state, d).await.stripe.unwrap();
        let mut b = mount(mgr_addr).await;
        dir::unlink(&mut b, ROOT_INO, "d".as_ref()).await.expect("unlink");
        for u in 0..3 {
            assert!(b.kv_get_opt(&s.key(d, u * UNIT)).await.expect("probe").is_none(), "unit {u} outlived the reclaim");
        }
        assert!(b.kv_get_opt(&key::inode_key(d)).await.expect("probe").is_none());
    });
}

#[test]
fn extents_landed_before_their_size_are_bounded() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot(235).await;
        let landed = pattern(14, (2 * UNIT + MIB) as usize);
        // A writer lands extents and stops before it publishes the size, as a
        // crash between a flush and the close leaves it.
        let lost = |name: &'static str| {
            let landed = landed.clone();
            async move {
                let mut state = mount(mgr_addr).await;
                let ino = create(&mut state, name).await;
                write::write(&mut state, ino, 0, b"x").await.expect("write");
                extent::write_region(&mut state, ino, 0, &landed, landed.len() as u64).await.expect("land");
                assert_eq!(stored(&mut state, ino).await.size, 0, "the size went out");
                ino
            }
        };
        let a = lost("a").await;
        let mut b = mount(mgr_addr).await;
        write::truncate(&mut b, a, landed.len() as u64).await.expect("grow");
        check(&mut b, mgr_addr, a, &vec![0; landed.len()], "a grow over unpublished extents").await;

        let c = lost("c").await;
        let s = stored(&mut b, c).await.stripe.unwrap();
        dir::unlink(&mut b, ROOT_INO, "c".as_ref()).await.expect("unlink");
        for u in 0..3 {
            assert!(b.kv_get_opt(&s.key(c, u * UNIT)).await.expect("probe").is_none(), "unit {u} leaked");
        }

        // The same through a pipelined append (a full buffer, the mount's path).
        autumn_fs::params().write_buf_extents.set(2);
        let mut state = mount(mgr_addr).await;
        state.pipelined_writes = true;
        let d = create(&mut state, "d").await;
        for (i, c) in landed.chunks(MIB as usize).enumerate() {
            write::write(&mut state, d, i as i64 * MIB as i64, c).await.expect("write");
        }
        write::drain_pending(&mut state, d).await.expect("drain");
        assert_eq!(stored(&mut state, d).await.size, 0, "the size went out");
        drop(state);
        let s = stored(&mut b, d).await.stripe.unwrap();
        dir::unlink(&mut b, ROOT_INO, "d".as_ref()).await.expect("unlink");
        for u in 0..3 {
            assert!(b.kv_get_opt(&s.key(d, u * UNIT)).await.expect("probe").is_none(), "pipelined unit {u} leaked");
        }
    });
}

#[test]
fn a_reclaim_deletes_what_another_mount_wrote() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot(236).await;
        let mut a = mount(mgr_addr).await;
        let ino = create(&mut a, "f").await;
        put(&mut a, ino, 0, &pattern(15, MIB as usize)).await;
        // A still has the 1 MiB file cached; B makes it three units long.
        let mut b = mount(mgr_addr).await;
        put(&mut b, ino, MIB, &pattern(16, (2 * UNIT) as usize)).await;
        let s = stored(&mut b, ino).await.stripe.unwrap();
        dir::unlink(&mut a, ROOT_INO, "f".as_ref()).await.expect("unlink");
        for u in 0..3 {
            assert!(b.kv_get_opt(&s.key(ino, u * UNIT)).await.expect("probe").is_none(), "unit {u} leaked");
        }
    });
}

#[test]
fn a_rewrite_behind_a_pipelined_flush_waits_for_it() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot(237).await;
        let mut state = mount(mgr_addr).await;
        state.pipelined_writes = true;
        let ino = create(&mut state, "f").await;
        // A full buffer goes out as a pipelined flush and leaves the buffer
        // empty; a rewrite of its first unit follows with nothing between.
        let first = pattern(17, autumn_fs::schema::write_buf_cap());
        for (i, c) in first.chunks(MIB as usize).enumerate() {
            write::write(&mut state, ino, i as i64 * MIB as i64, c).await.expect("write");
        }
        let again = pattern(18, (UNIT - 4096) as usize);
        write::write(&mut state, ino, 4096, &again).await.expect("rewrite");
        write::flush_inode(&mut state, ino, FlushReport::ToApplication).await.expect("flush");
        let mut model = first.clone();
        apply(&mut model, 4096, &again);
        check(&mut state, mgr_addr, ino, &model, "a rewrite behind a pipelined flush").await;
    });
}

fn v5_inode(mode: u32, size: u64, stripe: Option<StripeLayout>) -> Vec<u8> {
    let m = InodeMetaV5 {
        mode,
        uid: 0,
        gid: 0,
        size,
        nlink: if mode & meta::S_IFDIR != 0 { 2 } else { 1 },
        atime_secs: 1,
        atime_nsecs: 0,
        mtime_secs: 1,
        mtime_nsecs: 0,
        ctime_secs: 1,
        ctime_nsecs: 0,
        inline_data: None,
        symlink_target: None,
        stripe,
        generation: 1,
        segments: None,
    };
    autumn_rpc::partition_rpc::rkyv_encode(&m).to_vec()
}

#[test]
fn a_schema_5_tree_converts_and_an_interrupted_run_finishes() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr_addr, _dirs) = boot(234).await;
        let fs = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("connect");
        let kv = |k: Vec<u8>, v: Vec<u8>| {
            let fs = &fs;
            async move { fs.put(&k, v, WriteOptions::default()).await.expect("put") }
        };
        let gone = |k: Vec<u8>| {
            let fs = &fs;
            async move { fs.get(&k).await.unwrap().is_none() }
        };
        let dirent = |ino, t| schema::encode_dirent(&DirentValue { child_inode: ino, file_type: t });
        let geom = StripeLayout { lanes: 4, unit_bytes: MAX_EXTENT as u32 };
        let v5_first = |ino| key::extent_key_striped(ino, 0, 4, MAX_EXTENT as u32, 0);
        kv(key::schema_version_key(), 5u64.to_be_bytes().to_vec()).await;
        kv(key::inode_key_v5(ROOT_INO), v5_inode(meta::S_IFDIR | 0o755, 0, None)).await;

        // A single-partition file and a striped one as schema 5 wrote them.
        let legacy = pattern(11, (UNIT + 5) as usize);
        kv(key::inode_key_v5(100), v5_inode(meta::S_IFREG | 0o644, legacy.len() as u64, None)).await;
        kv(key::extent_key(100, 0), legacy[..UNIT as usize].to_vec()).await;
        kv(key::extent_key(100, UNIT), legacy[UNIT as usize..].to_vec()).await;
        let striped = pattern(12, (2 * UNIT + 77) as usize);
        kv(key::inode_key_v5(101), v5_inode(meta::S_IFREG | 0o644, striped.len() as u64, Some(geom.clone()))).await;
        for (k, c) in striped.chunks(UNIT as usize).enumerate() {
            kv(key::extent_key_striped(101, k as u64 * UNIT, 4, MAX_EXTENT as u32, 0), c.to_vec()).await;
        }
        // An interrupted run: 102 put at its new key with the old not yet
        // deleted, 103 done.
        for ino in [102, 103] {
            let v5 = v5_inode(meta::S_IFREG | 0o644, 0, None);
            kv(key::inode_key(ino), convert_v7::convert_value(&v5).unwrap()).await;
            if ino == 102 {
                kv(key::inode_key_v5(ino), v5).await;
            }
        }
        // Striped files a run stopped on: 106's first unit copied and the lane
        // key not yet deleted, 107's moved with its inode not yet converted.
        let small = pattern(22, 3000);
        for ino in [106, 107] {
            kv(key::inode_key_v5(ino), v5_inode(meta::S_IFREG | 0o644, small.len() as u64, Some(geom.clone()))).await;
            kv(key::first_unit_key(ino), small.clone()).await;
        }
        kv(v5_first(106), small.clone()).await;
        for (name, ino) in [("legacy", 100), ("striped", 101), ("half", 102), ("done", 103), ("copied", 106), ("moved", 107)] {
            kv(key::dirent_key(ROOT_INO, name.as_bytes()), dirent(ino, DT_REG)).await;
        }

        let mut refused = FsState::new(&mgr_addr.to_string()).await.expect("FsState::new");
        let e = meta::ensure_root(&mut refused).await.expect_err("schema 5 mounts");
        assert!(format!("{e:#}").contains("fs-v7"), "{e:#}");

        // 0.4.x kept the tree's inode counter only as a lagging hint; the
        // managers' counter (5000 here) is what was handed out.
        kv(key::next_inode_key(), 50u64.to_be_bytes().to_vec()).await;
        let counter = || async { u64::from_be_bytes(fs.get(&key::next_inode_key()).await.unwrap().unwrap().try_into().unwrap()) };

        let dry = convert_v7::convert(&fs, 4, true, Some(5000)).await.expect("dry run");
        assert_eq!(dry, Report { stamp: Some(5), inodes: 6, first_units: 3, first_unit_bytes: UNIT + 2 * 3000, inode_counter: Some(5000) });
        assert!(!gone(key::inode_key_v5(100)).await && !gone(v5_first(101)).await, "the dry run wrote");
        assert_eq!(counter().await, 50, "the dry run raised the inode counter");

        let done = convert_v7::convert(&fs, 4, false, Some(5000)).await.expect("convert");
        assert_eq!(done, Report { stamp: Some(5), inodes: 6, first_units: 2, first_unit_bytes: UNIT + 3000, inode_counter: Some(5000) });
        assert_eq!(counter().await, 5000);
        for ino in [ROOT_INO, 100, 101, 102, 103, 106, 107] {
            assert!(gone(key::inode_key_v5(ino)).await, "inode {ino}'s schema-5 key is left");
        }
        for ino in [101, 106] {
            assert!(gone(v5_first(ino)).await, "inode {ino}'s first unit is left on its lane");
        }
        assert_eq!(fs.get(&key::first_unit_key(101)).await.unwrap().unwrap(), &striped[..UNIT as usize]);

        let mut state = mount(mgr_addr).await;
        let ino = meta::alloc_inode(&mut state).await.expect("alloc");
        assert!(ino >= 5000, "inode {ino} may have been handed out by the managers");
        let (_, at) = dir::lookup(&mut state, ROOT_INO, "striped".as_ref()).await.expect("lookup");
        assert_eq!(at.stripe.as_ref().map(|s| (s.lanes, s.first_lane)), Some((4, 0)));
        let got = read::read(&mut state, 100, 0, legacy.len() as u32 + 10).await.expect("read legacy");
        assert!(got == legacy, "the single-partition file reads differently");
        let got = read::read(&mut state, 101, 0, striped.len() as u32 + 10).await.expect("read striped");
        assert!(got == striped, "the striped file reads differently");
        for ino in [106, 107] {
            assert_eq!(read::read(&mut state, ino, 0, 4000).await.expect("read"), small, "file {ino}");
        }

        // A file striped before the conversion is written in place, its first
        // unit beside the inode and the rest on the lanes it had.
        let mut model = striped.clone();
        let data = pattern(13, 4096);
        put(&mut state, 101, UNIT + 100, &data).await;
        apply(&mut model, UNIT + 100, &data);
        put(&mut state, 101, 10, &data).await;
        apply(&mut model, 10, &data);
        check(&mut state, mgr_addr, 101, &model, "after the conversion").await;
        assert!(state.kv_get_opt(&key::extent_key_striped(101, UNIT, 4, MAX_EXTENT as u32, 0)).await.unwrap().is_some());
        assert!(gone(v5_first(101)).await, "a write put the first unit back on its lane");

        // A rerun never lowers the counter.
        let again = convert_v7::convert(&fs, 4, false, Some(4000)).await.expect("convert again");
        let at = counter().await;
        assert!(at > 5000, "the counter went back to {at}");
        assert_eq!(again, Report { stamp: Some(schema::SCHEMA_VERSION), inode_counter: Some(at), ..Report::default() });

        // A schema-5 client that kept running writes an old inode: a rerun
        // still finds and converts it.
        kv(key::inode_key_v5(104), v5_inode(meta::S_IFREG | 0o644, 0, None)).await;
        let late = convert_v7::convert(&fs, 4, false, None).await.expect("convert a late one");
        assert_eq!(late, Report { stamp: Some(schema::SCHEMA_VERSION), inodes: 1, ..Report::default() });
        assert!(fs.get(&key::inode_key(104)).await.unwrap().is_some());

        // An old key beside a different new one: the new one is kept.
        let newer = fs.get(&key::inode_key(103)).await.unwrap().unwrap();
        kv(key::inode_key_v5(103), v5_inode(meta::S_IFREG | 0o644, 999, None)).await;
        let e = convert_v7::convert(&fs, 4, false, None).await.expect_err("overwrote a newer inode");
        assert!(format!("{e:#}").contains("by hand"), "{e:#}");
        assert_eq!(fs.get(&key::inode_key(103)).await.unwrap().unwrap(), newer);
        fs.delete(&key::inode_key_v5(103), WriteOptions::default()).await.unwrap();

        // A first unit at both keys with different bytes: neither is dropped.
        kv(key::inode_key_v5(108), v5_inode(meta::S_IFREG | 0o644, 3000, Some(geom.clone()))).await;
        kv(key::first_unit_key(108), small.clone()).await;
        kv(v5_first(108), pattern(23, 3000)).await;
        let e = convert_v7::convert(&fs, 4, false, None).await.expect_err("dropped one of two first units");
        assert!(format!("{e:#}").contains("by hand"), "{e:#}");
        assert_eq!(fs.get(&key::first_unit_key(108)).await.unwrap().unwrap(), small);
        assert!(!gone(v5_first(108)).await && !gone(key::inode_key_v5(108)).await);
        fs.delete(&v5_first(108), WriteOptions::default()).await.unwrap();
        convert_v7::convert(&fs, 4, false, None).await.expect("convert once the stale one is gone");
        assert!(gone(key::inode_key_v5(108)).await);

        // At stamp 7 an inode that will not convert (a different schema-7 one
        // exists) stops the run before its first unit moves.
        kv(key::inode_key_v5(111), v5_inode(meta::S_IFREG | 0o644, 3000, Some(geom.clone()))).await;
        kv(v5_first(111), small.clone()).await;
        kv(key::inode_key(111), convert_v7::convert_value(&v5_inode(meta::S_IFREG | 0o644, 99, None)).unwrap()).await;
        let e = convert_v7::convert(&fs, 4, false, None).await.expect_err("converted beside a different inode");
        assert!(format!("{e:#}").contains("by hand"), "{e:#}");
        assert!(gone(key::first_unit_key(111)).await, "the first unit moved for an inode that does not convert");
        assert!(!gone(v5_first(111)).await);
        for k in [key::inode_key_v5(111), v5_first(111), key::inode_key(111)] {
            fs.delete(&k, WriteOptions::default()).await.unwrap();
        }

        // Before stamp 7 the lane key is the data: a different copy beside the
        // inode (an earlier run's, of an older write) is overwritten.
        kv(key::schema_version_key(), convert_v7::CONVERTING.to_be_bytes().to_vec()).await;
        let current_unit = pattern(24, 3000);
        kv(key::inode_key_v5(109), v5_inode(meta::S_IFREG | 0o644, 3000, Some(geom.clone()))).await;
        kv(key::first_unit_key(109), small.clone()).await;
        kv(v5_first(109), current_unit.clone()).await;
        convert_v7::convert(&fs, 4, false, None).await.expect("convert over an earlier copy");
        assert_eq!(fs.get(&key::first_unit_key(109)).await.unwrap().unwrap(), current_unit);
        assert!(gone(v5_first(109)).await && gone(key::inode_key_v5(109)).await);

        // A corrupt schema-5 stripe is named, in the dry run too, not a panic:
        // in the dry run before a conversion and in a rerun.
        kv(key::inode_key_v5(110), v5_inode(meta::S_IFREG | 0o644, 3000, Some(StripeLayout { lanes: 0, unit_bytes: 0 }))).await;
        kv(key::schema_version_key(), 5u64.to_be_bytes().to_vec()).await;
        let e = convert_v7::convert(&fs, 4, true, None).await.expect_err("a corrupt stripe passed the dry run");
        assert!(format!("{e:#}").contains("inode 110"), "{e:#}");
        kv(key::schema_version_key(), schema::SCHEMA_VERSION.to_be_bytes().to_vec()).await;
        for dry in [true, false] {
            let e = convert_v7::convert(&fs, 4, dry, None).await.expect_err("a corrupt stripe converted");
            assert!(format!("{e:#}").contains("inode 110"), "{e:#}");
        }
        fs.delete(&key::inode_key_v5(110), WriteOptions::default()).await.unwrap();

        // A run that stopped leaves a stamp no build mounts.
        kv(key::schema_version_key(), convert_v7::CONVERTING.to_be_bytes().to_vec()).await;
        let e = meta::ensure_root(&mut FsState::new(&mgr_addr.to_string()).await.unwrap()).await.expect_err("mounted mid-run");
        assert!(format!("{e:#}").contains("fs-v7"), "{e:#}");
        assert_eq!(convert_v7::convert(&fs, 4, false, None).await.expect("resume").stamp, Some(convert_v7::CONVERTING));
        meta::ensure_root(&mut FsState::new(&mgr_addr.to_string()).await.unwrap()).await.expect("mount after the resumed run");

        // Before stamp 7 the old key is the inode: a new key from an earlier
        // conversion of an older read is overwritten, not a reason to stop.
        kv(key::schema_version_key(), convert_v7::CONVERTING.to_be_bytes().to_vec()).await;
        let current = v5_inode(meta::S_IFREG | 0o644, 7, None);
        kv(key::inode_key_v5(105), current.clone()).await;
        kv(key::inode_key(105), convert_v7::convert_value(&v5_inode(meta::S_IFREG | 0o644, 3, None)).unwrap()).await;
        convert_v7::convert(&fs, 4, false, None).await.expect("convert over an earlier conversion");
        assert_eq!(fs.get(&key::inode_key(105)).await.unwrap().unwrap(), convert_v7::convert_value(&current).unwrap());
        assert!(gone(key::inode_key_v5(105)).await);

        // Schema 6 was never released: neither mounted nor converted.
        kv(key::schema_version_key(), 6u64.to_be_bytes().to_vec()).await;
        assert!(meta::ensure_root(&mut FsState::new(&mgr_addr.to_string()).await.unwrap()).await.is_err(), "schema 6 mounted");
        let e = convert_v7::convert(&fs, 4, false, None).await.expect_err("converted schema 6");
        assert!(format!("{e:#}").contains("unreleased"), "{e:#}");

        // A gateway's unfinished retire holds a schema-5 inode copy: refused.
        kv(key::schema_version_key(), 5u64.to_be_bytes().to_vec()).await;
        kv(key::retire_base_key(9, 100), b"old".to_vec()).await;
        let e = convert_v7::convert(&fs, 4, false, None).await.expect_err("converted around an rbase record");
        assert!(format!("{e:#}").contains("rbase"), "{e:#}");
    });
}
