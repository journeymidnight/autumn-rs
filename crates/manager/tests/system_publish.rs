//! Whole-file publication (`autumn_fs::publish`), the S3 gateway's PUT /
//! Copy / delete core, against a live in-process cluster: conditional
//! publish decided by the partition server, replaced files reclaimed, races
//! on directory creation, a busy in-place writer refused, and a dead
//! session's late publish fenced out after another session recovers it.

mod support;

use std::time::Duration;

use autumn_fs::ino_lease::{self as lease, AcquireResult, LeaseHolder};
use autumn_client::ClusterClient;
use autumn_rpc::client::RpcClient;
use autumn_rpc::lease_rpc::MODE_WRITE as LEASE_MODE_WRITE;

use autumn_fs::publish::{self, Condition, NewFile, PublishError};
use autumn_fs::state::FsState;
use autumn_fs::schema::{self, SegcRecord, MAX_EXTENT};
use autumn_fs::{dir, key, meta, read, write};

use support::*;

fn pattern(len: usize, seed: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(len + 8);
    let mut i = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    while out.len() < len {
        out.extend_from_slice(&i.to_le_bytes());
        i = i.wrapping_add(1);
    }
    out.truncate(len);
    out
}

async fn boot(mgr_addr: std::net::SocketAddr, n1: std::net::SocketAddr, n2: std::net::SocketAddr, base: u16, part: u64) -> ClusterClient {
    let mgr = RpcClient::connect(mgr_addr).await.unwrap();
    register_two_nodes(&mgr, n1, n2, base).await;
    let (log, row, meta) = create_three_streams(&mgr).await;
    upsert_partition(&mgr, part, log, row, meta, b"", b"\xff\xff\xff\xff").await;
    let ps_addr = pick_addr();
    start_partition_server(base as u64, mgr_addr, ps_addr);
    compio::time::sleep(Duration::from_millis(1500)).await;
    let _ = RpcClient::connect(ps_addr).await.unwrap();
    create_namespaces(mgr_addr, &["fs"]).await;
    let c = ClusterClient::connect_raw(&mgr_addr.to_string()).await.expect("connect");
    c.set_rpc_timeout(Duration::from_secs(30));
    c
}

async fn put(st: &mut FsState, parent: u64, name: &str, data: &[u8], cond: Condition) -> Result<u64, PublishError> {
    let mut f = NewFile::begin(st, parent, name.as_bytes()).await?;
    for chunk in data.chunks(3 << 20) {
        f.write(st, chunk).await?;
    }
    f.finish(st).await?;
    let ino = f.ino;
    f.publish(st, cond).await.map(|()| ino)
}

async fn read_name(st: &mut FsState, parent: u64, name: &str) -> Option<Vec<u8>> {
    let (ino, m) = dir::lookup_opt(st, parent, std::ffi::OsStr::new(name)).await.unwrap()?;
    let mut out = Vec::new();
    while (out.len() as u64) < m.size {
        let got = read::read(st, ino, out.len() as i64, 16 << 20).await.unwrap();
        assert!(!got.is_empty());
        out.extend_from_slice(&got);
    }
    Some(out)
}

#[test]
fn publish_conditions_replace_delete_and_dead_sessions() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1 = pick_addr();
    let n2 = pick_addr();
    start_extent_node(n1, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot(mgr_addr, n1, n2, 151, 15101).await;
        let mgr = mgr_addr.to_string();
        let mut st = FsState::new(&mgr).await.expect("mount");
        meta::ensure_root(&mut st).await.expect("init_root");

        // Nested directories, created by two sessions racing: one inode.
        let mut other = FsState::new(&mgr).await.expect("mount2");
        let comps: Vec<&[u8]> = vec![b"bkt", b"t", b"docs.lance", b"_versions"];
        let (a, b) = futures::join!(
            publish::ensure_dirs(&mut st, 1, &comps),
            publish::ensure_dirs(&mut other, 1, &comps)
        );
        let dir_ino = a.unwrap();
        assert_eq!(dir_ino, b.unwrap(), "both sessions resolve the same directory");

        // Inline and multi-extent objects, conditionally created.
        let small = b"manifest v1".to_vec();
        put(&mut st, dir_ino, "1.manifest", &small, Condition::Absent).await.expect("create small");
        assert_eq!(read_name(&mut st, dir_ino, "1.manifest").await.unwrap(), small);
        let big = pattern(20 << 20, 1);
        let big_ino = put(&mut st, dir_ino, "big.lance", &big, Condition::Absent).await.expect("create big");
        assert_eq!(read_name(&mut st, dir_ino, "big.lance").await.unwrap(), big);

        // A second If-None-Match loses, and leaves nothing behind.
        let loser = NewFile::begin(&mut st, dir_ino, b"1.manifest").await.unwrap();
        let loser_ino = loser.ino;
        let mut loser = loser;
        loser.write(&mut st, &pattern(1 << 20, 2)).await.unwrap();
        loser.finish(&mut st).await.unwrap();
        assert!(matches!(loser.publish(&mut st, Condition::Absent).await, Err(PublishError::PreconditionFailed)));
        assert_eq!(st.kv_get_opt(&key::inode_key(loser_ino)).await.unwrap(), None, "loser undone");
        let (s, _) = st.kv_range_page(&key::segc_prefix(loser_ino), &key::segc_prefix(loser_ino), 10).await.unwrap();
        assert!(s.is_empty(), "loser's data object reclaimed");
        assert_eq!(read_name(&mut st, dir_ino, "1.manifest").await.unwrap(), small, "winner intact");

        // If-Match: the right version replaces, a stale one is refused.
        let m = meta::get_inode_uncached(&mut st, big_ino).await.unwrap().0;
        let v1 = Condition::Version { ino: big_ino, generation: m.generation };
        let big2 = pattern(9 << 20, 3);
        let big2_ino = put(&mut st, dir_ino, "big.lance", &big2, v1).await.expect("if-match replace");
        assert_eq!(read_name(&mut st, dir_ino, "big.lance").await.unwrap(), big2);
        assert!(matches!(
            put(&mut st, dir_ino, "big.lance", b"x", v1).await,
            Err(PublishError::PreconditionFailed)
        ));
        assert!(matches!(
            put(&mut st, dir_ino, "nope", b"x", v1).await,
            Err(PublishError::NoSuchKey)
        ));
        // The replaced inode is unreachable and nobody holds it: gone.
        assert_eq!(st.kv_get_opt(&key::inode_key(big_ino)).await.unwrap(), None, "replaced inode reclaimed");

        // An in-place writer on the current version makes a replace busy.
        let fuse = LeaseHolder::new(autumn_rpc::lease_rpc::CLIENT_KIND_FUSE, "other-mount");
        assert!(matches!(
            lease::acquire(&st.client, &fuse, big2_ino, LEASE_MODE_WRITE).await.unwrap(),
            AcquireResult::Granted(_)
        ));
        assert!(matches!(put(&mut st, dir_ino, "big.lance", b"y", Condition::None).await, Err(PublishError::Busy(_))));
        assert!(matches!(publish::delete_name(&mut st, dir_ino, b"big.lance", Condition::None).await, Err(PublishError::Busy(_))));
        lease::release(&st.client, &fuse, big2_ino).await.unwrap();

        // Delete: present, then absent (idempotent), a directory is not an object.
        assert!(publish::delete_name(&mut st, dir_ino, b"big.lance", Condition::None).await.unwrap());
        assert!(!publish::delete_name(&mut st, dir_ino, b"big.lance", Condition::None).await.unwrap());
        assert!(!publish::delete_name(&mut st, 1, b"bkt", Condition::None).await.unwrap());
        assert_eq!(st.kv_get_opt(&key::inode_key(big2_ino)).await.unwrap(), None);
        assert!(matches!(
            publish::delete_name(&mut st, dir_ino, b"1.manifest", Condition::Absent).await,
            Err(PublishError::PreconditionFailed)
        ));

        // This client's own in-place writer is a conflict too (the manager
        // lets a client replace over its own WRITE).
        let own = put(&mut st, dir_ino, "own.lance", b"v1", Condition::None).await.unwrap();
        st.held_leases.borrow_mut().insert(
            own,
            autumn_fs::state::FuseLease { writer_refs: 1, reader_refs: 0, mode: LEASE_MODE_WRITE, lease_epoch: 1, revoked: false },
        );
        assert!(matches!(put(&mut st, dir_ino, "own.lance", b"v2", Condition::None).await, Err(PublishError::Busy(_))));
        st.held_leases.borrow_mut().remove(&own);

        // The swap is the commit point: failing to retire the replaced inode
        // (here its meta is unreadable) leaves the new file published, and
        // the retirement recorded for recovery.
        st.kv_put_fenced(&key::inode_key(own), b"not an inode", autumn_fs::ino_lease::InoLease::ANON).await.unwrap();
        let fresh = put(&mut st, dir_ino, "own.lance", b"v2", Condition::None).await.expect("published despite the retire failing");
        assert_eq!(read_name(&mut st, dir_ino, "own.lance").await.unwrap(), b"v2");
        assert!(st.kv_get_opt(&key::inode_key(fresh)).await.unwrap().is_some(), "the new file is not undone");
        let session = st.session.unwrap();
        assert!(st.kv_get_opt(&key::pending_key(session, own)).await.unwrap().is_some(), "retire left for recovery");
        st.kv_delete(&key::pending_key(session, own)).await.unwrap();

        // A session that dies mid-put: its lease expires (no heartbeat runs in
        // this test), another session recovers it, and the late publish of
        // the dead one is fenced out even though its process is still here.
        let mut dead = FsState::new(&mgr).await.expect("mount3");
        let mut f = NewFile::begin(&mut dead, dir_ino, b"orphan.lance").await.unwrap();
        f.write(&mut dead, &pattern(2 << 20, 4)).await.unwrap();
        f.finish(&mut dead).await.unwrap();
        let orphan = f.ino;
        compio::time::sleep(Duration::from_secs(33)).await;
        assert_eq!(publish::recover_dead_sessions(&mut st).await.unwrap(), 2, "the dead session and `other`");
        assert_eq!(st.kv_get_opt(&key::inode_key(orphan)).await.unwrap(), None, "undone by recovery");
        match f.publish(&mut dead, Condition::None).await {
            // Its session taken over: refused, nothing written (503, retried
            // under a new session).
            Err(PublishError::Unavailable(m)) => assert!(m.contains("fenced"), "{m}"),
            other => panic!("a recovered session's publish must be fenced, got {other:?}"),
        }
        assert!(dir::lookup_opt(&mut st, dir_ino, std::ffi::OsStr::new("orphan.lance")).await.unwrap().is_none());
    });
}

/// A retire record whose swap never landed — the name went to another
/// session's file instead, which retired the old inode itself — must not
/// drop a name from that inode again at recovery: with a second hard link
/// that second drop deletes a file another name still reaches.
#[test]
fn a_retire_whose_swap_lost_leaves_a_linked_inode_alone() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1 = pick_addr();
    let n2 = pick_addr();
    start_extent_node(n1, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot(mgr_addr, n1, n2, 152, 15201).await;
        let mgr = mgr_addr.to_string();
        let mut st = FsState::new(&mgr).await.expect("mount");
        meta::ensure_root(&mut st).await.expect("init_root");
        let body = pattern(1 << 20, 7);
        let linked = put(&mut st, 1, "h", &body, Condition::None).await.unwrap();
        dir::link(&mut st, linked, 1, std::ffi::OsStr::new("h2")).await.expect("hard link");

        // A session that set out to replace `h` and died before its swap
        // landed (or with its outcome unknown): the record names the file it
        // meant to publish.
        let mut dead = FsState::new(&mgr).await.expect("mount2");
        let lease = publish::session_lease(&mut dead).await.unwrap();
        let s = lease.ino;
        let never_published = meta::alloc_inode(&mut dead).await.unwrap();
        let op = autumn_fs::schema::PendingOp::Retire { parent: 1, name: b"h".to_vec(), ino: linked, successor: Some(never_published) };
        dead.kv_put_fenced(&key::pending_key(s, linked), &autumn_fs::schema::encode_pending(&op), lease).await.unwrap();
        lease::release(&dead.client, &dead.client_id, s).await.unwrap();

        // Meanwhile another session replaced `h`, retiring `linked` once.
        put(&mut st, 1, "h", b"other", Condition::None).await.unwrap();
        let m = meta::get_inode_uncached(&mut st, linked).await.unwrap().0;
        assert_eq!(m.nlink, 1, "one name left");

        let mut rescuer = FsState::new(&mgr).await.expect("mount3");
        autumn_fs::dir_lease::give_back_all(&st).await;
        autumn_fs::dir_lease::give_back_all(&dead).await;
        assert!(recover(&mut rescuer, 1).await >= 1);
        assert!(rescuer.kv_get_opt(&key::inode_key(linked)).await.unwrap().is_some(), "still linked, still there");
        assert_eq!(read_name(&mut rescuer, 1, "h2").await.unwrap(), body);
    });
}

/// A dead session behind more live ones than one page of session records
/// (a large gateway fleet: 8 workers each) is still found and recovered.
#[test]
fn a_dead_session_behind_a_page_of_live_ones_is_recovered() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1 = pick_addr();
    let n2 = pick_addr();
    start_extent_node(n1, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot(mgr_addr, n1, n2, 153, 15301).await;
        let mgr = mgr_addr.to_string();
        let mut st = FsState::new(&mgr).await.expect("mount");
        meta::ensure_root(&mut st).await.expect("init_root");

        // 1030 live sessions, all held by one client, all sorting first.
        let mut fleet = FsState::new(&mgr).await.expect("fleet");
        for _ in 0..1030 {
            let s = meta::alloc_inode(&mut fleet).await.unwrap();
            let granted = lease::acquire(&fleet.client, &fleet.client_id, s, autumn_rpc::lease_rpc::MODE_WRITE)
                .await
                .unwrap();
            assert!(matches!(granted, lease::AcquireResult::Granted(_)));
            fleet.kv_put(&key::session_key(s), b"fleet").await.unwrap();
        }

        // A session that died with a file half written: its number comes
        // from a later batch, so its record sorts after all of them.
        let mut dead = FsState::new(&mgr).await.expect("dead");
        let mut f = publish::NewFile::begin(&mut dead, 1, b"orphan").await.unwrap();
        f.write(&mut dead, b"never published").await.unwrap();
        f.finish(&mut dead).await.unwrap();
        let s = dead.session.unwrap();
        assert!(fleet.session.is_none() && s > 1030);
        lease::release(&dead.client, &dead.client_id, s).await.unwrap();

        let mut rescuer = FsState::new(&mgr).await.expect("rescuer");
        for held in [&st, &fleet, &dead] {
            autumn_fs::dir_lease::give_back_all(held).await;
        }
        assert_eq!(recover(&mut rescuer, 1).await, 1, "only the dead one");
        assert_eq!(rescuer.kv_get_opt(&key::pending_key(s, f.ino)).await.unwrap(), None, "its write undone");
        assert_eq!(rescuer.kv_get_opt(&key::inode_key(f.ino)).await.unwrap(), None);
        assert_eq!(rescuer.kv_get_opt(&key::session_key(s)).await.unwrap(), None);
    });
}

/// The data object's record at `[0x04]segc/[file]`: its object id and the
/// length it allows; `None` before it is written.
async fn object_record(st: &mut FsState, file: u64) -> Option<(u64, u64)> {
    let p = key::segc_prefix(file);
    let (rows, _) = st.kv_range_page(&p, &p, 10).await.unwrap();
    if rows.is_empty() {
        return None;
    }
    assert_eq!(rows.len(), 1, "one data object");
    let (_, id) = key::parse_segc_key(&rows[0]).unwrap();
    let v = st.kv_get_opt(&rows[0]).await.unwrap().unwrap();
    match schema::decode_segc(&v).unwrap() {
        SegcRecord::Object { len, .. } => Some((id, len)),
        other => panic!("not an object record: {other:?}"),
    }
}

/// Every data key in the tree.
async fn data_keys(st: &mut FsState) -> Vec<Vec<u8>> {
    let p = vec![0x03u8];
    let mut out = Vec::new();
    let mut from = p.clone();
    loop {
        let (rows, more) = st.kv_range_page(&p, &from, 1000).await.unwrap();
        if let Some(last) = rows.last() {
            from = dir::name_successor(last);
        }
        out.extend(rows);
        if !more {
            return out;
        }
    }
}

/// A streamed body (the S3 gateway's PUT) keeps many unit puts in flight
/// while more of it arrives. The object's record must stay ahead of every
/// put — declared up front or raised as the body grows — and end at the
/// exact length; an abort with puts still in flight must leave nothing.
#[test]
fn a_streamed_object_records_ahead_of_its_writes() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1 = pick_addr();
    let n2 = pick_addr();
    start_extent_node(n1, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot(mgr_addr, n1, n2, 154, 15401).await;
        let mut st = FsState::new(&mgr_addr.to_string()).await.expect("mount");
        meta::ensure_root(&mut st).await.expect("init_root");
        let dir = publish::ensure_dirs(&mut st, 1, &[b"bkt"]).await.unwrap();
        let unit = MAX_EXTENT;

        // (body, declared): unknown over more than the in-flight window, so
        // the record is raised again mid-body; exact; and too short.
        let cases = [
            (10 * unit + 12345, None),
            (3 * unit + 12345, Some((3 * unit + 12345) as u64)),
            (3 * unit + 12345, Some(unit as u64)),
        ];
        for (i, (body, declared)) in cases.into_iter().enumerate() {
            let name = format!("o{i}");
            let data = pattern(body, 10 + i as u64);
            let mut f = NewFile::begin(&mut st, dir, name.as_bytes()).await.unwrap();
            f.start_object(&mut st, declared).await.unwrap();
            let mut handed = 0;
            for chunk in data.chunks(1_000_003) {
                f.write_streamed(chunk).await.unwrap();
                handed += chunk.len();
                // Every full unit is put by now, so the record must already
                // cover it — durably, not just requested.
                let issued = (handed / unit * unit) as u64;
                if issued > 0 {
                    let rec = object_record(&mut st, f.ino).await.map_or(0, |r| r.1);
                    assert!(rec >= issued, "record {rec} behind the puts issued ({issued}), {declared:?}");
                }
            }
            f.flush_streamed().await.unwrap();
            f.finish(&mut st).await.unwrap();
            let ino = f.ino;
            f.publish(&mut st, Condition::Absent).await.unwrap();
            assert_eq!(read_name(&mut st, dir, &name).await.unwrap(), data, "{declared:?}");
            assert_eq!(object_record(&mut st, ino).await.unwrap().1, body as u64, "record trimmed to the length, {declared:?}");
        }

        // A declared length is not trusted to size the record: the record stays
        // within the in-flight window of what was written, so an absurd
        // Content-Length cannot make the abort walk 2^41 keys.
        let before = data_keys(&mut st).await;
        let mut f = NewFile::begin(&mut st, dir, b"liar").await.unwrap();
        f.start_object(&mut st, Some(u64::MAX)).await.unwrap();
        f.write_streamed(&pattern(2 * unit, 7)).await.unwrap();
        let rec = object_record(&mut st, f.ino).await.unwrap().1;
        assert!(rec <= 10 * unit as u64, "record {rec} past the window of 2 written units");
        f.abort(&st.client.clone()).await.unwrap();
        assert_eq!(data_keys(&mut st).await, before, "data keys left behind by the abort");

        // Abort with puts in flight: everything the stream wrote is deleted.
        // The abort comes right after the writes, while their puts are out.
        let before = data_keys(&mut st).await;
        let total = 4 * unit as u64;
        let mut f = NewFile::begin(&mut st, dir, b"aborted").await.unwrap();
        f.start_object(&mut st, Some(total)).await.unwrap();
        // Three full units: each put is issued, none is waited for.
        f.write_streamed(&pattern(3 * unit, 99)).await.unwrap();
        let ino = f.ino;
        f.abort(&st.client.clone()).await.unwrap();
        // A put the abort did not wait for would land after its delete.
        compio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(data_keys(&mut st).await, before, "data keys left behind by the abort");
        let p = key::segc_prefix(ino);
        assert!(st.kv_range_page(&p, &p, 10).await.unwrap().0.is_empty(), "record reclaimed");
        assert_eq!(st.kv_get_opt(&key::inode_key(ino)).await.unwrap(), None);
    });
}

/// A session that replaced `object` — one of two names of an inode — and
/// died somewhere in retiring the old inode. Recovery from each crash point
/// leaves `alias` reading the old bytes, however often it runs: the drop of
/// `object`'s name from the old inode lands exactly once. A single-name
/// inode left the same way is reclaimed.
#[test]
fn a_retire_is_recovered_once_from_every_crash_point() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1 = pick_addr();
    let n2 = pick_addr();
    start_extent_node(n1, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot(mgr_addr, n1, n2, 154, 15401).await;
        let mgr = mgr_addr.to_string();
        let mut st = FsState::new(&mgr).await.expect("mount");
        meta::ensure_root(&mut st).await.expect("init_root");
        let body = pattern(1 << 20, 9);
        let old = put(&mut st, 1, "object", &body, Condition::None).await.unwrap();
        dir::link(&mut st, old, 1, std::ffi::OsStr::new("alias")).await.unwrap();
        let two_names = st.kv_get_opt(&key::inode_key(old)).await.unwrap().unwrap();

        // The crashed session: it published over `object`, which retired
        // `old` (2 names → 1).
        let mut dead = FsState::new(&mgr).await.expect("mount2");
        let new = put(&mut dead, 1, "object", b"new data", Condition::None).await.unwrap();
        let one_name = dead.kv_get_opt(&key::inode_key(old)).await.unwrap().unwrap();
        assert_eq!(schema::decode_inode_meta(&one_name).unwrap().nlink, 1);
        let live = dead.session.unwrap();
        assert!(dead.kv_get_opt(&key::retire_base_key(live, old)).await.unwrap().is_none(), "the live retire left its base");
        let op = schema::encode_pending(&schema::PendingOp::Retire { parent: 1, name: b"object".to_vec(), ino: old, successor: Some(new) });

        // Each crash point as the durable state it leaves: (inode bytes,
        // retire record, the record of the inode before the drop).
        let points: [(&str, &[u8], bool, Option<&[u8]>); 4] = [
            ("before the drop", &two_names, true, None),
            ("drop recorded, not landed", &two_names, true, Some(&two_names)),
            ("drop landed, record kept", &one_name, true, Some(&two_names)),
            ("record deleted, drop record kept", &one_name, false, Some(&two_names)),
        ];
        let mut rescuer = FsState::new(&mgr).await.expect("mount3");
        autumn_fs::dir_lease::give_back_all(&st).await;
        autumn_fs::dir_lease::give_back_all(&dead).await;
        for (point, inode, record, base) in points {
            // A session per point: recovery removes the one it recovers.
            let lease = fresh_session(&mut dead).await;
            let s = lease.ino;
            dead.kv_put(&key::inode_key(old), inode).await.unwrap();
            if record {
                dead.kv_put_fenced(&key::pending_key(s, old), &op, lease).await.unwrap();
            }
            if let Some(b) = base {
                dead.kv_put_fenced(&key::retire_base_key(s, old), b, lease).await.unwrap();
            }
            lease::release(&dead.client, &dead.client_id, s).await.unwrap();
            // Twice: a recovery that ran to the end and found nothing to do
            // must change nothing either.
            assert_eq!(recover(&mut rescuer, 1).await, 1, "{point}");
            publish::recover_dead_sessions(&mut rescuer).await.unwrap();
            let m = meta::fetch_inode(&mut rescuer, old).await.unwrap_or_else(|e| panic!("{point}: inode gone: {e}"));
            assert_eq!(m.nlink, 1, "{point}");
            assert_eq!(read_name(&mut rescuer, 1, "alias").await.unwrap(), body, "{point}");
            assert!(rescuer.kv_get_opt(&key::retire_base_key(s, old)).await.unwrap().is_none(), "{point}: drop record left");
        }

        // A single-name inode whose replacement swapped the name and died
        // before retiring it: recovery reclaims it.
        let solo = put(&mut st, 1, "solo", b"solo data", Condition::None).await.unwrap();
        let (succ, _) = dir::create(&mut st, 1, std::ffi::OsStr::new("succ"), 0o644).await.unwrap();
        let lease = fresh_session(&mut dead).await;
        let s = lease.ino;
        let op = schema::encode_pending(&schema::PendingOp::Retire { parent: 1, name: b"solo".to_vec(), ino: solo, successor: Some(succ) });
        dead.kv_put_fenced(&key::pending_key(s, solo), &op, lease).await.unwrap();
        let named = dead.kv_get_opt(&key::dirent_key(1, b"solo")).await.unwrap().unwrap();
        let swapped = schema::encode_dirent(&schema::DirentValue { child_inode: succ, file_type: schema::DT_REG });
        assert!(dead.client.compare_put(&key::dirent_key(1, b"solo"), Some(&named), Some(bytes::Bytes::copy_from_slice(&swapped)), autumn_client::WriteOptions::default()).await.unwrap());
        lease::release(&dead.client, &dead.client_id, s).await.unwrap();
        autumn_fs::dir_lease::give_back_all(&st).await;
        assert_eq!(recover(&mut rescuer, 1).await, 1);
        assert!(rescuer.kv_get_opt(&key::inode_key(solo)).await.unwrap().is_none(), "the single-name inode was not reclaimed");
    });
}

/// A new publishing session for `st`, forgetting the one it had.
async fn fresh_session(st: &mut FsState) -> autumn_fs::ino_lease::InoLease {
    if let Some(s) = st.session.take() {
        st.held_leases.borrow_mut().remove(&s);
    }
    publish::session_lease(st).await.unwrap()
}

/// A session stalls between its swap and its retire, loses its lease, and is
/// recovered by another session, which drops the replaced name itself. When
/// the stalled session wakes, its own drop is refused by the fence: the old
/// inode's other name still reads.
#[test]
fn a_stalled_session_s_retire_is_fenced_after_its_recovery() {
    use std::sync::atomic::Ordering::Relaxed;
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1 = pick_addr();
    let n2 = pick_addr();
    start_extent_node(n1, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot(mgr_addr, n1, n2, 155, 15501).await;
        let mgr = mgr_addr.to_string();
        let mut st = FsState::new(&mgr).await.expect("mount");
        meta::ensure_root(&mut st).await.expect("init_root");
        let body = pattern(1 << 20, 11);
        let old = put(&mut st, 1, "object", &body, Condition::None).await.unwrap();
        dir::link(&mut st, old, 1, std::ffi::OsStr::new("alias")).await.unwrap();

        let mut stalled = FsState::new(&mgr).await.expect("mount2");
        let mut rescuer = FsState::new(&mgr).await.expect("mount3");
        autumn_fs::dir_lease::give_back_all(&st).await;
        let s = publish::session_lease(&mut stalled).await.unwrap().ino;
        let stalled_id = stalled.client_id.clone();
        let cluster = rescuer.client.clone();
        publish::RETIRE_TEST_HOLD.store(1, Relaxed);
        let (published, ()) = futures::join!(put(&mut stalled, 1, "object", b"new data", Condition::None), async {
            let start = std::time::Instant::now();
            while publish::RETIRE_TEST_HOLD.load(Relaxed) != 2 {
                assert!(start.elapsed() < Duration::from_secs(30), "the retire never reached the hold");
                compio::time::sleep(Duration::from_millis(10)).await;
            }
            // Its lease gone (as if it had stopped heartbeating), the session
            // is recovered; the recovery drops `object`'s name from `old`.
            lease::release(&cluster, &stalled_id, s).await.unwrap();
            // Its DIR_MUTATE on the root lapses with it.
            lease::release(&cluster, &stalled_id, 1).await.unwrap();
            assert!(recover(&mut rescuer, 1).await >= 1);
            publish::RETIRE_TEST_HOLD.store(0, Relaxed);
        });
        // Its swap had landed; what it does after is fenced.
        if let Err(e) = published {
            assert!(format!("{e:#}").contains("fenced"), "{e:#}");
        }
        let m = meta::fetch_inode(&mut rescuer, old).await.expect("the alias's inode was deleted");
        assert_eq!(m.nlink, 1);
        assert_eq!(read_name(&mut rescuer, 1, "alias").await.unwrap(), body);
    });
}

/// A file published at most 4 KiB keeps its bytes in the inode
/// (`inline_data`). Written afterwards through the core write path, as a mount
/// does — overwritten in place, appended to, grown by truncate — every change
/// reads back from another session. They used to land in extents that no read
/// looked at: the write was acknowledged and the old bytes kept being served.
#[test]
fn an_inline_file_written_afterwards_reads_back() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let (n1, n2) = (pick_addr(), pick_addr());
    start_extent_node(n1, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot(mgr_addr, n1, n2, 156, 15601).await;
        let mgr = mgr_addr.to_string();
        let mut st = FsState::new(&mgr).await.expect("publisher");
        meta::ensure_root(&mut st).await.expect("init_root");
        let mut writer = FsState::new(&mgr).await.expect("writer");

        let a = put(&mut st, 1, "inplace", &[b'A'; 100], Condition::None).await.expect("put");
        let b = put(&mut st, 1, "append", &[b'A'; 100], Condition::None).await.expect("put");
        let g = put(&mut st, 1, "grow", &[b'A'; 10], Condition::None).await.expect("put");
        let m = meta::fetch_inode(&mut st, a).await.expect("inode");
        assert_eq!(m.inline_data.as_deref(), Some(&[b'A'; 100][..]), "published inline");

        write::write(&mut writer, a, 0, &[b'B'; 100]).await.expect("write");
        write::flush_inode(&mut writer, a, write::FlushReport::ToApplication).await.expect("flush");
        write::write(&mut writer, b, 100, b"CC").await.expect("append");
        write::flush_inode(&mut writer, b, write::FlushReport::ToApplication).await.expect("flush");
        write::truncate(&mut writer, g, 20).await.expect("truncate");

        let mut reader = FsState::new(&mgr).await.expect("reader");
        assert_eq!(read_name(&mut reader, 1, "inplace").await.unwrap(), vec![b'B'; 100]);
        let mut appended = vec![b'A'; 100];
        appended.extend_from_slice(b"CC");
        assert_eq!(read_name(&mut reader, 1, "append").await.unwrap(), appended);
        let mut grown = vec![b'A'; 10];
        grown.extend_from_slice(&[0; 10]);
        assert_eq!(read_name(&mut reader, 1, "grow").await.unwrap(), grown);
    });
}

/// `read::execute_bytes` returns what `execute` does for every shape of
/// read: one whole extent (handed back in its receive buffer), a range
/// inside an extent, the short last extent, and a read over two extents.
#[test]
fn execute_bytes_reads_what_execute_reads() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let (n1, n2) = (pick_addr(), pick_addr());
    start_extent_node(n1, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let _admin = boot(mgr_addr, n1, n2, 157, 15701).await;
        let mut st = FsState::new(&mgr_addr.to_string()).await.expect("mount");
        // As the gateway runs: the fast path reads from the extent nodes.
        st.direct_read = true;
        meta::ensure_root(&mut st).await.expect("init_root");
        let data = pattern(MAX_EXTENT + (1 << 20), 9);
        let ino = put(&mut st, 1, "big", &data, Condition::None).await.expect("put");
        let unit = MAX_EXTENT as i64;
        for (off, len) in [(0, MAX_EXTENT as u32), (4096, 65536), (unit, 1 << 20), (unit - 4096, 8192)] {
            let want = read::execute(read::prepare(&mut st, ino, off, len).await.unwrap()).await.unwrap();
            let got = read::execute_bytes(read::prepare(&mut st, ino, off, len).await.unwrap()).await.unwrap();
            assert_eq!(got.as_ref(), want.as_slice(), "read [{off}, +{len})");
            assert_eq!(got.as_ref(), &data[off as usize..off as usize + len as usize], "read [{off}, +{len})");
        }
        // A published file is segmented: its bytes are a data object, written
        // densely, so a stored value shorter than the read is lost data and
        // the read fails. Cut the last unit to half: `execute_bytes` must
        // fail as `execute` does, not answer with the short value.
        let m = meta::fetch_inode(&mut st, ino).await.unwrap();
        let seg = m.segments.expect("segmented").inline[0].clone();
        let tail = autumn_fs::key::data_extent_key(seg.data_ino, seg.data_off + MAX_EXTENT as u64, seg.lanes, seg.unit);
        st.kv_put(&tail, &data[MAX_EXTENT..MAX_EXTENT + (512 << 10)]).await.unwrap();
        let want = read::execute(read::prepare(&mut st, ino, unit, 1 << 20).await.unwrap()).await;
        assert!(want.is_err(), "execute refuses the short data object");
        let got = read::execute_bytes(read::prepare(&mut st, ino, unit, 1 << 20).await.unwrap()).await;
        assert!(got.is_err(), "execute_bytes answered {:?} bytes for a short data object", got.map(|b| b.len()));
    });
}

/// Recovers dead sessions until `want` were recovered: their records are
/// decided under their directory's EXCLUSIVE, refused within the
/// partition's grace after it opened and while another client holds the
/// directory (the callers give back the leases of the states they made).
async fn recover(rescuer: &mut FsState, want: usize) -> usize {
    let start = std::time::Instant::now();
    let mut total = 0;
    while total < want && start.elapsed() < Duration::from_secs(20) {
        total += publish::recover_dead_sessions(rescuer).await.unwrap();
        if total < want {
            compio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    total
}
