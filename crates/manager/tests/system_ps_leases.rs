//! Leases issued by a partition server: conflicts, versions, events, the
//! writer slots' durability across a restart (checkpoint, then log), the
//! grace after an open, a forced deposition and a split.

mod support;

use std::time::{Duration, Instant};

use autumn_rpc::client::RpcClient;
use autumn_rpc::lease_rpc::*;
use autumn_rpc::partition_rpc::{
    self, rkyv_decode, MergeFreezeReq, MergeFreezeResp, SplitPartReq, SplitPartResp, CODE_OK, MSG_MERGE_FREEZE, MSG_SPLIT_PART,
};
use support::leases::*;
use support::*;

const GRACE_MS: u64 = 4000;
const FORCE_MS: u64 = 1000;

fn set_params() {
    let p = autumn_partition_server::params();
    p.lease_grace_ms.set(GRACE_MS);
    p.lease_revoke_grace_ms.set(FORCE_MS);
}

/// A cluster with one partition `[a, z)`; the manager and node addresses.
fn cluster(part: u64, uuid: &str) -> (std::net::SocketAddr, tempfile::TempDir) {
    set_params();
    let mgr_addr = pick_addr();
    let en_addr = pick_addr();
    start_manager(mgr_addr);
    let dir = tempfile::tempdir().expect("tempdir");
    start_extent_node(en_addr, dir.path().to_path_buf(), 1);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.expect("mgr");
        register_node(&mgr, &en_addr.to_string(), uuid).await;
        let (l, r, m) = (create_stream(&mgr, 1).await, create_stream(&mgr, 1).await, create_stream(&mgr, 1).await);
        upsert_partition(&mgr, part, l, r, m, b"a", b"z").await;
    });
    (mgr_addr, dir)
}

/// Once the partition's grace has passed (it opened at most `GRACE_MS` ago
/// when it first answers).
async fn past_grace() {
    compio::time::sleep(Duration::from_millis(GRACE_MS + 200)).await;
}

#[test]
fn writer_slots_conflict_and_readers_hear_the_close() {
    const PART: u64 = 1601;
    let (mgr_addr, _dir) = cluster(PART, "uuid-leases-basic");
    let ps_addr = pick_addr();
    start_partition_server(96, mgr_addr, ps_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = PsRouter::new(mgr_addr, ps_addr).client_for(PART).await;
        let w1 = acquire(&c, PART, 1, item(b"f-1", MODE_WRITE)).await;
        assert_eq!((w1.code, w1.writer_present), (LEASE_OK, true), "{}", w1.message);
        assert!(w1.version > 0 && w1.ttl_ms > 0);
        assert_eq!(acquire(&c, PART, 2, item(b"f-1", MODE_WRITE)).await.code, LEASE_CONFLICT);
        assert_eq!(acquire(&c, PART, 2, item(b"f-1", MODE_STABLE)).await.code, LEASE_CONFLICT);
        let r = acquire(&c, PART, 2, item(b"f-1", MODE_READ)).await;
        assert_eq!((r.code, r.version, r.writer_present), (LEASE_OK, w1.version, true));

        // The reader hears the writer close, with the version after it.
        let reader = c.clone();
        let events = compio::runtime::spawn(async move { poll(&reader, PART, 2, 5000).await });
        compio::time::sleep(Duration::from_millis(200)).await;
        let rel = release(&c, PART, 1, b"f-1").await;
        assert_eq!(rel.code, LEASE_OK);
        assert!(rel.version > w1.version);
        let events = events.await.expect("poll task");
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!((events[0].name.as_slice(), events[0].version, events[0].kind), (&b"f-1"[..], rel.version, EVENT_WRITER_CLOSED));
        let w2 = acquire(&c, PART, 2, item(b"f-1", MODE_WRITE)).await;
        assert_eq!(w2.code, LEASE_OK);
        assert!(w2.version > rel.version);

        // One request, several names, answered item by item.
        let items = try_acquire(&c, PART, 3, vec![item(b"f-2", MODE_WRITE), item(b"f-1", MODE_WRITE), item(b"f-3", 9)])
            .await
            .expect("acquire");
        assert_eq!(items.iter().map(|i| i.code).collect::<Vec<_>>(), vec![LEASE_OK, LEASE_CONFLICT, LEASE_INVALID]);

        // with_value: the key's value with the grant; a missing key grants nothing.
        ps_put(&c, PART, b"f-key", b"inode-bytes").await;
        let v = acquire(&c, PART, 4, AcquireItem { with_value: true, ..item(b"f-key", MODE_READ) }).await;
        assert_eq!((v.code, v.value.as_deref()), (LEASE_OK, Some(&b"inode-bytes"[..])));
        let missing = acquire(&c, PART, 4, AcquireItem { with_value: true, ..item(b"f-gone", MODE_READ) }).await;
        assert_eq!(missing.code, LEASE_NOT_FOUND);
        let missing = acquire(&c, PART, 4, AcquireItem { with_value: true, ..item(b"f-gone", MODE_WRITE) }).await;
        assert_eq!(missing.code, LEASE_NOT_FOUND);
        let hb = heartbeat(&c, PART, 4, &[b"f-key", b"f-gone"]).await;
        assert_eq!(hb.iter().map(|h| h.held).collect::<Vec<_>>(), vec![true, false]);
        // The writer slot it took back is free.
        assert_eq!(acquire(&c, PART, 5, item(b"f-gone", MODE_WRITE)).await.code, LEASE_OK);

        // Stale routing refuses the whole request.
        let out_of_range = try_acquire(&c, PART, 1, vec![item(b"f-4", MODE_READ), item(b"zz", MODE_READ)]).await;
        assert!(out_of_range.unwrap_err().contains("not in partition"));
    });
}

#[test]
fn writer_slots_survive_a_restart_from_checkpoint_and_log() {
    const PART: u64 = 1602;
    let (mgr_addr, _dir) = cluster(PART, "uuid-leases-restart");
    let ps_addr = pick_addr();
    let (stop, join) = start_partition_server_stoppable(97, mgr_addr, ps_addr);
    let (v_ckpt, v_log, v_dropped) = compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = PsRouter::new(mgr_addr, ps_addr).client_for(PART).await;
        ps_put(&c, PART, b"f-exists", b"inode").await;
        past_grace().await;
        let v_ckpt = acquire(&c, PART, 1, item(b"f-exists", MODE_WRITE)).await;
        let held = acquire(&c, PART, 1, item(b"f-dropped", MODE_WRITE)).await;
        assert_eq!((v_ckpt.code, held.code), (LEASE_OK, LEASE_OK));
        // The checkpoint holds both slots and the key.
        let commits = autumn_partition_server::flush_commit_count();
        ps_flush(&c, PART).await;
        let deadline = Instant::now() + Duration::from_secs(30);
        while autumn_partition_server::flush_commit_count() == commits {
            assert!(Instant::now() < deadline, "the flush never committed");
            compio::time::sleep(Duration::from_millis(20)).await;
        }
        // In the log only: a grant and a release.
        let v_log = acquire(&c, PART, 1, item(b"f-log", MODE_WRITE)).await;
        assert_eq!(v_log.code, LEASE_OK);
        let dropped = release(&c, PART, 1, b"f-dropped").await;
        assert_eq!(dropped.code, LEASE_OK);
        (v_ckpt.version, v_log.version, dropped.version)
    });
    // Nothing in the memtable: the drain writes no newer checkpoint, so the
    // reopen restores the flush's checkpoint and replays the two records.
    stop.shutdown();
    join.join().expect("join PS");

    let ps2_addr = pick_addr();
    start_partition_server(97, mgr_addr, ps2_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = PsRouter::new(mgr_addr, ps2_addr).client_for(PART).await;
        let deadline = Instant::now() + Duration::from_secs(60);
        let hb = loop {
            match try_heartbeat(&c, PART, 1, &[b"f-exists", b"f-dropped", b"f-log"]).await {
                Ok(hb) => break hb,
                Err(e) => assert!(Instant::now() < deadline, "partition never served: {e}"),
            }
            compio::time::sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(hb.iter().map(|h| h.held).collect::<Vec<_>>(), vec![true, false, true], "{hb:?}");
        assert_eq!((hb[0].version, hb[2].version), (v_ckpt, v_log));
        assert!(hb[1].version >= v_dropped);

        // Within the grace another writer waits on an existing key, not on a new one.
        let early = acquire(&c, PART, 2, item(b"f-exists", MODE_WRITE)).await;
        assert_eq!(early.code, LEASE_REVOKE_PENDING, "{}", early.message);
        assert!(early.eta_ms > 0 && early.eta_ms as u64 <= GRACE_MS);
        let fresh = acquire(&c, PART, 2, item(b"f-new", MODE_WRITE)).await;
        assert_eq!(fresh.code, LEASE_OK);
        assert!(fresh.version > v_log.max(v_dropped), "versions go on above every record");
        // The released slot is free; the held one is still held.
        assert_eq!(acquire(&c, PART, 2, item(b"f-dropped", MODE_WRITE)).await.code, LEASE_OK);
        past_grace().await;
        assert_eq!(acquire(&c, PART, 2, item(b"f-exists", MODE_WRITE)).await.code, LEASE_CONFLICT);
    });
}

#[test]
fn a_forced_acquire_deposes_the_writer_after_its_grace() {
    const PART: u64 = 1603;
    let (mgr_addr, _dir) = cluster(PART, "uuid-leases-force");
    let ps_addr = pick_addr();
    start_partition_server(98, mgr_addr, ps_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = PsRouter::new(mgr_addr, ps_addr).client_for(PART).await;
        past_grace().await;
        let w1 = acquire(&c, PART, 1, item(b"f-1", MODE_WRITE)).await;
        assert_eq!(w1.code, LEASE_OK);
        // The forced acquire waits on the partition (under its 2 s park) and
        // is answered when the writer is deposed after the grace.
        let forced = AcquireItem { force: true, ..item(b"f-1", MODE_WRITE) };
        let t0 = Instant::now();
        let asking = {
            let c = c.clone();
            compio::runtime::spawn(async move { acquire(&c, PART, 2, forced).await })
        };
        let warned = poll(&c, PART, 1, 2000).await;
        assert_eq!(warned.len(), 1, "{warned:?}");
        assert_eq!((warned[0].kind, warned[0].version), (EVENT_WILL_REVOKE_IN, FORCE_MS));
        let w2 = asking.await.expect("forced acquire");
        assert_eq!(w2.code, LEASE_OK, "{}", w2.message);
        assert!(t0.elapsed() >= Duration::from_millis(FORCE_MS), "deposed before the grace");
        let revoked = poll(&c, PART, 1, 2000).await;
        assert_eq!(revoked.len(), 1, "{revoked:?}");
        assert_eq!(revoked[0].kind, EVENT_LEASE_REVOKED);
        assert!(w1.version < revoked[0].version && revoked[0].version < w2.version);
        assert!(!heartbeat(&c, PART, 1, &[b"f-1"]).await[0].held);
    });
}

#[test]
fn a_split_keeps_each_writer_slot_on_its_side() {
    const PART: u64 = 1604;
    let (mgr_addr, _dir) = cluster(PART, "uuid-leases-split");
    let ps_addr = pick_addr();
    start_partition_server(99, mgr_addr, ps_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let router = PsRouter::new(mgr_addr, ps_addr);
        let c = router.client_for(PART).await;
        let left = acquire(&c, PART, 1, item(b"b-n", MODE_WRITE)).await;
        let right = acquire(&c, PART, 1, item(b"q-n", MODE_WRITE)).await;
        assert_eq!((left.code, right.code), (LEASE_OK, LEASE_OK));
        let bytes = c
            .call(MSG_SPLIT_PART, partition_rpc::rkyv_encode(&SplitPartReq { part_id: PART, at_key: Some(b"m".to_vec()), op_id: 0 }))
            .await
            .expect("split");
        let sr: SplitPartResp = rkyv_decode(&bytes).expect("decode split");
        assert_eq!(sr.code, CODE_OK, "split: {}", sr.message);

        // The left side kept its slot in place.
        let hb = heartbeat(&c, PART, 1, &[b"b-n"]).await;
        assert_eq!((hb[0].held, hb[0].version), (true, left.version));
        assert!(try_heartbeat(&c, PART, 1, &[b"q-n"]).await.is_err(), "q-n is no longer this partition's");

        // The right child opened from the split's checkpoint with its slot.
        let mgr = RpcClient::connect(mgr_addr).await.expect("mgr");
        let child = get_regions(&mgr).await.regions.iter().map(|(id, _)| *id).find(|id| *id != PART).expect("right child");
        let deadline = Instant::now() + Duration::from_secs(60);
        let hb = loop {
            if let Ok(cc) = router.try_client_for(child).await {
                if let Ok(hb) = try_heartbeat(&cc, child, 1, &[b"q-n"]).await {
                    break hb;
                }
            }
            assert!(Instant::now() < deadline, "child {child} never served");
            compio::time::sleep(Duration::from_millis(200)).await;
        };
        assert_eq!((hb[0].held, hb[0].version), (true, right.version));
        let cc = router.client_for(child).await;
        assert_eq!(acquire(&cc, child, 2, item(b"q-n", MODE_WRITE)).await.code, LEASE_CONFLICT);
    });
}

/// No grant and no writer release while the partition is frozen for a split
/// or merge: a record could not be written and the names may be about to
/// move. Renewals, polls and giving a reader back go on. (A READ is decided in
/// memory alone, so only the freeze check refuses it; a writer release's
/// record would also be refused by the frozen write loop.)
#[test]
fn nothing_is_decided_while_the_partition_is_frozen() {
    const PART: u64 = 1605;
    let (mgr_addr, _dir) = cluster(PART, "uuid-leases-frozen");
    let ps_addr = pick_addr();
    start_partition_server(100, mgr_addr, ps_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = PsRouter::new(mgr_addr, ps_addr).client_for(PART).await;
        assert_eq!(acquire(&c, PART, 1, item(b"f-held", MODE_READ)).await.code, LEASE_OK);
        assert_eq!(acquire(&c, PART, 1, item(b"f-written", MODE_WRITE)).await.code, LEASE_OK);
        let freeze = |on: bool| {
            let c = c.clone();
            async move {
                let bytes = c
                    .call(MSG_MERGE_FREEZE, partition_rpc::rkyv_encode(&MergeFreezeReq { part_id: PART, freeze: on }))
                    .await
                    .expect("merge freeze");
                let r: MergeFreezeResp = rkyv_decode(&bytes).expect("decode freeze");
                assert_eq!(r.code, CODE_OK, "freeze {on}: {}", r.message);
            }
        };
        freeze(true).await;
        let refused = acquire(&c, PART, 2, item(b"f-new", MODE_READ)).await;
        assert_eq!(refused.code, LEASE_UNAVAILABLE, "{}", refused.message);
        assert!(refused.message.contains("frozen"), "{}", refused.message);
        assert_eq!(release(&c, PART, 1, b"f-written").await.code, LEASE_UNAVAILABLE);
        let hb = heartbeat(&c, PART, 1, &[b"f-held", b"f-written"]).await;
        assert!(hb[0].held && hb[1].held);
        assert_eq!(release(&c, PART, 1, b"f-held").await.code, LEASE_OK);
        freeze(false).await;
        assert_eq!(acquire(&c, PART, 2, item(b"f-new", MODE_READ)).await.code, LEASE_OK);
        assert_eq!(release(&c, PART, 1, b"f-written").await.code, LEASE_OK);
    });
}
