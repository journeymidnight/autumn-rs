//! Leases between partitions: a data partition P asks the lease's partition M
//! whether a writer's epoch is valid; M proves it still owns its log before it
//! answers; before the next writer is granted every P told must forget (or
//! its word lapse); and an M that opens with leases issued before tells its
//! namespace to forget what earlier instances said.
//!
//! Run with nextest (one process per test): the tests set process-wide
//! parameters and read a process-wide counter.

mod support;

use std::time::{Duration, Instant};

use autumn_rpc::client::RpcClient;
use autumn_rpc::extent_rpc::{FenceExtentReq, MSG_FENCE_EXTENT};
use autumn_rpc::lease_rpc::*;
use autumn_rpc::manager_rpc::{StreamInfoReq, StreamInfoResp, MSG_STREAM_INFO};
use autumn_rpc::partition_rpc::{self, rkyv_decode, rkyv_encode, MergeFreezeReq, MergeFreezeResp, CODE_OK, MSG_MERGE_FREEZE};
use support::leases::*;
use support::*;

/// A data partition's word lasts this long (set for every test here).
const T: Duration = Duration::from_millis(1500);
const M: u64 = 1701;
const P: u64 = 1702;

fn set_params() {
    autumn_partition_server::params().lease_validate_ttl_ms.set(T.as_millis() as u64);
}

/// The manager, one extent node, M = [a, m) and P = [m, z); the node's address.
fn cluster(uuid: &str) -> (std::net::SocketAddr, std::net::SocketAddr, tempfile::TempDir) {
    set_params();
    let mgr_addr = pick_addr();
    let en_addr = pick_addr();
    start_manager(mgr_addr);
    let dir = tempfile::tempdir().expect("tempdir");
    start_extent_node(en_addr, dir.path().to_path_buf(), 1);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.expect("mgr");
        register_node(&mgr, &en_addr.to_string(), uuid).await;
        for (part, start, end) in [(M, &b"a"[..], &b"m"[..]), (P, b"m", b"z")] {
            let (l, r, m) = (create_stream(&mgr, 1).await, create_stream(&mgr, 1).await, create_stream(&mgr, 1).await);
            upsert_partition(&mgr, part, l, r, m, start, end).await;
        }
    });
    (mgr_addr, en_addr, dir)
}

#[test]
fn a_confirmed_writer_is_forgotten_before_the_next_is_granted() {
    let (mgr_addr, _en, _dir) = cluster("uuid-lease-peers-1");
    let ps_addr = pick_addr();
    start_partition_server(81, mgr_addr, ps_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let router = PsRouter::new(mgr_addr, ps_addr);
        let c = router.client_for(M).await;
        router.client_for(P).await;
        let v1 = acquire(&c, M, 1, item(b"f-1", MODE_WRITE)).await.version;
        let resp = try_validate(&c, M, (P, 1), &[(b"f-1", v1), (b"f-1", v1 + 5), (b"f-none", 3)]).await.expect("validate");
        let got: Vec<_> = resp.items.iter().map(|i| (i.valid, i.version)).collect();
        assert_eq!(got[0], (true, v1));
        assert_eq!(got[1], (false, v1));
        assert!(!got[2].0);
        assert!(resp.m_owner_epoch > 0);

        // P acks M's invalidation at once: the next writer is not held for
        // P's word to lapse.
        assert_eq!(release(&c, M, 1, b"f-1").await.code, LEASE_OK);
        let t0 = Instant::now();
        let (next, _) = acquire_waiting(&c, M, 2, item(b"f-1", MODE_WRITE), T * 3).await;
        assert_eq!(next.code, LEASE_OK, "{}", next.message);
        assert!(t0.elapsed() < T / 2, "waited {:?}: P's ack did not open the way", t0.elapsed());
    });
}

#[test]
fn a_partition_that_cannot_be_told_holds_the_next_writer_until_its_word_lapses() {
    let (mgr_addr, _en, _dir) = cluster("uuid-lease-peers-2");
    let ps_addr = pick_addr();
    start_partition_server(82, mgr_addr, ps_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let router = PsRouter::new(mgr_addr, ps_addr);
        let c = router.client_for(M).await;
        router.client_for(P).await;
        // An instance of P newer than the one serving: P refuses to be it,
        // so nothing acks.
        let v1 = acquire(&c, M, 1, item(b"f-2", MODE_WRITE)).await.version;
        let told = try_validate(&c, M, (P, i64::MAX / 2), &[(b"f-2", v1)]).await.expect("validate");
        assert!(told.items[0].valid);
        assert_eq!(release(&c, M, 1, b"f-2").await.code, LEASE_OK);
        let t0 = Instant::now();
        let (next, waits) = acquire_waiting(&c, M, 2, item(b"f-2", MODE_WRITE), T * 4).await;
        assert_eq!(next.code, LEASE_OK, "{}", next.message);
        assert!(waits > 0, "granted without waiting");
        assert!(t0.elapsed() >= T - Duration::from_millis(300), "granted after {:?}, before P's word lapsed", t0.elapsed());
    });
}

/// A partition that is not in a region table fetched after it confirmed
/// holds nothing: the next writer does not wait out its word.
#[test]
fn a_partition_gone_from_the_region_table_holds_nothing() {
    let (mgr_addr, _en, _dir) = cluster("uuid-lease-peers-6");
    // Long enough that waiting it out cannot pass for the table's answer.
    let long = Duration::from_secs(10);
    autumn_partition_server::params().lease_validate_ttl_ms.set(long.as_millis() as u64);
    let ps_addr = pick_addr();
    start_partition_server(87, mgr_addr, ps_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = PsRouter::new(mgr_addr, ps_addr).client_for(M).await;
        let v = acquire(&c, M, 1, item(b"f-3", MODE_WRITE)).await.version;
        assert!(try_validate(&c, M, (999_999, 1), &[(b"f-3", v)]).await.expect("validate").items[0].valid);
        assert_eq!(release(&c, M, 1, b"f-3").await.code, LEASE_OK);
        let t0 = Instant::now();
        let (next, _) = acquire_waiting(&c, M, 2, item(b"f-3", MODE_WRITE), long * 2).await;
        assert_eq!(next.code, LEASE_OK);
        assert!(t0.elapsed() < long / 2, "waited {:?} for a partition that does not exist", t0.elapsed());
    });
}

/// The extent M's log is appending to: the last of its log stream.
async fn log_tail(mgr: &RpcClient) -> u64 {
    let log = get_regions(mgr).await.regions.iter().find(|(id, _)| *id == M).expect("M").1.log_stream;
    let resp = mgr.call(MSG_STREAM_INFO, rkyv_encode(&StreamInfoReq { stream_ids: vec![log] })).await.expect("stream info");
    let info: StreamInfoResp = rkyv_decode(&resp).expect("decode");
    *info.streams[0].1.extent_ids.last().expect("an extent")
}

#[test]
fn a_validation_waits_for_proof_of_ownership_and_a_refused_proof_moves_the_log() {
    let (mgr_addr, en_addr, _dir) = cluster("uuid-lease-peers-3");
    let ps_addr = pick_addr();
    start_partition_server(83, mgr_addr, ps_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.expect("mgr");
        let router = PsRouter::new(mgr_addr, ps_addr);
        let c = router.client_for(M).await;
        let v = acquire(&c, M, 1, item(b"f-4", MODE_WRITE)).await.version;
        assert!(try_validate(&c, M, (P, 1), &[(b"f-4", v)]).await.expect("validate").items[0].valid);

        // A newer owner's fence on the tail's replica: M cannot prove it owns
        // the log, so it does not answer.
        let tail = log_tail(&mgr).await;
        let en = RpcClient::connect(en_addr).await.expect("node");
        en.call(MSG_FENCE_EXTENT, FenceExtentReq { extent_id: tail, owner_epoch: 1 << 40 }.encode())
            .await
            .expect("fence the tail");
        let refused = try_validate(&c, M, (P, 1), &[(b"f-4", v)]).await;
        assert!(refused.as_ref().is_err_and(|e| e.contains("owner probe")), "{refused:?}");

        // The manager still names M the owner: the log moves to a fresh
        // tail and M answers again.
        let deadline = Instant::now() + Duration::from_secs(20);
        let answer = loop {
            match try_validate(&c, M, (P, 1), &[(b"f-4", v)]).await {
                Ok(a) => break a,
                Err(e) => assert!(Instant::now() < deadline, "M never answered again: {e}"),
            }
            compio::time::sleep(Duration::from_millis(200)).await;
        };
        assert!(answer.items[0].valid);
        assert_ne!(log_tail(&mgr).await, tail, "the log did not move");
    });
}

#[test]
fn an_open_tells_the_namespace_to_forget_only_if_it_issued_leases() {
    let (mgr_addr, _en, _dir) = cluster("uuid-lease-peers-4");
    let ps_addr = pick_addr();
    let (stop, join) = start_partition_server_stoppable(84, mgr_addr, ps_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let router = PsRouter::new(mgr_addr, ps_addr);
        let c = router.client_for(M).await;
        router.client_for(P).await;
        assert_eq!(acquire(&c, M, 1, item(b"f-5", MODE_WRITE)).await.code, LEASE_OK);
    });
    stop.shutdown();
    join.join().expect("join PS");
    let before = autumn_partition_server::lease_broadcasts_sent();
    let ps2_addr = pick_addr();
    start_partition_server(84, mgr_addr, ps2_addr);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let router = PsRouter::new(mgr_addr, ps2_addr);
        let c = router.client_for(M).await;
        router.client_for(P).await;
        let deadline = Instant::now() + Duration::from_secs(20);
        while autumn_partition_server::lease_broadcasts_sent() == before {
            assert!(Instant::now() < deadline, "M did not broadcast");
            compio::time::sleep(Duration::from_millis(50)).await;
        }
        // P issued nothing, so only M broadcasts.
        compio::time::sleep(T).await;
        assert_eq!(autumn_partition_server::lease_broadcasts_sent(), before + 1);
        // P acked: a new writer is not held.
        let t0 = Instant::now();
        let (w, _) = acquire_waiting(&c, M, 2, item(b"f-6", MODE_WRITE), T * 3).await;
        assert_eq!(w.code, LEASE_OK);
        assert!(t0.elapsed() < T / 2);
    });
}

/// P is on a PS that is gone when M reopens: M grants no writer until P's
/// word from M's earlier instance has certainly lapsed.
#[test]
fn after_an_open_a_writer_waits_out_a_partition_that_cannot_ack() {
    set_params();
    let mgr_addr = pick_addr();
    let en_addr = pick_addr();
    start_manager(mgr_addr);
    let dir = tempfile::tempdir().expect("tempdir");
    start_extent_node(en_addr, dir.path().to_path_buf(), 1);
    let upsert = |part: u64, start: &'static [u8], end: &'static [u8], uuid: Option<&'static str>| {
        compio::runtime::Runtime::new().unwrap().block_on(async move {
            let mgr = RpcClient::connect(mgr_addr).await.expect("mgr");
            if let Some(uuid) = uuid {
                register_node(&mgr, &en_addr.to_string(), uuid).await;
            }
            let (l, r, m) = (create_stream(&mgr, 1).await, create_stream(&mgr, 1).await, create_stream(&mgr, 1).await);
            upsert_partition(&mgr, part, l, r, m, start, end).await;
        })
    };
    // M on the first PS; P, created once the second registered, on the second.
    upsert(M, b"a", b"m", Some("uuid-lease-peers-5"));
    let (ps1, ps2) = (pick_addr(), pick_addr());
    let (stop1, join1) = start_partition_server_stoppable(85, mgr_addr, ps1);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        PsRouter::new(mgr_addr, ps1).client_for(M).await;
    });
    // No partition yet: it binds no listener until P is placed on it.
    let (stop2, join2) = spawn_partition_server_stoppable(86, mgr_addr, ps2);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let registered = compio::runtime::Runtime::new().unwrap().block_on(async {
            let mgr = RpcClient::connect(mgr_addr).await.expect("mgr");
            get_regions(&mgr).await.ps_details.iter().any(|(id, _)| *id == 86)
        });
        if registered {
            break;
        }
        assert!(Instant::now() < deadline, "PS 86 never registered");
        std::thread::sleep(Duration::from_millis(50));
    }
    upsert(P, b"m", b"z", None);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.expect("mgr");
        let regions = get_regions(&mgr).await;
        let ps_of = |p: u64| regions.regions.iter().find(|(id, _)| *id == p).expect("region").1.ps_id;
        assert_eq!((ps_of(M), ps_of(P)), (85, 86), "placement this test relies on");
        PsRouter::new(mgr_addr, ps2).client_for(P).await;
        let c = PsRouter::new(mgr_addr, ps1).client_for(M).await;
        assert_eq!(acquire(&c, M, 1, item(b"f-7", MODE_WRITE)).await.code, LEASE_OK);
    });
    stop1.shutdown();
    join1.join().expect("join PS 1");
    stop2.shutdown();
    join2.join().expect("join PS 2");

    // Only M's PS comes back; P stays the gone PS's until it is evicted.
    let ps1b = pick_addr();
    let t_start = Instant::now();
    start_partition_server(85, mgr_addr, ps1b);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let router = PsRouter::new(mgr_addr, ps1b);
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut waits = 0;
        let granted = loop {
            if let Ok(c) = router.try_client_for(M).await {
                if let Ok(mut items) = try_acquire(&c, M, 2, vec![item(b"f-8", MODE_WRITE)]).await {
                    let r = items.remove(0);
                    if r.code != LEASE_REVOKE_PENDING {
                        break r;
                    }
                    waits += 1;
                    compio::time::sleep(Duration::from_millis(r.eta_ms as u64)).await;
                    continue;
                }
            }
            assert!(Instant::now() < deadline, "M never served");
            compio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(granted.code, LEASE_OK, "{}", granted.message);
        assert!(waits > 0, "granted while P could still accept the old instance's word");
        // The open came after `t_start`, and its gate lasts a validation's
        // lifetime and margin from it.
        assert!(t_start.elapsed() >= T + Duration::from_millis(300), "granted {:?} after the restart", t_start.elapsed());
    });
}

async fn merge_freeze(c: &RpcClient, part: u64, on: bool) {
    let bytes = c
        .call(MSG_MERGE_FREEZE, partition_rpc::rkyv_encode(&MergeFreezeReq { part_id: part, freeze: on }))
        .await
        .expect("merge freeze");
    let r: MergeFreezeResp = rkyv_decode(&bytes).expect("decode freeze");
    assert_eq!(r.code, CODE_OK, "freeze {on}: {}", r.message);
}

/// After an open with no write since, the log worker has no tail: the first
/// validation commits a base record, which makes it take one, and that
/// record replays at the next open. Frozen, a validation answers
/// `Unavailable` and the log stays where the freeze found it, also when its
/// tail refuses this owner.
#[test]
fn the_first_validation_after_an_open_takes_a_tail_and_a_frozen_one_moves_nothing() {
    let (mgr_addr, en_addr, _dir) = cluster("uuid-lease-peers-7");
    let ps_addr = pick_addr();
    let (stop, join) = start_partition_server_stoppable(88, mgr_addr, ps_addr);
    let v = compio::runtime::Runtime::new().unwrap().block_on(async {
        let router = PsRouter::new(mgr_addr, ps_addr);
        let c = router.client_for(M).await;
        router.client_for(P).await;
        acquire(&c, M, 1, item(b"f-9", MODE_WRITE)).await.version
    });
    stop.shutdown();
    join.join().expect("join PS");
    for round in 0..2 {
        let ps = pick_addr();
        let (stop, join) = start_partition_server_stoppable(88, mgr_addr, ps);
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let router = PsRouter::new(mgr_addr, ps);
            let c = router.client_for(M).await;
            router.client_for(P).await;
            assert!(heartbeat(&c, M, 1, &[b"f-9"]).await[0].held, "round {round}");
            let answer = try_validate(&c, M, (P, 1), &[(b"f-9", v)]).await.expect("validate");
            assert!(answer.items[0].valid, "round {round}");
        });
        stop.shutdown();
        join.join().expect("join PS");
    }

    let ps = pick_addr();
    start_partition_server(88, mgr_addr, ps);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.expect("mgr");
        let router = PsRouter::new(mgr_addr, ps);
        let c = router.client_for(M).await;
        router.client_for(P).await;
        // A merge freeze holds M, and then the worker's tail (taken by this
        // validation) refuses this owner.
        assert!(try_validate(&c, M, (P, 1), &[(b"f-9", v)]).await.expect("validate").items[0].valid);
        merge_freeze(&c, M, true).await;
        let tail = log_tail(&mgr).await;
        let en = RpcClient::connect(en_addr).await.expect("node");
        en.call(MSG_FENCE_EXTENT, FenceExtentReq { extent_id: tail, owner_epoch: 1 << 40 }.encode())
            .await
            .expect("fence the tail");
        let refused = try_validate(&c, M, (P, 1), &[(b"f-9", v)]).await;
        assert!(refused.as_ref().is_err_and(|e| e.contains("frozen")), "{refused:?}");
        compio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(log_tail(&mgr).await, tail, "the log moved while frozen");
        merge_freeze(&c, M, false).await;
    });
}

/// An open tells only its own namespace: a partition of another namespace on
/// a PS that is gone does not hold writers back.
#[test]
fn an_open_tells_only_its_namespace() {
    // Long, so waiting it out is far from the prompt grant.
    let t = Duration::from_secs(4);
    autumn_partition_server::params().lease_validate_ttl_ms.set(t.as_millis() as u64);
    let mgr_addr = pick_addr();
    let en_addr = pick_addr();
    start_manager(mgr_addr);
    let dir = tempfile::tempdir().expect("tempdir");
    start_extent_node(en_addr, dir.path().to_path_buf(), 1);
    let upsert = |part: u64, start: &'static [u8], end: &'static [u8], uuid: Option<&'static str>| {
        compio::runtime::Runtime::new().unwrap().block_on(async move {
            let mgr = RpcClient::connect(mgr_addr).await.expect("mgr");
            if let Some(uuid) = uuid {
                register_node(&mgr, &en_addr.to_string(), uuid).await;
            }
            let (l, r, m) = (create_stream(&mgr, 1).await, create_stream(&mgr, 1).await, create_stream(&mgr, 1).await);
            upsert_partition(&mgr, part, l, r, m, start, end).await;
        })
    };
    const Q: u64 = 1703;
    upsert(M, b"fs/a", b"fs/m", Some("uuid-lease-peers-8"));
    upsert(P, b"fs/m", b"fs0", None);
    let (ps1, ps2) = (pick_addr(), pick_addr());
    let (stop1, join1) = start_partition_server_stoppable(89, mgr_addr, ps1);
    let (stop2, join2) = spawn_partition_server_stoppable(90, mgr_addr, ps2);
    let deadline = Instant::now() + Duration::from_secs(20);
    while !compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.expect("mgr");
        get_regions(&mgr).await.ps_details.iter().any(|(id, _)| *id == 90)
    }) {
        assert!(Instant::now() < deadline, "PS 90 never registered");
        std::thread::sleep(Duration::from_millis(50));
    }
    upsert(Q, b"kvc/", b"kvc0", None);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.expect("mgr");
        let regions = get_regions(&mgr).await;
        let ps_of = |p: u64| regions.regions.iter().find(|(id, _)| *id == p).expect("region").1.ps_id;
        assert_eq!((ps_of(M), ps_of(P), ps_of(Q)), (89, 89, 90), "placement this test relies on");
        PsRouter::new(mgr_addr, ps2).client_for(Q).await;
        let c = PsRouter::new(mgr_addr, ps1).client_for(M).await;
        assert_eq!(acquire(&c, M, 1, item(b"fs/b", MODE_WRITE)).await.code, LEASE_OK);
    });
    stop1.shutdown();
    join1.join().expect("join PS 1");
    stop2.shutdown();
    join2.join().expect("join PS 2");

    let ps1b = pick_addr();
    start_partition_server(89, mgr_addr, ps1b);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let router = PsRouter::new(mgr_addr, ps1b);
        let c = router.client_for(M).await;
        let t0 = Instant::now();
        let (w, _) = acquire_waiting(&c, M, 2, item(b"fs/c", MODE_WRITE), t * 3).await;
        assert_eq!(w.code, LEASE_OK, "{}", w.message);
        assert!(t0.elapsed() < t / 2, "held for {:?}: the open waited on another namespace", t0.elapsed());
    });
}
