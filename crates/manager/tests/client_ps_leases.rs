//! The client's lease API (`autumn_client::lease`) against partition servers:
//! names bound like keys, grouped by partition and grouped again when a split
//! moved them, each answer at its own index; "ask again" answers asked again
//! within the budget, refusals answered at once; polls that survive a split
//! and outwait the first-attempt timeout, with names relative to the binding.

mod support;

use std::time::{Duration, Instant};

use autumn_client::lease::{Grant, LeaseHolder, Want};
use autumn_client::{AutumnError, ClusterClient};
use autumn_rpc::client::RpcClient;
use autumn_rpc::lease_rpc::*;
use autumn_rpc::partition_rpc::{
    self, rkyv_decode, MergeFreezeReq, MergeFreezeResp, SplitPartReq, SplitPartResp, CODE_OK, MSG_MERGE_FREEZE,
    MSG_SPLIT_PART,
};
use support::*;

const PART: u64 = 1801;
const REVOKE_GRACE_MS: u64 = 1500;
const BUDGET: Duration = Duration::from_secs(20);

fn cluster(uuid: &str) -> (std::net::SocketAddr, std::net::SocketAddr, tempfile::TempDir) {
    autumn_partition_server::params().lease_grace_ms.set(0);
    autumn_partition_server::params().lease_revoke_grace_ms.set(REVOKE_GRACE_MS);
    let mgr_addr = pick_addr();
    let en_addr = pick_addr();
    start_manager(mgr_addr);
    let dir = tempfile::tempdir().expect("tempdir");
    start_extent_node(en_addr, dir.path().to_path_buf(), 1);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.expect("mgr");
        register_node(&mgr, &en_addr.to_string(), uuid).await;
        let (l, r, m) = (create_stream(&mgr, 1).await, create_stream(&mgr, 1).await, create_stream(&mgr, 1).await);
        upsert_partition(&mgr, PART, l, r, m, b"a", b"z").await;
    });
    let ps_addr = pick_addr();
    start_partition_server(71, mgr_addr, ps_addr);
    compio::runtime::Runtime::new().unwrap().block_on(create_namespaces(mgr_addr, &["fs"]));
    (mgr_addr, ps_addr, dir)
}

fn granted(r: &Result<Grant, AutumnError>) -> u64 {
    match r {
        Ok(Grant::Granted { version, .. }) => *version,
        other => panic!("expected a grant, got {other:?}"),
    }
}

async fn merge_freeze(c: &RpcClient, part: u64, on: bool) {
    let bytes = c
        .call(MSG_MERGE_FREEZE, partition_rpc::rkyv_encode(&MergeFreezeReq { part_id: part, freeze: on }))
        .await
        .expect("merge freeze");
    let r: MergeFreezeResp = rkyv_decode(&bytes).expect("decode freeze");
    assert_eq!(r.code, CODE_OK, "freeze {on}: {}", r.message);
}

#[test]
fn names_are_bound_like_keys_and_events_come_back_relative() {
    let (mgr_addr, _ps, _dir) = cluster("uuid-client-leases-1");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let a = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("client a");
        let b = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("client b");
        let (ha, hb) = (LeaseHolder::new(CLIENT_KIND_TOOL, "a"), LeaseHolder::new(CLIENT_KIND_TOOL, "b"));

        // One call, several names, each answered.
        let got = a.lease_acquire(&ha, &[Want::new(b"n1".to_vec(), MODE_WRITE), Want::new(b"n2".to_vec(), MODE_WRITE)]).await;
        let v1 = granted(&got[0]);
        granted(&got[1]);
        let refused = b.lease_acquire(&hb, &[Want::new(b"n1".to_vec(), MODE_WRITE), Want::new(b"n1".to_vec(), MODE_READ)]).await;
        assert!(matches!(refused[0], Ok(Grant::Conflict(_))), "{:?}", refused[0]);
        assert_eq!(granted(&refused[1]), v1);
        assert_eq!(a.lease_heartbeat(&ha, &[b"n1".to_vec()]).await[0].as_ref().unwrap(), &(true, v1));

        // B hears A close n1, by its relative name.
        let part = b.lease_partition(b"n1").await.expect("partition");
        assert_eq!(part, PART);
        let poll = b.lease_poll(&hb, part, Duration::from_secs(5));
        let close = async {
            compio::time::sleep(Duration::from_millis(200)).await;
            a.lease_release(&ha, &[b"n1".to_vec()], BUDGET).await
        };
        let (polled, released) = futures::join!(poll, close);
        assert!(released[0].is_ok());
        let polled = polled.expect("poll");
        assert_eq!(polled.len(), 1, "{polled:?}");
        assert_eq!((polled[0].name.as_slice(), polled[0].kind), (&b"n1"[..], EVENT_WRITER_CLOSED));
        assert!(polled[0].version > v1);

        // with_value reads the key under the same binding.
        a.put(b"k", b"value".to_vec(), Default::default()).await.expect("put");
        let mut want = Want::new(b"k".to_vec(), MODE_READ);
        want.with_value = true;
        let got = b.lease_acquire(&hb, &[want]).await;
        assert!(matches!(&got[0], Ok(Grant::Granted { value: Some(v), .. }) if v == b"value"), "{:?}", got[0]);
    });
}

#[test]
fn a_split_regroups_the_names_and_a_poll_follows_it() {
    let (mgr_addr, ps_addr, _dir) = cluster("uuid-client-leases-2");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let a = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("client a");
        let b = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("client b");
        let c = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("client c");
        let (ha, hb, hc) =
            (LeaseHolder::new(CLIENT_KIND_TOOL, "a"), LeaseHolder::new(CLIENT_KIND_TOOL, "b"), LeaseHolder::new(CLIENT_KIND_TOOL, "c"));
        // Routing cached before the split.
        for client in [&a, &c] {
            assert_eq!(client.lease_partition(b"\x10x").await.unwrap(), PART);
            assert_eq!(client.lease_partition(b"\xf0x").await.unwrap(), PART);
        }

        let ps = PsRouter::new(mgr_addr, ps_addr).client_for(PART).await;
        let bytes = ps
            .call(MSG_SPLIT_PART, partition_rpc::rkyv_encode(&SplitPartReq { part_id: PART, at_key: Some(b"fs/\x80".to_vec()), op_id: 0 }))
            .await
            .expect("split");
        let sr: SplitPartResp = rkyv_decode(&bytes).expect("decode split");
        assert_eq!(sr.code, CODE_OK, "split: {}", sr.message);

        // B holds a name in the right half.
        granted(&b.lease_acquire(&hb, &[Want::new(b"\xf0z".to_vec(), MODE_WRITE)]).await[0]);
        assert_ne!(b.lease_partition(b"\xf0z").await.unwrap(), PART);

        // A's stale cache sends all three to one partition, which refuses the
        // frame; they go out again in two groups, and each answer lands at its
        // own index.
        let got = a
            .lease_acquire(
                &ha,
                &[
                    Want::new(b"\xf0z".to_vec(), MODE_WRITE),
                    Want::new(b"\x10x".to_vec(), MODE_WRITE),
                    Want::new(b"\xf0x".to_vec(), MODE_WRITE),
                ],
            )
            .await;
        assert!(matches!(got[0], Ok(Grant::Conflict(_))), "{:?}", got[0]);
        granted(&got[1]);
        granted(&got[2]);

        // C's cache still has the left half's old region epoch: its poll is
        // refused, routed anew and asked again, not reported as lost events.
        let polled = c.lease_poll(&hc, PART, Duration::from_millis(300)).await;
        assert!(polled.is_ok(), "{polled:?}");
    });
}

#[test]
fn ask_again_answers_are_asked_again_and_refusals_are_not() {
    let (mgr_addr, ps_addr, _dir) = cluster("uuid-client-leases-3");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let a = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("client a");
        let b = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("client b");
        let (ha, hb) = (LeaseHolder::new(CLIENT_KIND_TOOL, "a"), LeaseHolder::new(CLIENT_KIND_TOOL, "b"));

        // A forced take-over answers "ask again after the grace"; the waiting
        // call rides it out, asking again for that name alone, and its answer
        // lands at its own index.
        let held = b.lease_acquire(&hb, &[Want::new(b"c1".to_vec(), MODE_WRITE), Want::new(b"f1".to_vec(), MODE_WRITE)]).await;
        for r in &held {
            granted(r);
        }
        let mut force = Want::new(b"f1".to_vec(), MODE_WRITE);
        force.force = true;
        let t0 = Instant::now();
        let got = a.lease_acquire_waiting(&ha, &[Want::new(b"c1".to_vec(), MODE_WRITE), force], BUDGET).await;
        assert!(matches!(got[0], Ok(Grant::Conflict(_))), "{:?}", got[0]);
        granted(&got[1]);
        assert!(t0.elapsed() >= Duration::from_millis(REVOKE_GRACE_MS - 100), "granted after {:?}", t0.elapsed());
        assert!(!b.lease_heartbeat(&hb, &[b"f1".to_vec()]).await[0].as_ref().unwrap().0);

        // While the partition is frozen a writer's release and a new grant are
        // answered "ask again"; both go through once it thaws.
        let ps = PsRouter::new(mgr_addr, ps_addr).client_for(PART).await;
        merge_freeze(&ps, PART, true).await;
        let (names, wants) = ([b"f1".to_vec()], [Want::new(b"f2".to_vec(), MODE_WRITE)]);
        let release = a.lease_release(&ha, &names, BUDGET);
        let acquire = a.lease_acquire_waiting(&ha, &wants, BUDGET);
        let thaw = async {
            compio::time::sleep(Duration::from_millis(500)).await;
            merge_freeze(&ps, PART, false).await;
        };
        let (released, acquired, ()) = futures::join!(release, acquire, thaw);
        assert!(released[0].is_ok(), "{:?}", released[0]);
        granted(&acquired[0]);

        // A refusal no routing can cure comes back at once, as itself.
        let stranger = ClusterClient::connect(&mgr_addr.to_string(), "nope").await.expect("client");
        let t0 = Instant::now();
        let got = stranger.lease_acquire(&ha, &[Want::new(b"x".to_vec(), MODE_READ)]).await;
        assert!(matches!(got[0], Err(AutumnError::NamespaceUnknown(_))), "{:?}", got[0]);
        assert!(t0.elapsed() < Duration::from_secs(2), "refused after {:?}", t0.elapsed());
    });
}

#[test]
fn a_poll_outwaits_the_first_attempt_timeout() {
    let (mgr_addr, _ps, _dir) = cluster("uuid-client-leases-4");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("client");
        c.set_first_attempt_timeout(Some(Duration::from_millis(500)));
        let hc = LeaseHolder::new(CLIENT_KIND_TOOL, "c");
        let t0 = Instant::now();
        let polled = c.lease_poll(&hc, PART, Duration::from_millis(1500)).await;
        assert_eq!(polled.expect("poll"), vec![]);
        assert!(t0.elapsed() >= Duration::from_millis(1400), "answered after {:?}", t0.elapsed());
    });
}
