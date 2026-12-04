//! Writes under a lease. The partition issuing the lease (M) compares a
//! write's epoch with the name's writer slot directly; any other partition (P)
//! asks M and keeps M's word for a while (`--lease-validate-ttl-ms`), asking
//! once per name however many writes wait. A new writer is granted only after
//! every P that M told has forgotten, and a P forgets only after the writes it
//! let in on that word are done. A write held for M's word keeps its key's
//! order, and is refused Unavailable if M cannot answer.
//!
//! Run with nextest (one process per test): the tests set process-wide
//! parameters and holds and read a process-wide counter.

mod support;

use std::time::{Duration, Instant};

use autumn_client::lease::{Grant, LeaseHolder, Want};
use autumn_client::{AutumnError, ClusterClient, WriteLease, WriteOptions};
use autumn_partition_server::background::set_write_hold;
use autumn_partition_server::lease_validations_asked;
use autumn_rpc::client::RpcClient;
use autumn_rpc::lease_rpc::*;
use autumn_rpc::partition_rpc::{
    self, rkyv_decode, MergeFreezeReq, MergeFreezeResp, PutReq, PutResp, CODE_OK, CODE_UNAVAILABLE, MSG_MERGE_FREEZE,
};
use autumn_rpc::{RpcError, StatusCode};
use support::*;

/// The lease's partition, [a, n/m); the data partition, [n/m, z).
const M: u64 = 1801;
const P: u64 = 1802;

struct Cluster {
    mgr: std::net::SocketAddr,
    ps: std::net::SocketAddr,
    _dir: tempfile::TempDir,
}

/// `ttl`: how long P keeps M's word; `timeout`: how long P waits for it.
fn cluster(uuid: &str, ttl: Duration, timeout: Duration) -> Cluster {
    autumn_partition_server::params().lease_validate_ttl_ms.set(ttl.as_millis() as u64);
    autumn_partition_server::params().lease_validate_timeout_ms.set(timeout.as_millis() as u64);
    autumn_partition_server::params().lease_grace_ms.set(0);
    let mgr = pick_addr();
    let en = pick_addr();
    start_manager(mgr);
    let dir = tempfile::tempdir().expect("tempdir");
    start_extent_node(en, dir.path().to_path_buf(), 1);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = RpcClient::connect(mgr).await.expect("mgr");
        register_node(&c, &en.to_string(), uuid).await;
        for (part, start, end) in [(M, &b"a"[..], &b"n/m"[..]), (P, b"n/m", b"z")] {
            let (l, r, m) = (create_stream(&c, 1).await, create_stream(&c, 1).await, create_stream(&c, 1).await);
            upsert_partition(&c, part, l, r, m, start, end).await;
        }
    });
    let ps = pick_addr();
    start_partition_server(91, mgr, ps);
    compio::runtime::Runtime::new().unwrap().block_on(create_namespaces(mgr, &["n"]));
    Cluster { mgr, ps, _dir: dir }
}

async fn client(c: &Cluster) -> ClusterClient {
    let client = ClusterClient::connect(&c.mgr.to_string(), "n").await.expect("connect");
    client.set_rpc_timeout(Duration::from_secs(30));
    client
}

/// A writer slot on `name` for `holder`, waited for; its epoch.
async fn writer(c: &ClusterClient, holder: &LeaseHolder, name: &[u8]) -> u64 {
    match c.lease_acquire_waiting(holder, &[Want::new(name.to_vec(), MODE_WRITE)], Duration::from_secs(20)).await.pop().unwrap() {
        Ok(Grant::Granted { version, .. }) => version,
        other => panic!("writer slot on {name:?}: {other:?}"),
    }
}

fn under(name: &[u8], epoch: u64) -> WriteOptions {
    WriteOptions::fenced(WriteLease::new(name.to_vec(), epoch))
}

fn fenced(r: Result<(), AutumnError>) -> bool {
    matches!(r, Err(AutumnError::Fenced(_)))
}

async fn freeze(c: &RpcClient, part: u64, on: bool) {
    let bytes = c
        .call(MSG_MERGE_FREEZE, partition_rpc::rkyv_encode(&MergeFreezeReq { part_id: part, freeze: on }))
        .await
        .expect("merge freeze");
    let r: MergeFreezeResp = rkyv_decode(&bytes).expect("decode freeze");
    assert_eq!(r.code, CODE_OK, "freeze {on}: {}", r.message);
}

/// A raw put to P of the wire key `key` (the SDK would retry what this
/// reports).
async fn raw_put(p: &RpcClient, key: &[u8], value: &[u8], lease: Option<(&[u8], u64)>) -> Result<u8, RpcError> {
    let (lease_name, lease_epoch) = lease.map_or((Vec::new(), 0), |(n, e)| (n.to_vec(), e));
    let put = PutReq { part_id: P, key: key.to_vec(), expires_at: 0, region_epoch: 0, lease_name, lease_epoch, evict_rank: 0 };
    let bytes = p.call_put(put, value.to_vec()).await?;
    Ok(rkyv_decode::<PutResp>(&bytes).expect("decode PutResp").code)
}

#[test]
fn writes_are_compared_where_the_lease_is_and_confirmed_elsewhere() {
    let c = cluster("uuid-lease-writes-1", Duration::from_secs(5), Duration::from_secs(3));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = client(&c).await;
        let holder = LeaseHolder::new(CLIENT_KIND_TOOL, "a");
        let v = writer(&client, &holder, b"f").await;
        assert_eq!(client.lease_partition(b"f").await.unwrap(), M);
        assert_eq!(client.lease_partition(b"x").await.unwrap(), P);

        // On M: compared, nothing asked.
        let asked = lease_validations_asked();
        client.put(b"b", b"1", under(b"f", v)).await.expect("the writer's epoch on M");
        assert!(fenced(client.put(b"b", b"2", under(b"f", v + 1)).await), "another epoch on M");
        assert_eq!(lease_validations_asked(), asked);

        // On P: asked once, then kept.
        client.put(b"x", b"1", under(b"f", v)).await.expect("the writer's epoch on P");
        assert_eq!(lease_validations_asked(), asked + 1);
        client.put(b"x2", b"1", under(b"f", v)).await.expect("again, on M's kept word");
        assert_eq!(lease_validations_asked(), asked + 1);
        assert!(fenced(client.put(b"x3", b"2", under(b"f", v + 1)).await), "another epoch on P");
        assert_eq!(client.get(b"x3").await.unwrap(), None);

        // Concurrent writes of one name wait for one answer.
        let vg = writer(&client, &holder, b"g").await;
        let asked = lease_validations_asked();
        let keys: Vec<Vec<u8>> = (0..8).map(|i| format!("y{i}").into_bytes()).collect();
        let puts = keys.iter().map(|k| client.put(k, b"v", under(b"g", vg)));
        for r in futures::future::join_all(puts).await {
            r.expect("a concurrent write");
        }
        assert_eq!(lease_validations_asked(), asked + 1, "one question for eight writes");

        // A lease name in another namespace than the key's is refused.
        let raw = ClusterClient::connect_raw(&c.mgr.to_string()).await.expect("raw");
        let r = raw.put(b"n/z1", b"v", WriteOptions::fenced(WriteLease::new(&b"o/f"[..], v))).await;
        assert!(matches!(r, Err(AutumnError::InvalidArgument(_))), "{r:?}");
    });
}

#[test]
fn a_new_writer_closes_the_data_partition_to_the_old_one() {
    let c = cluster("uuid-lease-writes-2", Duration::from_secs(5), Duration::from_secs(3));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = client(&c).await;
        let (a, b) = (LeaseHolder::new(CLIENT_KIND_TOOL, "a"), LeaseHolder::new(CLIENT_KIND_TOOL, "b"));
        let v1 = writer(&client, &a, b"f").await;
        client.put(b"x", b"a1", under(b"f", v1)).await.expect("A on P");
        assert!(client.lease_release(&a, &[b"f".to_vec()], Duration::from_secs(5)).await[0].is_ok());
        // P acks M's invalidation at once: B is not held for P's word to lapse.
        let t0 = Instant::now();
        let v2 = writer(&client, &b, b"f").await;
        assert!(t0.elapsed() < Duration::from_secs(2), "waited {:?}", t0.elapsed());
        assert!(v2 > v1);
        assert!(fenced(client.put(b"x", b"a2", under(b"f", v1)).await), "A's word on P was taken back");
        client.put(b"x", b"b1", under(b"f", v2)).await.expect("B on P");
        assert_eq!(client.get(b"x").await.unwrap().as_deref(), Some(&b"b1"[..]));
    });
}

#[test]
fn an_invalidation_waits_for_the_writes_let_in_on_the_word_it_takes_back() {
    let c = cluster("uuid-lease-writes-3", Duration::from_secs(8), Duration::from_secs(3));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = client(&c).await;
        let (a, b) = (LeaseHolder::new(CLIENT_KIND_TOOL, "a"), LeaseHolder::new(CLIENT_KIND_TOOL, "b"));
        let v1 = writer(&client, &a, b"f").await;
        client.put(b"x0", b"a", under(b"f", v1)).await.expect("A's first write on P");
        // A's next write on P is let in on M's kept word and held before its
        // append.
        set_write_hold(Some(b"n/xh".to_vec()));
        let held = client.put(b"xh", b"a-held", under(b"f", v1));
        let rest = async {
            compio::time::sleep(Duration::from_millis(300)).await;
            assert!(client.lease_release(&a, &[b"f".to_vec()], Duration::from_secs(5)).await[0].is_ok());
            // P cannot ack while the write it let in is in flight: B waits.
            let r = client.lease_acquire(&b, &[Want::new(b"f".to_vec(), MODE_WRITE)]).await.pop().unwrap();
            assert!(matches!(r, Ok(Grant::RevokePending(_))), "B granted while A's admitted write was in flight: {r:?}");
            compio::time::sleep(Duration::from_millis(1500)).await;
            let r = client.lease_acquire(&b, &[Want::new(b"f".to_vec(), MODE_WRITE)]).await.pop().unwrap();
            assert!(matches!(r, Ok(Grant::RevokePending(_))), "B granted while A's admitted write was in flight: {r:?}");
            let t0 = Instant::now();
            set_write_hold(None);
            let v2 = writer(&client, &b, b"f").await;
            assert!(t0.elapsed() < Duration::from_secs(3), "B waited {:?} after the write landed", t0.elapsed());
            v2
        };
        let (landed, v2) = futures::join!(held, rest);
        landed.expect("a write let in before the change lands");
        assert!(v2 > v1);
        assert_eq!(client.get(b"xh").await.unwrap().as_deref(), Some(&b"a-held"[..]));
    });
}

#[test]
fn a_frozen_data_partition_answers_invalidations_once_it_thaws() {
    let c = cluster("uuid-lease-writes-4", Duration::from_secs(8), Duration::from_secs(3));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = client(&c).await;
        let (a, b) = (LeaseHolder::new(CLIENT_KIND_TOOL, "a"), LeaseHolder::new(CLIENT_KIND_TOOL, "b"));
        let v1 = writer(&client, &a, b"f").await;
        client.put(b"x", b"a", under(b"f", v1)).await.expect("A on P");
        let p = PsRouter::new(c.mgr, c.ps).client_for(P).await;
        freeze(&p, P, true).await;
        assert!(client.lease_release(&a, &[b"f".to_vec()], Duration::from_secs(5)).await[0].is_ok());
        compio::time::sleep(Duration::from_millis(1000)).await;
        let r = client.lease_acquire(&b, &[Want::new(b"f".to_vec(), MODE_WRITE)]).await.pop().unwrap();
        assert!(matches!(r, Ok(Grant::RevokePending(_))), "B granted while P was frozen: {r:?}");
        freeze(&p, P, false).await;
        let t0 = Instant::now();
        writer(&client, &b, b"f").await;
        assert!(t0.elapsed() < Duration::from_secs(3), "B waited {:?} after P thawed", t0.elapsed());
    });
}

#[test]
fn a_write_held_for_its_lease_keeps_its_key_s_order_and_fails_unconfirmed() {
    let c = cluster("uuid-lease-writes-5", Duration::from_secs(5), Duration::from_millis(1500));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = client(&c).await;
        let holder = LeaseHolder::new(CLIENT_KIND_TOOL, "a");
        let v = writer(&client, &holder, b"f").await;
        let router = PsRouter::new(c.mgr, c.ps);
        let (m, p) = (router.client_for(M).await, router.client_for(P).await);

        // M frozen: P's question waits. A later anonymous write of the same
        // key waits behind the held one, so it lands last.
        freeze(&m, M, true).await;
        let first = raw_put(&p, b"n/xk", b"leased", Some((b"n/f", v)));
        let second = async {
            compio::time::sleep(Duration::from_millis(100)).await;
            raw_put(&p, b"n/xk", b"after", None).await
        };
        let thaw = async {
            compio::time::sleep(Duration::from_millis(400)).await;
            freeze(&m, M, false).await;
        };
        let (first, second, ()) = futures::join!(first, second, thaw);
        assert_eq!(first.expect("first"), CODE_OK);
        assert_eq!(second.expect("second"), CODE_OK);
        assert_eq!(client.get(b"xk").await.unwrap().as_deref(), Some(&b"after"[..]), "the later write landed first");

        // M frozen past P's timeout: the write is refused, not applied.
        freeze(&m, M, true).await;
        let t0 = Instant::now();
        let r = raw_put(&p, b"n/xk2", b"never", Some((b"n/f2", 1))).await;
        assert!(matches!(&r, Err(RpcError::Status { code: StatusCode::Unavailable, .. })), "{r:?}");
        assert!(t0.elapsed() >= Duration::from_millis(1400), "answered after {:?}", t0.elapsed());
        freeze(&m, M, false).await;
        assert_eq!(client.get(b"xk2").await.unwrap(), None);
    });
}

/// A held write refused when it is admitted again (P froze while M was
/// answering) leaves its key free: a later write of that key goes through.
#[test]
fn a_held_write_refused_on_its_second_admission_leaves_its_key_free() {
    let c = cluster("uuid-lease-writes-6", Duration::from_secs(5), Duration::from_secs(3));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = client(&c).await;
        let holder = LeaseHolder::new(CLIENT_KIND_TOOL, "a");
        let v = writer(&client, &holder, b"f").await;
        let router = PsRouter::new(c.mgr, c.ps);
        let (m, p) = (router.client_for(M).await, router.client_for(P).await);

        freeze(&m, M, true).await;
        let held = raw_put(&p, b"n/xk", b"leased", Some((b"n/f", v)));
        let freeze_p_then_thaw_m = async {
            compio::time::sleep(Duration::from_millis(200)).await;
            freeze(&p, P, true).await;
            freeze(&m, M, false).await;
        };
        let (held, ()) = futures::join!(held, freeze_p_then_thaw_m);
        assert_eq!(held.expect("held write"), CODE_UNAVAILABLE, "admitted again while P was frozen");
        freeze(&p, P, false).await;

        let r = compio::time::timeout(Duration::from_secs(3), raw_put(&p, b"n/xk", b"after", None)).await;
        assert!(matches!(r, Ok(Ok(CODE_OK))), "a later write of the key: {r:?}");
    });
}

/// A released write that finds a word it was admitted on gone when it is
/// admitted again is held again, and the later write of its key it was
/// holding back stays behind it.
#[test]
fn a_write_held_again_keeps_the_later_write_of_its_key_behind_it() {
    let c = cluster("uuid-lease-writes-7", Duration::from_secs(2), Duration::from_millis(1900));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = client(&c).await;
        let holder = LeaseHolder::new(CLIENT_KIND_TOOL, "a");
        let (vf, vg) = (writer(&client, &holder, b"f").await, writer(&client, &holder, b"g").await);
        let router = PsRouter::new(c.mgr, c.ps);
        let (m, p) = (router.client_for(M).await, router.client_for(P).await);

        // P takes M's word on f; it lapses 2 s after it was asked.
        client.put(b"xa", b"0", under(b"f", vf)).await.expect("word on f");
        let word_f = Instant::now();
        compio::time::sleep(Duration::from_millis(800)).await;
        freeze(&m, M, true).await;
        // f's op is admitted on the word; g's is asked about while M is
        // frozen, so the batch is held, and a write of xb behind it.
        let items: [(&[u8], bytes::Bytes); 2] = [(b"xa", bytes::Bytes::from_static(b"A")), (b"xb", bytes::Bytes::from_static(b"A"))];
        let leases = [WriteLease::new(b"f".to_vec(), vf), WriteLease::new(b"g".to_vec(), vg)];
        let batch = client.put_many_leased(&items, &leases);
        let later = async {
            compio::time::sleep(Duration::from_millis(100)).await;
            raw_put(&p, b"n/xb", b"B", None).await
        };
        // M answers on g after f's word lapsed: the batch is held again, for f.
        let thaw = async {
            compio::time::sleep((word_f + Duration::from_millis(2300)).saturating_duration_since(Instant::now())).await;
            freeze(&m, M, false).await;
        };
        let (batch, later, ()) = futures::join!(batch, later, thaw);
        assert!(batch.iter().all(|r| r.is_ok()), "{batch:?}");
        assert_eq!(later.expect("later write"), CODE_OK);
        assert_eq!(client.get(b"xb").await.unwrap().as_deref(), Some(&b"B"[..]), "the later write landed first");
        assert!(lease_validations_asked() >= 3, "f was not asked again: {}", lease_validations_asked());
    });
}
