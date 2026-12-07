//! Directory leases issued by a partition server: DIR_MUTATE (many holders,
//! in memory, at the name's version) and DIR_DELEG (the writer slot). A
//! delegation moves the version, so a DIR_MUTATE holder's late writes are
//! refused on the lease's partition (M) and on any other (P); DIR_MUTATE or
//! EXCLUSIVE recalls a delegation, the request waiting on the partition until
//! the holder releases (or is deposed after the grace, later while it says it
//! is flushing); keys under the name's pending suffix send DIR_MUTATE and
//! DIR_DELEG to settle first; a reopen loses DIR_MUTATE holders, and a
//! partition that only confirmed DIR_MUTATE words still tells the namespace
//! to forget them when it reopens.
//!
//! Run with nextest (one process per test): the tests set process-wide
//! parameters and read process-wide counters.

mod support;

use std::time::{Duration, Instant};

use autumn_client::lease::{Grant, LeaseHolder, Pending, Want};
use autumn_client::{AutumnError, ClusterClient, WriteLease, WriteOptions};
use autumn_rpc::client::RpcClient;
use autumn_rpc::lease_rpc::*;
use support::*;

/// The lease's partition M = [a, n/d\x02\x05): it holds the directory `d`
/// (bound `n/d`) and the start of its pending range `n/d\x02`; P holds the
/// rest of that range and `n/x`.
const M: u64 = 1901;
const P: u64 = 1902;
const M_END: &[u8] = b"n/d\x02\x05";
/// A data partition keeps M's word this long.
const WORD: Duration = Duration::from_millis(1500);
const SUFFIX: &[u8] = &[0x02];

struct Cluster {
    mgr: std::net::SocketAddr,
    _dir: tempfile::TempDir,
}

fn cluster(uuid: &str, grace: Duration) -> Cluster {
    let p = autumn_partition_server::params();
    p.lease_validate_ttl_ms.set(WORD.as_millis() as u64);
    p.lease_grace_ms.set(0);
    p.lease_revoke_grace_ms.set(grace.as_millis() as u64);
    let mgr = pick_addr();
    let en = pick_addr();
    start_manager(mgr);
    let dir = tempfile::tempdir().expect("tempdir");
    start_extent_node(en, dir.path().to_path_buf(), 1);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let c = RpcClient::connect(mgr).await.expect("mgr");
        register_node(&c, &en.to_string(), uuid).await;
        for (part, start, end) in [(M, &b"a"[..], M_END), (P, M_END, b"z")] {
            let (l, r, m) = (create_stream(&c, 1).await, create_stream(&c, 1).await, create_stream(&c, 1).await);
            upsert_partition(&c, part, l, r, m, start, end).await;
        }
    });
    Cluster { mgr, _dir: dir }
}

/// `cluster` with a partition server serving both partitions.
fn served(uuid: &str, grace: Duration) -> Cluster {
    let c = cluster(uuid, grace);
    start_partition_server(85, c.mgr, pick_addr());
    c
}

async fn client(c: &Cluster) -> ClusterClient {
    create_namespaces(c.mgr, &["n"]).await;
    let client = ClusterClient::connect(&c.mgr.to_string(), "n").await.expect("connect");
    client.set_rpc_timeout(Duration::from_secs(30));
    client
}

fn want(mode: u8) -> Want {
    Want::new(b"d".to_vec(), mode)
}

fn with_pending(mode: u8) -> Want {
    Want { pending_suffix: SUFFIX.to_vec(), ..want(mode) }
}

/// One acquire, answered as it is.
async fn ask(c: &ClusterClient, h: &LeaseHolder, w: Want) -> Grant {
    c.lease_acquire(h, &[w]).await.pop().unwrap().expect("acquire")
}

/// An acquire asked again while the partition says so; its version.
async fn granted(c: &ClusterClient, h: &LeaseHolder, w: Want) -> u64 {
    match c.lease_acquire_waiting(h, &[w], Duration::from_secs(20)).await.pop().unwrap() {
        Ok(Grant::Granted { version, .. }) => version,
        other => panic!("not granted: {other:?}"),
    }
}

async fn release(c: &ClusterClient, h: &LeaseHolder) {
    release_name(c, h, b"d").await;
}

async fn release_name(c: &ClusterClient, h: &LeaseHolder, name: &[u8]) {
    c.lease_release(h, &[name], Duration::from_secs(10)).await.pop().unwrap().expect("release");
}

fn under(epoch: u64) -> WriteOptions {
    WriteOptions::fenced(WriteLease::new(b"d".to_vec(), epoch))
}

fn fenced(r: Result<(), AutumnError>) -> bool {
    matches!(r, Err(AutumnError::Fenced(_)))
}

fn holder(n: &str) -> LeaseHolder {
    LeaseHolder::new(CLIENT_KIND_TOOL, n)
}

/// DIR_MUTATE holders share the name's version and write under it on M and
/// on P; a delegation is refused while they hold it, and once granted moves
/// the version past theirs everywhere.
#[test]
fn a_delegation_fences_the_writes_of_dir_mutate_holders() {
    let c = served("uuid-dir-leases-1", Duration::from_secs(5));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = client(&c).await;
        assert_eq!(client.lease_partition(b"d").await.unwrap(), M);
        assert_eq!(client.lease_partition(b"x").await.unwrap(), P);
        let (a, b, d) = (holder("a"), holder("b"), holder("deleg"));
        let v = granted(&client, &a, want(MODE_DIR_MUTATE)).await;
        assert_eq!(granted(&client, &b, want(MODE_DIR_MUTATE)).await, v, "DIR_MUTATE moved the version");
        client.put(b"b", b"1", under(v)).await.expect("a DIR_MUTATE write on M");
        client.put(b"x", b"1", under(v)).await.expect("a DIR_MUTATE write on P");
        assert!(matches!(ask(&client, &d, want(MODE_DIR_DELEG)).await, Grant::Conflict(_)), "delegated over DIR_MUTATE holders");
        release(&client, &a).await;
        client.put(b"b", b"2", under(v)).await.expect("one holder left");
        release(&client, &b).await;
        assert!(fenced(client.put(b"b", b"3", under(v)).await), "a write with nobody holding the name");

        // P's word on `v` holds the delegation back until it lapses.
        let vd = granted(&client, &d, want(MODE_DIR_DELEG)).await;
        assert!(vd > v);
        assert!(fenced(client.put(b"b", b"4", under(v)).await), "an old DIR_MUTATE write on M");
        assert!(fenced(client.put(b"x", b"4", under(v)).await), "an old DIR_MUTATE write on P");
        client.put(b"b", b"5", under(vd)).await.expect("the delegation's write on M");
        client.put(b"x", b"5", under(vd)).await.expect("the delegation's write on P");
    });
}

/// DIR_MUTATE recalls a delegation: the holder hears it, releases, and the
/// waiting request is answered then, not after the whole grace.
#[test]
fn a_recall_answers_the_waiting_request_once_the_holder_releases() {
    let grace = Duration::from_secs(5);
    let c = served("uuid-dir-leases-2", grace);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = std::rc::Rc::new(client(&c).await);
        let (a, b) = (holder("a"), std::rc::Rc::new(holder("b")));
        let vd = granted(&client, &a, want(MODE_DIR_DELEG)).await;
        let t0 = Instant::now();
        let asking = {
            let (client, b) = (client.clone(), b.clone());
            compio::runtime::spawn(async move { ask(&client, &b, want(MODE_DIR_MUTATE)).await })
        };
        let events = client.lease_poll(&a, M, Duration::from_secs(5)).await.expect("poll");
        assert!(events.iter().any(|e| e.name == b"d" && e.kind == EVENT_WILL_REVOKE_IN), "{events:?}");
        compio::time::sleep(Duration::from_millis(100)).await;
        release(&client, &a).await;
        let answer = asking.await.expect("acquire task");
        let took = t0.elapsed();
        let Grant::Granted { version, .. } = answer else { panic!("not granted on the release: {answer:?}") };
        assert!(version > vd);
        assert!(took < grace - Duration::from_secs(1), "answered {took:?} after the release, the grace is {grace:?}");
    });
}

/// A holder that does not release is deposed after the grace, and its late
/// writes are refused; one that keeps saying it is flushing holds the
/// deposition off up to the cap.
#[test]
fn an_unreleased_delegation_is_deposed_after_the_grace_or_the_cap() {
    let grace = Duration::from_millis(1000);
    let cap = Duration::from_millis(3000);
    autumn_partition_server::params().lease_recall_cap_ms.set(cap.as_millis() as u64);
    // The subject is the deposition, and the holder takes the delegation
    // again right after one: no contended window (`Registry::contended`).
    autumn_partition_server::params().lease_deleg_contended_ms.set(0);
    let c = served("uuid-dir-leases-3", grace);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = std::rc::Rc::new(client(&c).await);
        let (a, b) = (holder("a"), holder("b"));
        let vd = granted(&client, &a, want(MODE_DIR_DELEG)).await;
        let t0 = Instant::now();
        let v = granted(&client, &b, want(MODE_DIR_MUTATE)).await;
        let took = t0.elapsed();
        assert!(took >= grace && took < grace * 3, "deposed after {took:?}");
        assert!(v > vd);
        assert!(fenced(client.put(b"b", b"1", under(vd)).await), "the deposed holder's write");
        let events = client.lease_poll(&a, M, Duration::from_millis(100)).await.expect("poll");
        assert!(events.iter().any(|e| e.name == b"d" && e.kind == EVENT_LEASE_REVOKED), "{events:?}");
        release(&client, &b).await;

        // Flushing: renewed with the flag every 300 ms, deposed at the cap.
        granted(&client, &a, want(MODE_DIR_DELEG)).await;
        let flushing = std::rc::Rc::new(std::cell::Cell::new(true));
        let renew = {
            let (client, a, flushing) = (client.clone(), a.clone(), flushing.clone());
            compio::runtime::spawn(async move {
                while flushing.get() {
                    client.lease_heartbeat_flushing(&a, &[b"d"], &[true]).await;
                    compio::time::sleep(Duration::from_millis(300)).await;
                }
            })
        };
        let t0 = Instant::now();
        granted(&client, &b, want(MODE_DIR_MUTATE)).await;
        let took = t0.elapsed();
        flushing.set(false);
        renew.await.expect("renew task");
        assert!(took >= cap - Duration::from_millis(300) && took < cap + grace * 2, "deposed after {took:?}, the cap is {cap:?}");
    });
}

/// Keys under the pending suffix: DIR_MUTATE and DIR_DELEG are taken back
/// and handed them; EXCLUSIVE is granted with them; a range a split cut is
/// reported partial whatever this partition holds.
#[test]
fn pending_keys_send_directory_holders_to_settle_first() {
    let c = served("uuid-dir-leases-4", Duration::from_secs(5));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = client(&c).await;
        let a = holder("a");
        // `d\x02\x01` is on M, `d\x02\x07` on P: the range is cut.
        client.put(b"d\x02\x01", b"intent", WriteOptions::default()).await.expect("intent record");
        let settle = |g: Grant| match g {
            Grant::SettleFirst(p) => p,
            other => panic!("not sent to settle: {other:?}"),
        };
        let expected = Pending { keys: vec![(b"d\x02\x01".to_vec(), b"intent".to_vec())], partial: true };
        for mode in [MODE_DIR_MUTATE, MODE_DIR_DELEG] {
            assert_eq!(settle(ask(&client, &a, with_pending(mode)).await), expected, "mode {mode}");
            let held = client.lease_heartbeat(&a, &[b"d"]).await.pop().unwrap().expect("heartbeat");
            assert!(!held.0, "mode {mode}: still held after settle-first");
        }
        let Grant::Granted { pending, .. } = ask(&client, &a, with_pending(MODE_EXCLUSIVE)).await else { panic!("EXCLUSIVE refused") };
        assert_eq!(pending, expected);
        release(&client, &a).await;
        client.delete(b"d\x02\x01", WriteOptions::default()).await.expect("settled");
        // Nothing left on M, but the range is still cut.
        assert_eq!(settle(ask(&client, &a, with_pending(MODE_DIR_MUTATE)).await), Pending { keys: vec![], partial: true });
        // Without asking, nothing is read.
        assert!(matches!(ask(&client, &a, want(MODE_DIR_MUTATE)).await, Grant::Granted { .. }));
    });
}

/// A name whose pending range is all on its partition: granted once it is
/// empty.
#[test]
fn an_empty_pending_range_grants() {
    let c = served("uuid-dir-leases-5", Duration::from_secs(5));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = client(&c).await;
        let a = holder("a");
        let w = |mode| Want { pending_suffix: SUFFIX.to_vec(), ..Want::new(b"c".to_vec(), mode) };
        client.put(b"c\x02\x09", b"intent", WriteOptions::default()).await.expect("intent record");
        let got = ask(&client, &a, w(MODE_DIR_MUTATE)).await;
        assert_eq!(got, Grant::SettleFirst(Pending { keys: vec![(b"c\x02\x09".to_vec(), b"intent".to_vec())], partial: false }));
        client.delete(b"c\x02\x09", WriteOptions::default()).await.expect("settled");
        let got = ask(&client, &a, w(MODE_DIR_MUTATE)).await;
        assert!(matches!(got, Grant::Granted { ref pending, .. } if *pending == Pending::default()), "{got:?}");
    });
}

/// A delegation with keys already pending is refused before anything is
/// granted (the version does not move); a holder renewing its delegation
/// while its own pending keys are there keeps it; more pending keys than one
/// answer holds read as partial.
#[test]
fn a_delegation_is_settled_first_without_a_grant_and_a_renewal_keeps_it() {
    let c = served("uuid-dir-leases-7", Duration::from_secs(5));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = client(&c).await;
        let (a, b) = (holder("a"), holder("b"));
        let name = |n: &[u8]| Want { pending_suffix: SUFFIX.to_vec(), ..Want::new(n.to_vec(), MODE_DIR_DELEG) };
        let v = granted(&client, &b, Want::new(b"c".to_vec(), MODE_DIR_MUTATE)).await;
        release_name(&client, &b, b"c").await;
        client.put(b"c\x02\x01", b"intent", WriteOptions::default()).await.expect("intent record");
        assert!(matches!(ask(&client, &a, name(b"c")).await, Grant::SettleFirst(_)));
        assert_eq!(granted(&client, &b, Want::new(b"c".to_vec(), MODE_DIR_MUTATE)).await, v, "a delegation was granted and given back");
        release_name(&client, &b, b"c").await;
        client.delete(b"c\x02\x01", WriteOptions::default()).await.expect("settled");

        let vd = granted(&client, &a, name(b"c")).await;
        client.put(b"c\x02\x02", b"its own batch", under_name(b"c", vd)).await.expect("the holder's intent record");
        match ask(&client, &a, name(b"c")).await {
            Grant::Granted { version, .. } => assert_eq!(version, vd),
            other => panic!("a renewal gave the delegation back: {other:?}"),
        }
        assert!(client.lease_heartbeat(&a, &[b"c"]).await.pop().unwrap().expect("heartbeat").0, "not held after the renewal");
        // Its DIR_MUTATE, asked with the suffix too, is covered by the delegation.
        let m = Want { pending_suffix: SUFFIX.to_vec(), ..Want::new(b"c".to_vec(), MODE_DIR_MUTATE) };
        assert!(matches!(ask(&client, &a, m).await, Grant::Granted { version, .. } if version == vd));
        assert!(matches!(ask(&client, &b, Want::new(b"c".to_vec(), MODE_DIR_DELEG)).await, Grant::Conflict(_)), "the delegation was given back");

        // More pending keys than an answer holds.
        let keys: Vec<Vec<u8>> = (0..=MAX_PENDING_KEYS).map(|i| format!("e\x02{i:05}").into_bytes()).collect();
        let items: Vec<(&[u8], bytes::Bytes)> = keys.iter().map(|k| (k.as_slice(), bytes::Bytes::from_static(b"i"))).collect();
        for r in client.put_many(&items, WriteOptions::default()).await {
            r.expect("intent record");
        }
        let Grant::Granted { pending, .. } = ask(&client, &a, Want { pending_suffix: SUFFIX.to_vec(), ..Want::new(b"e".to_vec(), MODE_EXCLUSIVE) }).await
        else {
            panic!("EXCLUSIVE refused")
        };
        assert_eq!(pending.keys.len(), MAX_PENDING_KEYS as usize);
        assert!(pending.partial, "a truncated answer read as complete");
    });
}

fn under_name(name: &[u8], epoch: u64) -> WriteOptions {
    WriteOptions::fenced(WriteLease::new(name.to_vec(), epoch))
}

/// A reopen forgets DIR_MUTATE holders: a write under the old version is
/// refused until the name is held again. M, which issued nothing but
/// DIR_MUTATE words, still tells its namespace to forget them.
#[test]
fn a_reopen_forgets_dir_mutate_holders_and_the_words_given_for_them() {
    let c = cluster("uuid-dir-leases-6", Duration::from_secs(5));
    let ps1 = pick_addr();
    let (stop, join) = start_partition_server_stoppable(86, c.mgr, ps1);
    let v = compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = client(&c).await;
        // A write on M first: its owner probe then needs no record of its own.
        client.put(b"b", b"0", WriteOptions::default()).await.expect("a plain write on M");
        let a = holder("a");
        let v = granted(&client, &a, want(MODE_DIR_MUTATE)).await;
        client.put(b"x", b"1", under(v)).await.expect("a DIR_MUTATE write on P");
        v
    });
    stop.shutdown();
    join.join().expect("join PS");
    let before = autumn_partition_server::lease_broadcasts_sent();
    let ps2 = pick_addr();
    start_partition_server(86, c.mgr, ps2);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let client = ClusterClient::connect(&c.mgr.to_string(), "n").await.expect("connect");
        client.set_rpc_timeout(Duration::from_secs(30));
        let deadline = Instant::now() + Duration::from_secs(20);
        while autumn_partition_server::lease_broadcasts_sent() == before {
            assert!(Instant::now() < deadline, "M did not tell its namespace to forget");
            compio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(fenced(client.put(b"b", b"2", under(v)).await), "a DIR_MUTATE write survived the reopen");
        let a = holder("a2");
        let v2 = granted(&client, &a, want(MODE_DIR_MUTATE)).await;
        client.put(b"b", b"3", under(v2)).await.expect("held again");
    });
}
