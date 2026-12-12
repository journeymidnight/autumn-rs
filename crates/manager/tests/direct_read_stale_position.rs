//! A position the PS cached before its extent was converted to EC goes stale:
//! the manager's layout flip tells no PS, so the PS keeps answering the old
//! replicated position, and once the extent nodes have applied the flip they
//! refuse it. One direct read of the value must bring the PS's answer up to
//! date: it heals the position and reads an extent node, rather than leaving
//! the caller to read through the PS.

mod support;

use std::time::Duration;

use autumn_client::{ClusterClient, WriteOptions};
use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;
use autumn_rpc::partition_rpc::{self as ps, GetReq, RollTailsReq, RollTailsResp, ValuePosition};
use autumn_rpc::version_hello::Role;
use bytes::Bytes;

use support::*;

const PART: u64 = 23101;
const PS_ID: u64 = 231;

fn val(len: usize, seed: u8) -> Vec<u8> {
    (0..len).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed)).collect()
}

/// The PS's answer to a direct `MSG_GET` of the whole value: its position.
async fn position(ps_rpc: &RpcClient, key: &[u8]) -> ValuePosition {
    let req =
        GetReq { part_id: PART, key: key.to_vec(), offset: 0, length: 0, region_epoch: 0, direct: true, refused_extent_id: 0, refused_eversion: 0 };
    let z = ps_rpc.call_into_pooled(ps::MSG_GET, ps::rkyv_encode(&req)).await.unwrap();
    assert_eq!(z.code, ps::CODE_POSITION, "a large value read directly is answered with its position");
    ps::rkyv_decode(&z.ctrl).unwrap()
}

/// Read `key` reporting a refused position on `refused_extent_id`, whatever the
/// answer: used to report an extent the key being read does not live in.
async fn report_on_key(ps_rpc: &RpcClient, key: &[u8], refused_extent_id: u64, refused_eversion: u64) {
    let req =
        GetReq { part_id: PART, key: key.to_vec(), offset: 0, length: 0, region_epoch: 0, direct: true, refused_extent_id, refused_eversion };
    ps_rpc.call_into_pooled(ps::MSG_GET, ps::rkyv_encode(&req)).await.unwrap();
}

/// A position read while reporting a refused one.
async fn position_reporting(ps_rpc: &RpcClient, key: &[u8], refused_extent_id: u64, refused_eversion: u64) -> ValuePosition {
    let req =
        GetReq { part_id: PART, key: key.to_vec(), offset: 0, length: 0, region_epoch: 0, direct: true, refused_extent_id, refused_eversion };
    let z = ps_rpc.call_into_pooled(ps::MSG_GET, ps::rkyv_encode(&req)).await.unwrap();
    assert_eq!(z.code, ps::CODE_POSITION, "a large value read directly is answered with its position");
    ps::rkyv_decode(&z.ctrl).unwrap()
}

async fn extent_info(mgr: &RpcClient, extent_id: u64) -> MgrExtentInfo {
    let resp = mgr.call(MSG_EXTENT_INFO, rkyv_encode(&ExtentInfoReq { extent_id })).await.expect("extent_info");
    let r: ExtentInfoResp = rkyv_decode(&resp).expect("decode extent_info");
    r.extent.expect("extent present")
}

async fn force_ec(mgr: &RpcClient, extent_id: u64) -> ForceEcConvertResp {
    let resp = mgr.call(MSG_FORCE_EC_CONVERT, rkyv_encode(&ForceEcConvertReq { extent_id })).await.expect("force_ec");
    rkyv_decode(&resp).expect("decode force_ec")
}

#[test]
fn a_position_cached_before_an_ec_conversion_is_refreshed_by_the_next_read() {
    tracing_subscriber::fmt().with_max_level(tracing::Level::INFO).with_test_writer().try_init().ok();
    // The extent nodes learn a flip from their reconcile sweep.
    autumn_stream::en_params().reconcile_sweep_interval_secs.set(10);
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let mut dirs = Vec::new();
    let mut addrs = Vec::new();
    for i in 0..3 {
        let addr = pick_addr();
        let dir = tempfile::tempdir().unwrap();
        let disk = format_node(mgr_addr, addr, &format!("direct-ec-{i}"));
        // Registered, so the reconcile can resolve the caller: without an
        // identity the manager returns no verdict and the node never learns the
        // layout flip, so it would go on serving the pre-conversion position.
        start_extent_node_registered(addr, dir.path().to_path_buf(), disk, mgr_addr, &format!("node-ec-{i}"));
        dirs.push(dir);
        addrs.push(addr);
    }
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect_as(mgr_addr, Role::Admin, None).await.expect("mgr");
        for (i, addr) in addrs.iter().enumerate() {
            let r = register_node_with_uuid(&mgr, &addr.to_string(), &format!("direct-ec-{i}"), &format!("node-ec-{i}")).await;
            // Refused, the reconcile could not resolve this node and the flip
            // below would never reach it — 40 s later, as the wrong symptom.
            assert_eq!(r.code, CODE_OK, "register node {i}: {}", r.message);
        }
        let resp = mgr
            .call(MSG_CREATE_STREAM, rkyv_encode(&CreateStreamReq { replicates: 2, ec_data_shard: 2, ec_parity_shard: 1 }))
            .await
            .expect("create stream");
        let created: CreateStreamResp = rkyv_decode(&resp).expect("decode");
        assert_eq!(created.code, CODE_OK, "create_stream: {}", created.message);
        let log = created.stream.expect("stream").stream_id;
        let (row, meta) = (create_stream(&mgr, 3).await, create_stream(&mgr, 3).await);
        upsert_partition(&mgr, PART, log, row, meta, b"", b"\xff").await;
        let ps_addr = pick_addr();
        let (ps_stop, ps_join) = start_partition_server_stoppable(PS_ID, mgr_addr, ps_addr);
        compio::time::sleep(Duration::from_millis(1500)).await;
        create_namespaces(mgr_addr, &["t"]).await;
        let c = ClusterClient::connect_raw(&mgr_addr.to_string()).await.expect("connect");
        c.set_rpc_timeout(Duration::from_secs(30));
        let ps_rpc = RpcClient::connect(ps_addr).await.unwrap();

        let big = val(1 << 20, 7);
        c.put(b"t/big", Bytes::from(big.clone()), WriteOptions::default()).await.unwrap();
        let before = position(&ps_rpc, b"t/big").await;
        assert_eq!(before.ec_data_shards, 0);
        let extent = before.extent_id;

        // Seal the extent and move the replay floor past it, so it may convert.
        let resp = ps_rpc
            .call(ps::MSG_ROLL_TAILS, ps::rkyv_encode(&RollTailsReq { part_id: PART, entries: vec![(log, extent)] }))
            .await
            .expect("roll_tails");
        let rolled: RollTailsResp = ps::rkyv_decode(&resp).expect("decode RollTailsResp");
        assert_eq!((rolled.code, rolled.rolled), (ps::CODE_OK, 1), "roll_tails: {}", rolled.message);
        c.put(b"t/after", Bytes::from_static(b"x"), WriteOptions::default()).await.unwrap();
        ps_flush(&ps_rpc, PART).await;
        // The seal moved the eversion; this is the layout the PS caches now.
        let sealed = position(&ps_rpc, b"t/big").await;
        assert_eq!((sealed.extent_id, sealed.ec_data_shards), (extent, 0));
        let mut accepted = false;
        for _ in 0..120 {
            let f = force_ec(&mgr, extent).await;
            if f.code == CODE_OK {
                accepted = true;
                break;
            }
            assert_eq!(f.code, CODE_PRECONDITION, "{}", f.message);
            compio::time::sleep(Duration::from_millis(500)).await;
        }
        assert!(accepted, "the extent was never accepted for conversion");
        let converted = poll_until_async(Duration::from_secs(60), Duration::from_millis(200), || async {
            extent_info(&mgr, extent).await.ec_converted
        })
        .await;
        assert!(converted, "the extent never converted");

        // The flip told the PS nothing: it still answers the replicated position.
        let stale = position(&ps_rpc, b"t/big").await;
        assert_eq!((stale.ec_data_shards, stale.eversion), (0, sealed.eversion), "the PS learned the flip unasked");
        assert!(extent_info(&mgr, extent).await.eversion > sealed.eversion);

        // Wait until every node the stale position names refuses it.
        let pool = autumn_stream::ConnPool::with_role(Role::Client);
        let refused = poll_until_async(Duration::from_secs(40), Duration::from_millis(500), || {
            let (pool, stale) = (&pool, &stale);
            async move {
                for addr in &stale.replica_addrs {
                    match autumn_stream::read_extent_value_direct(
                        pool,
                        addr,
                        stale.extent_id,
                        stale.eversion,
                        stale.value_offset,
                        stale.value_len,
                    )
                    .await
                    {
                        Ok(_) => return false,
                        Err(e) => {
                            let m = format!("{e:#}");
                            if !(m.contains("eversion mismatch") || m.contains("payload not in the named file")) {
                                return false;
                            }
                        }
                    }
                }
                true
            }
        })
        .await;
        assert!(refused, "the extent nodes never refused the pre-conversion position");
        let still = position(&ps_rpc, b"t/big").await;
        assert_eq!((still.ec_data_shards, still.eversion), (0, sealed.eversion), "nothing but the read below may refresh it");
        // A report is honoured only for the extent the key being read lives in,
        // which is the whole bound on what one can cost. So reporting THIS
        // extent while reading a key whose value is not in it must do nothing:
        // `t/after` is a small inline value, which never reaches the position
        // path at all. Applied before the key was resolved — the shape this
        // replaced — the report would land and the position below would come
        // back fresh.
        report_on_key(&ps_rpc, b"t/after", extent, u64::MAX).await;
        let unscoped = position(&ps_rpc, b"t/big").await;
        assert_eq!(
            (unscoped.ec_data_shards, unscoped.eversion),
            (0, sealed.eversion),
            "a report sent while reading another key refreshed this extent's layout"
        );
        // The other half of the same property, and the one that pins the
        // equality check itself: reading THIS key while naming another extent
        // must refresh nothing either. Without the check the PS would refresh
        // whatever extent the key resolves to whenever any report is set, and
        // this position would come back fresh.
        let misnamed = position_reporting(&ps_rpc, b"t/big", extent + 4096, u64::MAX).await;
        assert_eq!(
            (misnamed.ec_data_shards, misnamed.eversion),
            (0, sealed.eversion),
            "a report naming another extent refreshed this key's layout"
        );

        // One direct read: the right bytes, and the PS answers the EC position after it.
        let before_stats = autumn_client::heal_stats();
        assert_eq!(c.get_direct(b"t/big").await.unwrap().unwrap().as_ref(), &big[..]);
        let fresh = position(&ps_rpc, b"t/big").await;
        assert_eq!(fresh.ec_data_shards, 2, "the PS still answers the pre-conversion position");
        assert!(fresh.eversion > sealed.eversion);
        // The second read takes the fresh position: no heal, so the counters do
        // not move again.
        assert_eq!(c.get_direct(b"t/big").await.unwrap().unwrap().as_ref(), &big[..]);

        let s = autumn_client::heal_stats();
        assert_eq!(
            s.stale_layout_heals - before_stats.stale_layout_heals,
            1,
            "the stale position is healed exactly once"
        );
        assert_eq!(
            s.reachability_fallbacks, before_stats.reachability_fallbacks,
            "a stale position must not be reported as unreachable extent nodes"
        );
        // The discriminating assertion, and now the one that pins the hint:
        // nothing else can refresh the PS on this path any more, so a hint the
        // PS ignored leaves the re-request answering the same stale position.
        // The bytes alone prove nothing — the caller's fallback through the PS
        // returns the same ones and refreshes the cache itself.
        assert_eq!(
            s.heals_gave_up, before_stats.heals_gave_up,
            "the stale position must be healed and read from an extent node"
        );

        ps_stop.shutdown();
        ps_join.join().expect("join PS");
    });
}
