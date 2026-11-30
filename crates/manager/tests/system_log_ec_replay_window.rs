//! A log extent a partition would still replay is never converted to EC.
//!
//! An open seals the log tail before it replays, so a sealed log extent can
//! hold records that are in no SST yet. Those records have no other source, and
//! an EC conversion encodes from one replica: it would bake that replica's
//! damage in. The manager converts a log extent only once the partition's
//! replay floor, carried in its load report, has moved past it.

mod support;

use std::time::Duration;

use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;
use autumn_rpc::partition_rpc;
use autumn_rpc::version_hello::Role;

use support::*;

const PART: u64 = 1801;
const PS_ID: u64 = 181;
const KEYS: u32 = 40;

#[test]
fn child_ps() {
    child_ps_main();
}

async fn extent_info(mgr: &RpcClient, extent_id: u64) -> MgrExtentInfo {
    let resp = mgr.call(MSG_EXTENT_INFO, rkyv_encode(&ExtentInfoReq { extent_id })).await.expect("extent_info");
    let r: ExtentInfoResp = rkyv_decode(&resp).expect("decode extent_info");
    r.extent.expect("extent present")
}

async fn log_tail(mgr: &RpcClient, stream_id: u64) -> u64 {
    let resp = mgr.call(MSG_STREAM_INFO, rkyv_encode(&StreamInfoReq { stream_ids: vec![stream_id] })).await.expect("stream_info");
    let resp: StreamInfoResp = rkyv_decode(&resp).expect("decode StreamInfoResp");
    let st = resp.streams.into_iter().find(|(id, _)| *id == stream_id).expect("stream").1;
    *st.extent_ids.last().expect("log tail")
}

async fn force_ec(mgr: &RpcClient, extent_id: u64) -> ForceEcConvertResp {
    let resp = mgr.call(MSG_FORCE_EC_CONVERT, rkyv_encode(&ForceEcConvertReq { extent_id })).await.expect("force_ec");
    rkyv_decode(&resp).expect("decode force_ec")
}

async fn served(addr: std::net::SocketAddr) -> std::rc::Rc<RpcClient> {
    let ok = poll_until_async(Duration::from_secs(60), Duration::from_millis(300), || async move {
        let Ok(ps) = RpcClient::connect(addr).await else {
            return false;
        };
        matches!(try_ps_get(&ps, PART, b"k000").await, Ok(g) if g.code == partition_rpc::CODE_OK)
    })
    .await;
    assert!(ok, "partition never served on {addr}");
    RpcClient::connect(addr).await.expect("connect ps")
}

async fn assert_keys(ps: &RpcClient, n: u32) {
    for i in 0..n {
        let g = ps_get(ps, PART, format!("k{i:03}").as_bytes()).await;
        assert_eq!(g.code, partition_rpc::CODE_OK, "k{i:03}: {}", g.message);
        assert_eq!(g.value, format!("v{i}").into_bytes());
    }
}

#[test]
fn an_unflushed_log_extent_is_not_converted_to_ec() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let mut dirs = Vec::new();
    let mut addrs = Vec::new();
    for i in 0..3 {
        let addr = pick_addr();
        let dir = tempfile::tempdir().unwrap();
        let disk = format_node(mgr_addr, addr, &format!("log-ec-window-{i}"));
        start_extent_node_with_manager(addr, dir.path().to_path_buf(), disk, mgr_addr);
        dirs.push(dir);
        addrs.push(addr);
    }
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect_as(mgr_addr, Role::Admin, None).await.expect("mgr");
        for (i, addr) in addrs.iter().enumerate() {
            register_node(&mgr, &addr.to_string(), &format!("log-ec-window-{i}")).await;
        }
        // The log stream converts to EC 2+1 once sealed (`bootstrap --log-ec 2+1`).
        let resp = mgr
            .call(MSG_CREATE_STREAM, rkyv_encode(&CreateStreamReq { replicates: 2, ec_data_shard: 2, ec_parity_shard: 1 }))
            .await
            .expect("create stream");
        let created: CreateStreamResp = rkyv_decode(&resp).expect("decode");
        assert_eq!(created.code, CODE_OK, "create_stream: {}", created.message);
        let log = created.stream.expect("stream").stream_id;
        let (row, meta) = (create_stream(&mgr, 3).await, create_stream(&mgr, 3).await);
        upsert_partition(&mgr, PART, log, row, meta, b"", b"\xff").await;

        // Acked writes, never flushed; the partition server is killed.
        let a1 = pick_addr();
        let mut ps1 = ChildPs::spawn(PS_ID, mgr_addr, a1, ChildFailpoints::default());
        let ps = RpcClient::connect(a1).await.expect("connect ps1");
        for i in 0..KEYS {
            ps_put(&ps, PART, format!("k{i:03}").as_bytes(), format!("v{i}").as_bytes()).await;
        }
        let unflushed = log_tail(&mgr, log).await;
        drop(ps);
        ps1.kill();

        // The next open seals that extent and replays it. Still nothing flushed.
        let a2 = pick_addr();
        let mut ps2 = ChildPs::spawn(PS_ID, mgr_addr, a2, ChildFailpoints::default());
        let ps = served(a2).await;
        assert_keys(&ps, KEYS).await;
        let sealed = extent_info(&mgr, unflushed).await;
        assert!(sealed.sealed && sealed.sealed_length > 0 && !sealed.ec_converted);

        // Refused, first for want of a floor, then by the floor the partition reports.
        let mut in_window = false;
        for _ in 0..120 {
            let f = force_ec(&mgr, unflushed).await;
            assert_eq!(f.code, CODE_PRECONDITION, "an unflushed log extent must not convert: {}", f.message);
            if f.message.contains("replay window") {
                in_window = true;
                break;
            }
            assert!(f.message.contains("has not reported"), "{}", f.message);
            compio::time::sleep(Duration::from_millis(500)).await;
        }
        assert!(in_window, "the partition never reported its replay floor");

        // A write opens a new tail and a flush moves the floor onto it: the
        // extent holds nothing an SST lacks, and converts.
        ps_put(&ps, PART, format!("k{KEYS:03}").as_bytes(), format!("v{KEYS}").as_bytes()).await;
        ps_flush(&ps, PART).await;
        let mut accepted = false;
        for _ in 0..120 {
            let f = force_ec(&mgr, unflushed).await;
            if f.code == CODE_OK {
                accepted = true;
                break;
            }
            assert_eq!(f.code, CODE_PRECONDITION, "{}", f.message);
            assert!(f.message.contains("replay window"), "{}", f.message);
            compio::time::sleep(Duration::from_millis(500)).await;
        }
        assert!(accepted, "a flushed log extent was never accepted for conversion");
        let converted = poll_until_async(Duration::from_secs(60), Duration::from_millis(200), || async {
            extent_info(&mgr, unflushed).await.ec_converted
        })
        .await;
        assert!(converted, "the flushed log extent never converted");
        drop(ps);
        ps2.kill();

        // The open after that starts past the converted extent and loses nothing.
        let a3 = pick_addr();
        let before = autumn_partition_server::replay_read_bytes(PART);
        let (stop, join) = start_partition_server_stoppable(PS_ID, mgr_addr, a3);
        let ps = served(a3).await;
        assert_keys(&ps, KEYS + 1).await;
        let replayed = autumn_partition_server::replay_read_bytes(PART) - before;
        assert!(
            replayed < sealed.sealed_length,
            "replay read {replayed} bytes; the converted extent alone is {}",
            sealed.sealed_length
        );
        drop(ps);
        stop.shutdown();
        join.join().expect("join ps3");
    });
}
