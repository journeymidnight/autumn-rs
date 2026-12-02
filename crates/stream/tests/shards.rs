//! multi-thread ExtentNode tests.
//!
//! Validates the per-shard runtime + port architecture:
//!
//!   1. `shards_serve_disjoint_extents`: an extent-node process
//!      running with `shard_count=2` serves disjoint extent IDs on
//!      its two shards (ownership = `autumn_rpc::shard_for_extent(id, 2)`,
//!      the canonical hashed map; was `id % 2`). Wrong-shard
//!      requests are rejected with FailedPrecondition.
//!
//!   2. `register_node_reports_shard_ports`: register-node
//!      carries `shard_ports`; the manager stores them and
//!      `nodes_info` returns them so clients can route.
//!
//!   3. `client_routes_by_extent_hash`: client's
//!      `shard_addr_for_extent` helper maps each extent to
//!      `shard_ports[autumn_rpc::shard_for_extent(id, k)]`.
//!      Smoke-test through the alloc+append path — the hot path lands on the
//!      owning shard's port (the EN `owns_extent` agrees with the routing).
//!
//!   4. `recovery_per_shard`: after process restart with the
//!      same data dir + shard_count, each shard only loads its owned
//!      extents.

use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use autumn_manager::AutumnManager;
use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;
use autumn_rpc::StatusCode;
use autumn_stream::extent_rpc::{
    AllocExtentReq, AllocExtentResp, AppendReq, AppendResp, ProbeExtentReq, ProbeExtentResp,
    MSG_ALLOC_EXTENT, MSG_APPEND, MSG_PROBE_EXTENT,
};
use autumn_stream::{shard_addr_for_extent, ConnPool, ExtentNode, ExtentNodeConfig};
use bytes::Bytes;

fn pick_addr() -> SocketAddr {
    autumn_test_ports::addr()
}

/// Spawn a single extent-node with K shards; each shard gets its own
/// compio runtime OS thread, sharing the same data dir. Returns
/// `shard_addrs[i]` = the `SocketAddr` of shard `i`.
///
/// `data_dir` must exist. `disk_id` is passed via `ExtentNodeConfig::new`
/// (single-disk mode, no disk_id file required).
fn spawn_sharded_node(data_dir: &std::path::Path, disk_id: u64, shards: u32) -> Vec<SocketAddr> {
    // Pick ports up-front so every shard knows the sibling list.
    let mut shard_addrs: Vec<SocketAddr> = (0..shards).map(|_| pick_addr()).collect();
    let sibling_strings: Vec<String> = shard_addrs.iter().map(|a| a.to_string()).collect();

    for (idx, addr) in shard_addrs.iter_mut().enumerate() {
        let data = data_dir.to_path_buf();
        let siblings = sibling_strings.clone();
        let shard_idx = idx as u32;
        let bind_addr = *addr;
        std::thread::Builder::new()
            .name(format!("shard-{shard_idx}"))
            .spawn(move || {
                compio::runtime::Runtime::new()
                    .expect("runtime")
                    .block_on(async move {
                        let mut cfg = ExtentNodeConfig::new(data, disk_id);
                        cfg = cfg.with_shard(shard_idx, shards, siblings);
                        let node = ExtentNode::new(cfg).await.expect("node");
                        let _ = node.serve(bind_addr).await;
                    });
            })
            .expect("spawn shard thread");
    }
    std::thread::sleep(Duration::from_millis(250));
    shard_addrs
}

async fn alloc_on(addr: SocketAddr, extent_id: u64) -> AllocExtentResp {
    let pool = ConnPool::new();
    let payload = rkyv_encode(&AllocExtentReq { extent_id, owner_epoch: 0 });
    let resp = pool
        .call(&addr.to_string(), MSG_ALLOC_EXTENT, payload)
        .await
        .expect("alloc_extent RPC");
    rkyv_decode::<AllocExtentResp>(&resp).expect("decode")
}

/// Fence-free length probe — uses `MSG_PROBE_EXTENT`.
///
/// This previously called `MSG_COMMIT_LENGTH` with `owner_epoch: 0` as
/// a "skip fence" sentinel. The `MSG_COMMIT_LENGTH` wire contract was
/// later tightened: `owner_epoch <= 0` now returns
/// `CODE_INVALID_ARGUMENT` (the probe sentinel escape hatch was
/// removed; see `MSG_PROBE_EXTENT` instead). The tests are pure
/// length probes with no owner context — exactly what
/// `MSG_PROBE_EXTENT` is for. Response shape is `(code, length)`,
/// same as `CommitLengthResp`.
async fn commit_length_on(
    addr: SocketAddr,
    extent_id: u64,
) -> Result<ProbeExtentResp, autumn_rpc::RpcError> {
    let req = ProbeExtentReq { extent_id };
    let client = RpcClient::connect(addr).await.expect("rpc connect");
    let bytes = client.call(MSG_PROBE_EXTENT, req.encode()).await?;
    Ok(ProbeExtentResp::decode(bytes).expect("decode"))
}

// ─────────────────────────────────────────────────────────────────────────
// Test 1: shards serve disjoint extents
// ─────────────────────────────────────────────────────────────────────────

/// A 2-shard ExtentNode owns each extent on `shard_for_extent(id, 2)` (the
/// canonical hash). Extent 100 hashes to shard 0, 101 to
/// shard 1: allocating 100 on shard 0 succeeds; probing commit_length for 100
/// on shard 1 returns FailedPrecondition (wrong shard), and vice-versa for 101.
#[test]
fn shards_serve_disjoint_extents() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let addrs = spawn_sharded_node(tmp.path(), 1, 2);
    assert_eq!(addrs.len(), 2);

    compio::runtime::Runtime::new()
        .unwrap()
        .block_on(async move {
            // Alloc extent 100 (hashes to shard 0). Target shard 0's port.
            let r100 = alloc_on(addrs[0], 100).await;
            assert_eq!(
                r100.code,
                autumn_rpc::manager_rpc::CODE_OK,
                "alloc 100 on shard 0 should succeed"
            );

            // Alloc extent 101 (hashes to shard 1). Target shard 1's port.
            let r101 = alloc_on(addrs[1], 101).await;
            assert_eq!(
                r101.code,
                autumn_rpc::manager_rpc::CODE_OK,
                "alloc 101 on shard 1 should succeed"
            );

            // commit_length for extent 100 on shard 0 → OK (len=0)
            let cl = commit_length_on(addrs[0], 100).await.expect("rpc ok");
            assert_eq!(
                cl.code,
                autumn_rpc::manager_rpc::CODE_OK,
                "commit_length 100 on owner shard 0"
            );
            assert_eq!(cl.length, 0);

            // commit_length for extent 100 on shard 1 → wrong-shard rejection
            //
            // Hot-path RPCs (commit_length/append/read_bytes) don't forward;
            // they return FailedPrecondition to surface client routing bugs.
            match commit_length_on(addrs[1], 100).await {
                Err(autumn_rpc::RpcError::Status { code, message }) => {
                    assert_eq!(
                        code,
                        StatusCode::FailedPrecondition,
                        "wrong-shard commit_length should be FailedPrecondition, got {message}"
                    );
                    assert!(
                        message.contains("shard"),
                        "error msg should mention shard: {message}"
                    );
                }
                Ok(v) => panic!(
                    "expected wrong-shard rejection, got Ok(code={}, length={})",
                    v.code, v.length
                ),
                Err(e) => panic!("expected wrong-shard rejection, got {e:?}"),
            }

            // commit_length for extent 101 on shard 1 → OK
            let cl = commit_length_on(addrs[1], 101).await.expect("rpc ok");
            assert_eq!(
                cl.code,
                autumn_rpc::manager_rpc::CODE_OK,
                "commit_length 101 on owner shard 1"
            );

            // commit_length for extent 101 on shard 0 → wrong-shard rejection
            match commit_length_on(addrs[0], 101).await {
                Err(autumn_rpc::RpcError::Status { code, .. }) => {
                    assert_eq!(code, StatusCode::FailedPrecondition);
                }
                Ok(v) => panic!(
                    "expected wrong-shard rejection, got Ok(code={}, length={})",
                    v.code, v.length
                ),
                Err(e) => panic!("expected wrong-shard rejection, got {e:?}"),
            }
        });
}

// ─────────────────────────────────────────────────────────────────────────
// Test 2: register-node reports shard_ports
// ─────────────────────────────────────────────────────────────────────────

/// Register a node with `shard_ports=[p0, p1, p2, p3]`; then fetch the
/// nodes map and verify shard_ports round-tripped intact.
#[test]
fn register_node_reports_shard_ports() {
    let mgr_addr = pick_addr();
    std::thread::spawn(move || {
        compio::runtime::Runtime::new()
            .unwrap()
            .block_on(async move {
                let mgr = AutumnManager::new();
                let _ = mgr.serve(mgr_addr).await;
            });
    });
    std::thread::sleep(Duration::from_millis(200));

    compio::runtime::Runtime::new()
        .unwrap()
        .block_on(async move {
            let client = RpcClient::connect(mgr_addr).await.expect("rpc connect");

            // Register a node that claims to have 4 shards on ports 7001..7004.
            let req = RegisterNodeReq {
                addr: "127.0.0.1:7001".to_string(),
                disk_uuids: vec!["disk-shardtest".to_string()],
                shard_ports: vec![7001, 7011, 7021, 7031],
                control_address: String::new(),
                node_uuid: String::new(),
            };
            let resp = client
                .call(MSG_REGISTER_NODE, rkyv_encode(&req))
                .await
                .expect("register_node");
            let decoded: RegisterNodeResp = rkyv_decode(&resp).expect("decode");
            assert_eq!(
                decoded.code, CODE_OK,
                "register_node should succeed: {}",
                decoded.message
            );
            let node_id = decoded.node_id;

            // NodesInfo must surface shard_ports.
            let resp = client
                .call(MSG_NODES_INFO, Bytes::new())
                .await
                .expect("nodes_info");
            let nodes: NodesInfoResp = rkyv_decode(&resp).expect("decode nodes info");
            assert_eq!(nodes.code, CODE_OK);
            let found = nodes
                .nodes
                .iter()
                .find(|(id, _)| *id == node_id)
                .map(|(_, n)| n.clone())
                .expect("our node must appear in nodes_info");
            assert_eq!(
                found.shard_ports,
                vec![7001, 7011, 7021, 7031],
                "shard_ports must round-trip through manager"
            );

            // Legacy-mode node: empty shard_ports (single-thread extent-node).
            let req = RegisterNodeReq {
                addr: "127.0.0.1:7101".to_string(),
                disk_uuids: vec!["disk-legacy".to_string()],
                shard_ports: vec![],
                control_address: String::new(),
                node_uuid: String::new(),
            };
            let resp = client
                .call(MSG_REGISTER_NODE, rkyv_encode(&req))
                .await
                .expect("register_node legacy");
            let decoded: RegisterNodeResp = rkyv_decode(&resp).expect("decode");
            assert_eq!(decoded.code, CODE_OK);
            let legacy_id = decoded.node_id;

            let resp = client
                .call(MSG_NODES_INFO, Bytes::new())
                .await
                .expect("nodes_info");
            let nodes: NodesInfoResp = rkyv_decode(&resp).expect("decode");
            let legacy = nodes
                .nodes
                .iter()
                .find(|(id, _)| *id == legacy_id)
                .map(|(_, n)| n.clone())
                .expect("legacy node");
            assert!(
                legacy.shard_ports.is_empty(),
                "legacy node should have empty shard_ports, got {:?}",
                legacy.shard_ports
            );
        });
}

// ─────────────────────────────────────────────────────────────────────────
// Test 3: client routes by the canonical extent→shard HASH
// ─────────────────────────────────────────────────────────────────────────

/// Exercises the client-side routing helper: `shard_addr_for_extent` MUST
/// route to `shard_ports[autumn_rpc::shard_for_extent(id, k)]` — the same
/// hashed map the EN `owns_extent` uses (was a raw `id % k`, which aliased
/// bootstrap's contiguous ids onto shard 0). Then spins a 2-shard node,
/// allocates two extents that hash to DIFFERENT shards, and verifies the
/// routed port actually works end-to-end (the EN accepts the append → its
/// `owns_extent` agrees with the routing).
#[test]
fn client_routes_by_extent_hash() {
    use autumn_rpc::shard_for_extent;

    // Pure routing check: shard_addr_for_extent wires through shard_for_extent.
    let shard_ports: Vec<u16> = vec![9101, 9111, 9121, 9131];
    let k = shard_ports.len() as u32;
    for id in [100u64, 101, 102, 103, 200, 201, 999, 123456] {
        let expect_port = shard_ports[shard_for_extent(id, k) as usize];
        assert_eq!(
            shard_addr_for_extent("127.0.0.1:9101", &shard_ports, id),
            format!("127.0.0.1:{expect_port}"),
            "extent {id} must route to shard {} port {expect_port}",
            shard_for_extent(id, k)
        );
    }

    // Legacy mode: empty shard_ports → address unchanged.
    assert_eq!(
        shard_addr_for_extent("127.0.0.1:9101", &[], 100),
        "127.0.0.1:9101",
    );
    assert_eq!(
        shard_addr_for_extent("127.0.0.1:9101", &[], 999),
        "127.0.0.1:9101",
    );

    // End-to-end: spin a 2-shard node, alloc + append on the routed port for
    // one extent that hashes to shard 0 and one that hashes to shard 1.
    let tmp = tempfile::tempdir().expect("tempdir");
    let addrs = spawn_sharded_node(tmp.path(), 2, 2);
    let shard_ports: Vec<u16> = addrs.iter().map(|a| a.port()).collect();

    // Pick two ids that hash to distinct shards (id=200 and the first id after
    // it landing on the other shard) so the test still exercises BOTH shards.
    let id_a = 200u64;
    let shard_a = shard_for_extent(id_a, 2);
    let id_b = (id_a + 1..)
        .find(|&i| shard_for_extent(i, 2) != shard_a)
        .unwrap();

    compio::runtime::Runtime::new()
        .unwrap()
        .block_on(async move {
            let base = format!("127.0.0.1:{}", shard_ports[0]);
            let pool = ConnPool::new();

            for (id, payload) in [(id_a, &b"hello-shard-a"[..]), (id_b, &b"shard-b-world"[..])] {
                let routed = shard_addr_for_extent(&base, &shard_ports, id);
                let expect_port = shard_ports[shard_for_extent(id, 2) as usize];
                assert_eq!(routed, format!("127.0.0.1:{expect_port}"));

                let r = pool
                    .call(
                        &routed,
                        MSG_ALLOC_EXTENT,
                        rkyv_encode(&AllocExtentReq { extent_id: id, owner_epoch: 0 }),
                    )
                    .await
                    .expect("alloc");
                let _: AllocExtentResp = rkyv_decode(&r).expect("decode");

                let append = AppendReq {
                    extent_id: id,
                    eversion: 1,
                    commit: 0,
                    owner_epoch: 1,
                    payload: Bytes::copy_from_slice(payload).into(),
                };
                let r = pool
                    .call_prepared(&routed, MSG_APPEND, &append.prepared())
                    .await
                    .expect("append");
                let appended = AppendResp::decode(r).expect("decode");
                assert_eq!(
                    appended.code,
                    autumn_rpc::manager_rpc::CODE_OK,
                    "append must land on owner shard (owns_extent agrees with routing)"
                );
                assert_eq!(appended.end as usize, payload.len());
            }
        });
}

// ─────────────────────────────────────────────────────────────────────────
// Test 4: recovery per shard
// ─────────────────────────────────────────────────────────────────────────

/// Allocate + write to two extents (one per shard), then "restart" each
/// shard with a fresh ExtentNode instance pointing at the same data dir
/// and verify that:
///   - shard 0's in-memory DashMap contains only extent 300 (even)
///   - shard 1's in-memory DashMap contains only extent 301 (odd)
///
/// The load_extents() filter (crates/stream/src/extent_node.rs:1178) is
/// what we're exercising: despite both .dat files living in the shared
/// data dir, each shard on restart skips IDs it doesn't own.
#[test]
fn recovery_per_shard() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data_dir = tmp.path().to_path_buf();

    // Phase 1: alloc + append to extents 300 and 301.
    let addrs_phase1 = spawn_sharded_node(&data_dir, 3, 2);
    // Use a unique counter to bind thread names to Phase 1's data dir.
    static PHASE: AtomicU64 = AtomicU64::new(1);
    PHASE.store(1, Ordering::SeqCst);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let pool = ConnPool::new();

        for &eid in &[300u64, 304u64] {
            let shard = autumn_rpc::shard_for_extent(eid, 2) as usize;
            let addr = addrs_phase1[shard].to_string();
            let r = pool
                .call(
                    &addr,
                    MSG_ALLOC_EXTENT,
                    rkyv_encode(&AllocExtentReq { extent_id: eid, owner_epoch: 0 }),
                )
                .await
                .expect("alloc");
            let _: AllocExtentResp = rkyv_decode(&r).expect("decode");

            let payload = format!("ext-{eid}-data").into_bytes();
            let plen = payload.len() as u64;
            let append = AppendReq {
                extent_id: eid,
                eversion: 1,
                commit: 0,
                owner_epoch: 1,
                payload: Bytes::from(payload).into(),
            };
            let r = pool
                .call_prepared(&addr, MSG_APPEND, &append.prepared())
                .await
                .expect("append");
            let resp = AppendResp::decode(r).expect("decode");
            assert_eq!(resp.code, autumn_rpc::manager_rpc::CODE_OK);
            assert_eq!(resp.end, plen);
        }

        // Sanity: commit_length on each extent on its owner shard.
        for &eid in &[300u64, 304u64] {
            let shard = autumn_rpc::shard_for_extent(eid, 2) as usize;
            let addr = addrs_phase1[shard];
            let cl = commit_length_on(addr, eid).await.expect("rpc ok");
            assert_eq!(cl.code, autumn_rpc::manager_rpc::CODE_OK);
            assert!(cl.length > 0, "extent {eid} should have nonzero length");
        }
    });

    // Phase 2: restart — fresh ExtentNodes on the same data dir, verify
    // each shard loads only its owned extents by calling commit_length
    // (which hits the in-memory DashMap, not the disk scan).
    //
    // The shard ports differ between Phase 1 and Phase 2 (we always pick
    // fresh ports via pick_addr) to avoid bind() conflicts with the
    // Phase 1 shard threads (compio threads are detached; the listeners
    // still hold the old port).
    let addrs_phase2 = spawn_sharded_node(&data_dir, 3, 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        // After restart: commit_length on owner shard must return the
        // saved data length. Cross-shard requests must still be rejected.
        for &eid in &[300u64, 304u64] {
            let owner = autumn_rpc::shard_for_extent(eid, 2) as usize;
            let other = 1 - owner;
            let cl = commit_length_on(addrs_phase2[owner], eid)
                .await
                .expect("rpc ok on owner");
            assert_eq!(cl.code, autumn_rpc::manager_rpc::CODE_OK);
            let expected_len = format!("ext-{eid}-data").len() as u64;
            assert_eq!(
                cl.length, expected_len,
                "after restart, owner shard must see persisted data for extent {eid}"
            );

            // Wrong-shard request must still be rejected post-restart.
            match commit_length_on(addrs_phase2[other], eid).await {
                Err(autumn_rpc::RpcError::Status { code, .. }) => {
                    assert_eq!(
                        code,
                        StatusCode::FailedPrecondition,
                        "cross-shard must reject after restart"
                    );
                }
                Ok(v) => panic!(
                    "expected FailedPrecondition, got Ok(code={}, length={})",
                    v.code, v.length
                ),
                Err(e) => panic!("expected FailedPrecondition, got {e:?}"),
            }
        }
    });

    // Explicitly hold tmp dir alive until both phases complete.
    drop(tmp);
    // And make sure the Rc::<ConnPool> from phase 1 doesn't sit idle.
    let _phase1_rc = Rc::new(addrs_phase1);
}

/// A peer read addressed to the WRONG shard is refused — which is the contract
/// every peer-copy path depends on, and the one they all quietly broke.
///
/// `nodes_map_from_manager` used to return only a node's base address, so
/// `stream_ec_recovery_payload`, `stream_extent_from_sources` and
/// `peer_copy_full_extent_to_dat` all read from port 9101 regardless of
/// which shard owned the extent. With four shards that is right about a quarter
/// of the time by luck; the rest are refused with "belongs to shard M not shard
/// N", and an EC rebuild reports `0/K shards available` with every peer
/// healthy, every shard on disk and the layout correct.
///
/// This pins the refusal itself, not those call sites: it is what makes routing
/// mandatory rather than an optimisation. If the ownership check ever softened
/// into a silent forward, a mis-routed read would start "working" and the bug
/// would come back invisible.
#[test]
fn a_read_addressed_to_the_wrong_shard_is_refused() {
    use autumn_rpc::shard_for_extent;
    use autumn_stream::extent_rpc::{PayloadRef, ReadReq, ReadResp, MSG_READ, READ_UP_TO};

    let tmp = tempfile::tempdir().expect("tempdir");
    let addrs = spawn_sharded_node(tmp.path(), 3, 2);
    let shard_ports: Vec<u16> = addrs.iter().map(|a| a.port()).collect();
    let base = format!("127.0.0.1:{}", shard_ports[0]);

    // An extent the BASE address does NOT own — the case that was failing.
    let id = (1u64..)
        .find(|&i| shard_for_extent(i, 2) != 0)
        .expect("some id on shard 1");
    let routed = shard_addr_for_extent(&base, &shard_ports, id);
    assert_ne!(routed, base, "the test needs an extent off shard 0");

    compio::runtime::Runtime::new()
        .unwrap()
        .block_on(async move {
            let pool = ConnPool::new();
            let r = pool
                .call(
                    &routed,
                    MSG_ALLOC_EXTENT,
                    rkyv_encode(&AllocExtentReq { extent_id: id, owner_epoch: 0 }),
                )
                .await
                .expect("alloc on the owning shard");
            let _: AllocExtentResp = rkyv_decode(&r).expect("decode alloc");
            let payload = b"bytes-that-live-on-shard-one";
            let r = pool
                .call_prepared(&routed, MSG_APPEND, &AppendReq {
                        extent_id: id,
                        eversion: 1,
                        commit: 0,
                        owner_epoch: 1,
                        payload: Bytes::copy_from_slice(payload).into(),
                    }.prepared())
                .await
                .expect("append on the owning shard");
            let _ = AppendResp::decode(r).expect("decode append");

            // A background read (block crcs, the whole reply frame).
            let req = rkyv_encode(
                &ReadReq::new(id, 1, 0, payload.len() as u64, READ_UP_TO, PayloadRef::in_dat()).with_crcs(),
            );

            // The routed address serves it.
            let ok = pool
                .call_frame_timeout(&routed, MSG_READ, req.clone(), Duration::from_secs(2))
                .await
                .expect("routed read");
            let resp: ReadResp = rkyv_decode(&ok.payload[1..]).expect("decode routed");
            assert_eq!(ok.payload[0], autumn_stream::extent_rpc::CODE_OK);
            assert_eq!(ok.value.bytes().as_ref(), &payload[..], "the owning shard served the bytes");
            autumn_stream::extent_rpc::check_read_block_crcs(0, ok.value.bytes(), &resp.block_crcs)
                .expect("block crcs");

            // The base address does not. The refusal is an RPC-level error, not a
            // read reply — which is why a mis-routed caller sees a status and
            // not a short read.
            let err = pool
                .call_frame_timeout(&base, MSG_READ, req, Duration::from_secs(2))
                .await
                .expect_err("a read to the non-owning shard must be REFUSED, not served");
            let msg = format!("{err}");
            assert!(
                msg.contains("belongs to shard"),
                "the refusal must name the owning shard so a mis-routed caller can \
             be diagnosed; got {msg:?}"
            );
            let read = autumn_stream::extent_rpc::ReadReq::new(
                id,
                1,
                0,
                payload.len() as u64,
                autumn_stream::extent_rpc::READ_EXACT,
                autumn_stream::extent_rpc::PayloadRef::in_dat(),
            );
            let error = pool
                .call_into_pooled(
                    &base,
                    autumn_stream::extent_rpc::MSG_READ,
                    autumn_stream::extent_rpc::rkyv_encode(&read),
                    Duration::from_secs(2),
                )
                .await
                .expect_err("MSG_READ must preserve the wrong-shard status");
            assert!(matches!(error.downcast_ref::<autumn_rpc::RpcError>(),
            Some(autumn_rpc::RpcError::Status { code: StatusCode::FailedPrecondition, message })
                if message.contains("belongs to shard")));
            let error = autumn_stream::read_extent_value_direct(
                &pool,
                &base,
                id,
                1,
                0,
                payload.len() as u64,
            )
            .await
            .expect_err("direct bulk consumer must receive the typed refusal");
            assert!(matches!(
                error.downcast_ref::<autumn_rpc::RpcError>(),
                Some(autumn_rpc::RpcError::Status {
                    code: StatusCode::FailedPrecondition,
                    ..
                })
            ));
            let bytes = autumn_stream::read_extent_value_direct(
                &pool,
                &routed,
                id,
                1,
                0,
                payload.len() as u64,
            )
            .await
            .expect("routed direct read");
            assert_eq!(&bytes[..], payload);
        });
}

// ─────────────────────────────────────────────────────────────────────────
// df counts the extents of every shard
// ─────────────────────────────────────────────────────────────────────────

async fn df_extent_bytes(addr: SocketAddr) -> u64 {
    use autumn_stream::extent_rpc::{DfReq, DfResp, MSG_DF};
    let req = DfReq {
        tasks: vec![],
        disk_ids: vec![],
    };
    let resp = ConnPool::new()
        .call(&addr.to_string(), MSG_DF, rkyv_encode(&req))
        .await
        .expect("df");
    let df: DfResp = rkyv_decode(&resp).expect("decode df");
    df.disk_status.iter().map(|(_, s)| s.extent_bytes).sum()
}

/// The manager dials only shard 0 for `df`, so its `extent_bytes` must cover
/// the extents every shard of the node holds, not just shard 0's — from the
/// first `df` after a restart on.
#[test]
fn df_extent_bytes_counts_every_shard() {
    const SHARDS: u32 = 4;
    let tmp = tempfile::tempdir().expect("tempdir");
    let addrs = spawn_sharded_node(tmp.path(), 1, SHARDS);

    let total = compio::runtime::Runtime::new()
        .unwrap()
        .block_on(async move {
            let pool = ConnPool::new();
            // Two extents per shard, each with its own length.
            let mut per_shard = vec![0usize; SHARDS as usize];
            let mut total = 0u64;
            let mut eid = 1000u64;
            while per_shard.iter().any(|&n| n < 2) {
                eid += 1;
                let shard = autumn_rpc::shard_for_extent(eid, SHARDS) as usize;
                if per_shard[shard] == 2 {
                    continue;
                }
                per_shard[shard] += 1;
                let addr = addrs[shard];
                assert_eq!(alloc_on(addr, eid).await.code, CODE_OK);
                let len = 4096 * (1 + eid as usize % 7);
                let append = AppendReq {
                    extent_id: eid,
                    eversion: 1,
                    commit: 0,
                    owner_epoch: 1,
                    payload: Bytes::from(vec![0xA5u8; len]).into(),
                };
                let r = pool
                    .call_prepared(&addr.to_string(), MSG_APPEND, &append.prepared())
                    .await
                    .expect("append");
                assert_eq!(AppendResp::decode(r).expect("decode").code, CODE_OK);
                total += len as u64;
            }
            total
        });

    // Restart on the same dir: every shard loads its extents and publishes
    // them before serving.
    let addrs = spawn_sharded_node(tmp.path(), 1, SHARDS);
    let reported = compio::runtime::Runtime::new()
        .unwrap()
        .block_on(df_extent_bytes(addrs[0]));
    assert_eq!(
        reported, total,
        "df on shard 0 must count the extent bytes of all {SHARDS} shards"
    );
}
