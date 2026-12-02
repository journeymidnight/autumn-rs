//! System test — extent recovery on the target node: a lost completion
//! report, an incomplete local copy, and a redispatch while running.

mod support;

use std::rc::Rc;
use std::time::Duration;

use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;
use autumn_stream::{ConnPool, StreamClient};

use support::*;

/// a recovery completion whose df delivery was LOST must
/// not permanently poison the recovery candidate.
///
/// `handle_df` hands `recovery_done` to the manager via `std::mem::take`
/// BEFORE the response is known delivered (at-most-once handoff). If that
/// df response is lost in transit, the completion is gone: the manager's
/// Recovery marker ages out via the stale sweep and the slot is
/// re-dispatched — and pre-fix the candidate EN refused the re-dispatch
/// with "extent already exists" FOREVER. Once every candidate had completed
/// (and lost) one recovery, the slot could never be rebuilt and a fenced
/// node's `MSG_REMOVE_NODE` blocked forever (the live-decommission drain
/// wedge, reproduced by `system_chaos` + `AUTUMN_CHAOS_DECOMMISSION=1`).
///
/// Post-fix the EN verifies its local copy against the manager's snapshot
/// (same eversion, sealed, full length, not EC) and ADOPTS it: CODE_OK +
/// a re-reported `RecoveryTaskDone`.
#[test]
fn lost_recovery_completion_redispatch_adopts_local_copy() {
    use autumn_rpc::extent_rpc as ext;
    use autumn_stream::{ExtentNode, ExtentNodeConfig};

    /// Like `support::start_extent_node` but with the manager endpoint
    /// wired, so `handle_require_recovery` / the adopt triage can resolve
    /// extent_info (mirrors `e2e_lifecycle::start_extent_node_with_manager`).
    fn start_en_with_manager(
        addr: std::net::SocketAddr,
        dir: std::path::PathBuf,
        disk_id: u64,
        mgr_addr: std::net::SocketAddr,
    ) {
        std::thread::spawn(move || {
            compio::runtime::Runtime::new().unwrap().block_on(async {
                let cfg = ExtentNodeConfig::new(dir, disk_id)
                    .with_manager_endpoint(mgr_addr.to_string());
                let n = ExtentNode::new(cfg).await.expect("extent node");
                let _ = n.serve(addr).await;
            });
        });
        std::thread::sleep(Duration::from_millis(200));
    }

    let mgr_addr = pick_addr();
    let manager_control = start_recovery_manager(mgr_addr);

    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n3_dir = tempfile::tempdir().expect("n3");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    let n3_addr = pick_addr();

    // n3 is registered after allocating the stream. The controlled manager
    // runs no df loop, so only this test drains the completion queue.
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("connect mgr");
        register_node(&mgr, &n1_addr.to_string(), "uuid-1").await;
        register_node(&mgr, &n2_addr.to_string(), "uuid-2").await;

        let stream_id = create_stream(&mgr, 2).await;
        let pool = Rc::new(ConnPool::new());
        let sc = StreamClient::connect(
            &mgr_addr.to_string(),
            "test-adopt".to_string(),
            1024 * 1024,
            pool.clone(),
        )
        .await
        .expect("connect sc");

        let payload = b"adopt-test-payload";
        let r = sc.append(stream_id, payload).await.expect("append");
        let extent_id = r.extent_id;

        // Seal at the acked commit (same shape as the sibling tests).
        let resp = mgr
            .call(
                MSG_STREAM_ALLOC_EXTENT,
                rkyv_encode(&StreamAllocExtentReq {
                    stream_id,
                    owner_key: sc.owner_key().to_string(),
                    owner_epoch: sc.owner_epoch(),
                    seal_commit: Some(r.end),
                    exclude_node_ids: vec![],
                    seal_extent_id: 0,
                }),
            )
            .await
            .expect("seal");
        let seal: StreamAllocExtentResp = rkyv_decode(&resp).expect("decode seal");
        assert_eq!(seal.code, CODE_OK, "seal failed: {}", seal.message);

        sc.invalidate_extent_cache(extent_id);
        let ext_info = sc.get_extent_info(extent_id).await.expect("extent info");
        let replace_id = ext_info.replicates[1];
        let target = register_node(&mgr, &n3_addr.to_string(), "uuid-3").await;
        let target_id = target.node_id;
        start_en_with_manager(
            n3_addr,
            n3_dir.path().to_path_buf(),
            target.disk_uuids[0].1,
            mgr_addr,
        );

        // Dispatch recovery DIRECTLY to n3 (bypassing the manager's
        // dispatch loop — n3 consults the manager only for extent_info).
        let en3 = RpcClient::connect_as(n3_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("connect n3");
        let task = ext::RecoveryTask {
            extent_id,
            replace_id,
            node_id: target_id,
            start_time: 0,
        };
        let request = manager_control.instruction(task.clone()).await;
        let resp = en3
            .call(ext::MSG_REQUIRE_RECOVERY, ext::rkyv_encode(&request))
            .await
            .expect("require_recovery #1");
        let code: ext::CodeResp = ext::rkyv_decode(&resp).expect("decode #1");
        assert_eq!(code.code, ext::CODE_OK, "dispatch #1 refused: {}", code.message);

        // Wait for the background recovery to complete, then DRAIN the
        // completion and DISCARD it — modelling a df whose response was
        // lost after handle_df's mem::take.
        let mut drained: Vec<ext::RecoveryTaskDone> = Vec::new();
        for _ in 0..50 {
            compio::time::sleep(Duration::from_millis(200)).await;
            let resp = en3
                .call(
                    ext::MSG_DF,
                    ext::rkyv_encode(&ext::DfReq {
                        tasks: vec![],
                        disk_ids: vec![],
                    }),
                )
                .await
                .expect("df drain");
            let df: ext::DfResp = ext::rkyv_decode(&resp).expect("decode df");
            if !df.done_tasks.is_empty() {
                drained = df.done_tasks;
                break;
            }
        }
        assert_eq!(drained.len(), 1, "recovery #1 should complete and report done");
        assert_eq!(drained[0].task.extent_id, extent_id);
        drop(drained); // the manager never saw this completion

        // The recovered copy is described by the crcs it was verified against
        // on the way in: `.ck` = magic(8) id(8) length(8) block_bytes(4)
        // count(4), then one crc32c per block.
        fn find(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
            for e in std::fs::read_dir(dir).ok()?.flatten() {
                let p = e.path();
                if p.is_dir() {
                    if let Some(f) = find(&p, name) {
                        return Some(f);
                    }
                } else if p.file_name().and_then(|n| n.to_str()) == Some(name) {
                    return Some(p);
                }
            }
            None
        }
        let ck = find(n3_dir.path(), &format!("extent-{extent_id}.ck")).expect("the recovered copy has a .ck");
        let raw = std::fs::read(ck).unwrap();
        assert_eq!(u64::from_le_bytes(raw[16..24].try_into().unwrap()), payload.len() as u64);
        assert_eq!(u32::from_le_bytes(raw[28..32].try_into().unwrap()), 1, "one block");
        assert_eq!(u32::from_le_bytes(raw[32..36].try_into().unwrap()), crc32c::crc32c(payload));

        // Re-dispatch the SAME task. Pre-fix: CODE_PRECONDITION
        // "extent already exists" — candidate poisoned forever. Post-fix:
        // the EN adopts its verified-complete local copy.
        let resp = en3
            .call(ext::MSG_REQUIRE_RECOVERY, ext::rkyv_encode(&request))
            .await
            .expect("require_recovery #2");
        let code: ext::CodeResp = ext::rkyv_decode(&resp).expect("decode #2");
        assert_eq!(
            code.code,
            ext::CODE_OK,
            "re-dispatch should ADOPT the complete local copy, got: {}",
            code.message
        );

        let resp = en3
            .call(
                ext::MSG_DF,
                ext::rkyv_encode(&ext::DfReq {
                    tasks: vec![],
                    disk_ids: vec![],
                }),
            )
            .await
            .expect("df after adopt");
        let df: ext::DfResp = ext::rkyv_decode(&resp).expect("decode df #2");
        assert_eq!(
            df.done_tasks.len(),
            1,
            "adopt must re-report RecoveryTaskDone"
        );
        assert_eq!(df.done_tasks[0].task.extent_id, extent_id);
        assert_eq!(df.done_tasks[0].task.replace_id, replace_id);
        assert_eq!(df.done_tasks[0].task.node_id, target_id);
    });
}

/// Sibling of `lost_recovery_completion_redispatch_adopts_local_copy`, for the
/// OTHER half of the triage: a local copy that is **provably incomplete**.
///
/// A recovery that dies mid-copy leaves a partial `.dat` (the `.meta` persist is
/// LAST), which reloads as an ordinary open extent — so the extent id is present
/// locally while holding nothing useful. The pre-fix handler refused every future
/// dispatch to that node with "extent already exists", and nothing reaped the
/// stub: the orphan reconcile only removes extents the MANAGER has forgotten, and
/// this extent is still very much alive. That poisoned the (node, extent) pair
/// permanently — recoverable only by an operator deleting the file.
///
/// Here the incomplete local copy is planted over the wire with `ALLOC_EXTENT`
/// (an extent present locally, but empty and unsealed — the same shape a killed
/// copy leaves), which keeps the test deterministic.
#[test]
fn incomplete_local_copy_is_discarded_and_rebuilt_not_refused_forever() {
    use autumn_rpc::extent_rpc as ext;
    use autumn_stream::{ExtentNode, ExtentNodeConfig};

    fn start_en_with_manager(
        addr: std::net::SocketAddr,
        dir: std::path::PathBuf,
        disk_id: u64,
        mgr_addr: std::net::SocketAddr,
    ) {
        std::thread::spawn(move || {
            compio::runtime::Runtime::new().unwrap().block_on(async {
                let cfg = ExtentNodeConfig::new(dir, disk_id)
                    .with_manager_endpoint(mgr_addr.to_string());
                let n = ExtentNode::new(cfg).await.expect("extent node");
                let _ = n.serve(addr).await;
            });
        });
        std::thread::sleep(Duration::from_millis(200));
    }

    let mgr_addr = pick_addr();
    let manager_control = start_recovery_manager(mgr_addr);

    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n3_dir = tempfile::tempdir().expect("n3");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    let n3_addr = pick_addr();

    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);
    // n3 is the recovery target; it needs the manager endpoint so the triage can
    // fetch the authoritative extent_info. Background df is disabled so only this
    // test drains its `recovery_done`.

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("connect mgr");
        register_node(&mgr, &n1_addr.to_string(), "uuid-1").await;
        register_node(&mgr, &n2_addr.to_string(), "uuid-2").await;

        let stream_id = create_stream(&mgr, 2).await;
        let pool = Rc::new(ConnPool::new());
        let sc = StreamClient::connect(
            &mgr_addr.to_string(),
            "test-incomplete".to_string(),
            1024 * 1024,
            pool.clone(),
        )
        .await
        .expect("connect sc");

        let payload = b"incomplete-residue-test-payload";
        let r = sc.append(stream_id, payload).await.expect("append");
        let extent_id = r.extent_id;

        let resp = mgr
            .call(
                MSG_STREAM_ALLOC_EXTENT,
                rkyv_encode(&StreamAllocExtentReq {
                    stream_id,
                    owner_key: sc.owner_key().to_string(),
                    owner_epoch: sc.owner_epoch(),
                    seal_commit: Some(r.end),
                    exclude_node_ids: vec![],
                    seal_extent_id: 0,
                }),
            )
            .await
            .expect("seal");
        let seal: StreamAllocExtentResp = rkyv_decode(&resp).expect("decode seal");
        assert_eq!(seal.code, CODE_OK, "seal failed: {}", seal.message);

        sc.invalidate_extent_cache(extent_id);
        let ext_info = sc.get_extent_info(extent_id).await.expect("extent info");
        let replace_id = ext_info.replicates[1];
        let target = register_node(&mgr, &n3_addr.to_string(), "uuid-3").await;
        let target_id = target.node_id;
        start_en_with_manager(
            n3_addr,
            n3_dir.path().to_path_buf(),
            target.disk_uuids[0].1,
            mgr_addr,
        );
        assert!(
            ext_info.sealed_length > 0,
            "extent must be sealed with data"
        );

        let en3 = RpcClient::connect_as(n3_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("connect n3");

        // Plant the residue: n3 now HOLDS this extent id, but empty + unsealed —
        // exactly what a recovery killed mid-copy leaves behind.
        let resp = en3
            .call(
                ext::MSG_ALLOC_EXTENT,
                ext::rkyv_encode(&ext::AllocExtentReq { extent_id, owner_epoch: 0 }),
            )
            .await
            .expect("plant residue");
        let code: ext::CodeResp = ext::rkyv_decode(&resp).expect("decode alloc");
        assert_eq!(code.code, ext::CODE_OK, "planting residue failed: {}", code.message);

        // Dispatch recovery. PRE-FIX this returns CODE_PRECONDITION
        // "extent {id} already exists" — and would do so forever.
        let task = ext::RecoveryTask {
            extent_id,
            replace_id,
            node_id: target_id,
            start_time: 0,
        };
        let request = manager_control.instruction(task.clone()).await;
        let resp = en3
            .call(ext::MSG_REQUIRE_RECOVERY, ext::rkyv_encode(&request))
            .await
            .expect("require_recovery");
        let code: ext::CodeResp = ext::rkyv_decode(&resp).expect("decode require_recovery");
        assert_eq!(
            code.code,
            ext::CODE_OK,
            "an INCOMPLETE local copy must be discarded and rebuilt, not refused \
             forever (this is the permanent (node,extent) poisoning), got: {}",
            code.message
        );

        // And the rebuild must actually complete — the discard is only correct if
        // what follows is a real recovery.
        let mut done: Vec<ext::RecoveryTaskDone> = Vec::new();
        for _ in 0..50 {
            compio::time::sleep(Duration::from_millis(200)).await;
            let resp = en3
                .call(
                    ext::MSG_DF,
                    ext::rkyv_encode(&ext::DfReq {
                        tasks: vec![],
                        disk_ids: vec![],
                    }),
                )
                .await
                .expect("df drain");
            let df: ext::DfResp = ext::rkyv_decode(&resp).expect("decode df");
            if !df.done_tasks.is_empty() {
                done = df.done_tasks;
                break;
            }
        }
        assert_eq!(done.len(), 1, "the rebuild after discarding the stub must complete");
        assert_eq!(done[0].task.extent_id, extent_id);
        assert_eq!(done[0].task.replace_id, replace_id);
    });
}

/// R2 semantics: a Recovery marker is a STANDING INSTRUCTION, so the dispatch
/// loop re-sends it to the node it pinned instead of skipping — and that re-send
/// must be harmless. The dangerous shape it replaces: if the EN answered "already
/// running" with a rejection, the re-dispatch would drain the marker of a HEALTHY
/// in-flight recovery and go hunting for another candidate.
///
/// Asserted here at the EN's contract boundary: a second dispatch of the same
/// task while the first is still running must be an idempotent ACCEPT.
#[test]
fn redispatch_while_running_is_an_idempotent_accept() {
    use autumn_rpc::extent_rpc as ext;
    use autumn_stream::{ExtentNode, ExtentNodeConfig};

    fn start_en_with_manager(
        addr: std::net::SocketAddr,
        dir: std::path::PathBuf,
        disk_id: u64,
        mgr_addr: std::net::SocketAddr,
    ) {
        std::thread::spawn(move || {
            compio::runtime::Runtime::new().unwrap().block_on(async {
                let cfg = ExtentNodeConfig::new(dir, disk_id)
                    .with_manager_endpoint(mgr_addr.to_string());
                let n = ExtentNode::new(cfg).await.expect("extent node");
                let _ = n.serve(addr).await;
            });
        });
        std::thread::sleep(Duration::from_millis(200));
    }

    let mgr_addr = pick_addr();
    let manager_control = start_recovery_manager(mgr_addr);

    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n3_dir = tempfile::tempdir().expect("n3");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    let n3_addr = pick_addr();

    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("connect mgr");
        register_node(&mgr, &n1_addr.to_string(), "uuid-1").await;
        register_node(&mgr, &n2_addr.to_string(), "uuid-2").await;

        let stream_id = create_stream(&mgr, 2).await;
        let pool = Rc::new(ConnPool::new());
        let sc = StreamClient::connect(
            &mgr_addr.to_string(),
            "test-redispatch".to_string(),
            1024 * 1024,
            pool.clone(),
        )
        .await
        .expect("connect sc");

        let r = sc.append(stream_id, b"redispatch-payload").await.expect("append");
        let extent_id = r.extent_id;
        let resp = mgr
            .call(
                MSG_STREAM_ALLOC_EXTENT,
                rkyv_encode(&StreamAllocExtentReq {
                    stream_id,
                    owner_key: sc.owner_key().to_string(),
                    owner_epoch: sc.owner_epoch(),
                    seal_commit: Some(r.end),
                    exclude_node_ids: vec![],
                    seal_extent_id: 0,
                }),
            )
            .await
            .expect("seal");
        let seal: StreamAllocExtentResp = rkyv_decode(&resp).expect("decode seal");
        assert_eq!(seal.code, CODE_OK, "seal failed: {}", seal.message);

        sc.invalidate_extent_cache(extent_id);
        let ext_info = sc.get_extent_info(extent_id).await.expect("extent info");
        let replace_id = ext_info.replicates[1];
        let target = register_node(&mgr, &n3_addr.to_string(), "uuid-3").await;
        let target_id = target.node_id;
        start_en_with_manager(
            n3_addr,
            n3_dir.path().to_path_buf(),
            target.disk_uuids[0].1,
            mgr_addr,
        );

        let en3 = RpcClient::connect_as(n3_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("connect n3");
        let task = ext::RecoveryTask {
            extent_id,
            replace_id,
            node_id: target_id,
            start_time: 0,
        };
        let request = manager_control.instruction(task.clone()).await;
        let req = || ext::rkyv_encode(&request);

        let resp = en3
            .call(ext::MSG_REQUIRE_RECOVERY, req())
            .await
            .expect("dispatch #1");
        let code: ext::CodeResp = ext::rkyv_decode(&resp).expect("decode #1");
        assert_eq!(code.code, ext::CODE_OK, "first dispatch: {}", code.message);

        // Immediately re-send, the way the dispatch loop now does every tick.
        // Whether it lands mid-flight or after completion, it must be accepted:
        // mid-flight → "already running"; after → the adopt path. A rejection
        // here is what would make the manager drain a healthy marker.
        for i in 0..3 {
            let resp = en3
                .call(ext::MSG_REQUIRE_RECOVERY, req())
                .await
                .unwrap_or_else(|e| panic!("re-dispatch #{i} transport: {e}"));
            let code: ext::CodeResp = ext::rkyv_decode(&resp).expect("decode re-dispatch");
            assert_eq!(
                code.code,
                ext::CODE_OK,
                "re-dispatch #{i} must be an idempotent ACCEPT, got: {}",
                code.message
            );
        }

        // And the recovery still completes exactly once.
        let mut done: Vec<ext::RecoveryTaskDone> = Vec::new();
        for _ in 0..50 {
            compio::time::sleep(Duration::from_millis(200)).await;
            let resp = en3
                .call(
                    ext::MSG_DF,
                    ext::rkyv_encode(&ext::DfReq { tasks: vec![], disk_ids: vec![] }),
                )
                .await
                .expect("df drain");
            let df: ext::DfResp = ext::rkyv_decode(&resp).expect("decode df");
            if !df.done_tasks.is_empty() {
                done = df.done_tasks;
                break;
            }
        }
        assert_eq!(done.len(), 1, "re-dispatch must not spawn duplicate recoveries");
        assert_eq!(done[0].task.extent_id, extent_id);
    });
}
