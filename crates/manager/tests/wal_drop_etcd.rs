//! A confirmed drop of an unreadable log record against a real etcd: it is
//! audited, the next leader still holds it and hands it to the reporting
//! partition, and reports themselves do not outlive the term.

mod support;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_client::ClusterClient;
use autumn_rpc::client::RpcClient;
use autumn_rpc::manager_rpc::*;
use autumn_rpc::version_hello::Role;
use support::{pick_addr, start_etcd};

const PART: u64 = 2101;

fn start_manager(addr: SocketAddr, etcd: String) -> Arc<AtomicBool> {
    let stop = Arc::new(AtomicBool::new(false));
    let stop_t = stop.clone();
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let m = autumn_manager::AutumnManager::new_with_etcd(vec![etcd], support::manager_identity())
                .await
                .expect("manager");
            compio::runtime::spawn(async move {
                if let Err(e) = m.serve(addr).await {
                    eprintln!("manager serve: {e:#}");
                }
            })
            .detach();
            while !stop_t.load(Ordering::Acquire) {
                compio::time::sleep(Duration::from_millis(50)).await;
            }
        });
    });
    support::wait_accepting(addr, "start_manager");
    stop
}

async fn report(mgr: SocketAddr, damage: WalDamage) -> ReportWalDamageResp {
    let peer = RpcClient::connect_as(mgr, Role::Peer, None).await.expect("peer connection");
    let resp = peer.call(MSG_REPORT_WAL_DAMAGE, rkyv_encode(&ReportWalDamageReq { damage })).await.expect("report");
    rkyv_decode(&resp).expect("decode report")
}

#[test]
fn a_confirmed_drop_is_audited_and_survives_a_leader_change() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd_guard, etcd) = start_etcd().await;
        let mgr1 = pick_addr();
        let stop1 = start_manager(mgr1, etcd.clone());
        compio::time::sleep(Duration::from_secs(2)).await;
        let mgr2 = pick_addr();
        let _stop2 = start_manager(mgr2, etcd.clone());

        // One extent node, a partition whose log stream has one extent.
        let en_addr = pick_addr();
        let en_dir = tempfile::tempdir().unwrap();
        let disk = support::format_node(mgr1, en_addr, "wal-drop-etcd");
        support::start_extent_node_with_manager(en_addr, en_dir.path().to_path_buf(), disk, mgr1);
        let admin = RpcClient::connect_as(mgr1, Role::Admin, None).await.expect("admin connection");
        support::register_node(&admin, &en_addr.to_string(), "wal-drop-etcd").await;
        let (log, row, meta) = (
            support::create_stream(&admin, 1).await,
            support::create_stream(&admin, 1).await,
            support::create_stream(&admin, 1).await,
        );
        support::upsert_partition(&admin, PART, log, row, meta, b"", b"\xff").await;
        let resp = admin.call(MSG_STREAM_INFO, rkyv_encode(&StreamInfoReq { stream_ids: vec![log] })).await.expect("stream_info");
        let info: StreamInfoResp = rkyv_decode(&resp).expect("decode stream_info");
        let extent = info.streams[0].1.extent_ids[0];

        let damage = WalDamage {
            part_id: PART,
            extent_id: extent,
            offset: 4096,
            len: 41,
            records_after: 3,
            detail: "CRC mismatch; no copy that answers decodes it".into(),
            reported_at: 0,
        };
        let r = report(mgr1, damage.clone()).await;
        assert_eq!((r.code, r.drops.len()), (CODE_OK, 0), "{}", r.message);

        let op = ClusterClient::connect_admin(&format!("{mgr1},{mgr2}")).await.expect("admin client");
        let listed = op.wal_damage_list(PART).await.unwrap();
        assert_eq!((listed.reported.len(), listed.confirmed.len()), (1, 0));
        let confirm = WalDropRecordReq { part_id: PART, extent_id: extent, offset: 4096, len: 41, by: "alice".into(), op: WAL_DROP_CONFIRM };
        let r = op.wal_drop_record(confirm).await.unwrap();
        assert_eq!(r.code, CODE_OK, "confirm: {}", r.message);
        let dropped = r.drop.expect("the drop");
        assert_eq!((dropped.len, dropped.by.as_str(), dropped.part_id), (41, "alice", PART));

        // Audited, with who and what.
        let audit = op
            .mgr_call(MSG_QUERY_AUDIT_LOG, rkyv_encode(&QueryAuditLogReq { op_filter: AUDIT_OP_WAL_DROP, ..Default::default() }))
            .await
            .unwrap();
        let audit: QueryAuditLogResp = rkyv_decode(&audit).unwrap();
        let rows: Vec<(&str, u64, &str, u8)> =
            audit.entries.iter().map(|e| (e.by.as_str(), e.extent_id, e.reason.as_str(), e.result_code)).collect();
        let reason = format!("partition {PART} extent {extent} offset 4096 len 41");
        assert!(rows.contains(&("alice", extent, reason.as_str(), 0)), "{rows:?}");

        // A second record, reported and not confirmed.
        let other = WalDamage { offset: 8192, ..damage.clone() };
        assert_eq!(report(mgr1, other).await.code, CODE_OK);
        assert_eq!(op.wal_damage_list(PART).await.unwrap().reported.len(), 1);

        // Leader change: the confirmation is still there; the report is not.
        stop1.store(true, Ordering::Release);
        let start = Instant::now();
        let listed = loop {
            let admin2 = RpcClient::connect_as(mgr2, Role::Admin, None).await.expect("admin connection");
            let resp = admin2.call(MSG_WAL_DAMAGE_LIST, rkyv_encode(&WalDamageListReq { part_id: PART })).await.expect("list");
            let l: WalDamageListResp = rkyv_decode(&resp).expect("decode list");
            if l.code == CODE_OK {
                break l;
            }
            assert!(start.elapsed() < Duration::from_secs(40), "the standby never led: {}", l.message);
            compio::time::sleep(Duration::from_millis(200)).await;
        };
        assert_eq!(listed.confirmed, vec![dropped.clone()], "the next leader replays the confirmation");
        assert!(listed.reported.is_empty(), "a report is its term's");

        // The partition's next report is answered with it.
        let r = report(mgr2, damage).await;
        assert_eq!(r.code, CODE_OK, "{}", r.message);
        assert_eq!(r.drops, vec![dropped]);

        // Withdrawn on the new leader.
        let cancel = WalDropRecordReq { part_id: PART, extent_id: extent, offset: 4096, len: 0, by: "bob".into(), op: WAL_DROP_CANCEL };
        assert_eq!(op.wal_drop_record(cancel).await.unwrap().code, CODE_OK);
        assert!(op.wal_damage_list(PART).await.unwrap().confirmed.is_empty());
    });
}
