//! Unreadable log records and the operator's word on them
//! (`autumn-op wal-drop-record`).
//!
//! A partition server that meets a log record no copy decodes (replay, GC)
//! stops there: nothing is dropped on a reader's own judgement. It reports the
//! record here (`MSG_REPORT_WAL_DAMAGE`); the leader keeps the report in
//! memory for the operator to see. The ways out are another copy coming back,
//! or the operator confirming that this one record is given up
//! (`MSG_WAL_DROP_RECORD`): the confirmation names the length the operator was
//! shown, is persisted (`walDrop/<extent>/<offset>`), audited, and handed to
//! the reporter with its next report. The reader skips exactly that range, and
//! only while no copy that answers decodes it.

use std::collections::BTreeMap;

use autumn_rpc::manager_rpc::*;
use autumn_rpc::{HandlerResult, StatusCode};
use bytes::Bytes;

use crate::persist::records::WalDropRecord;
use crate::AutumnManager;

pub(crate) const PREFIX: &str = "walDrop/";

/// A report not repeated for this long is forgotten: the reader got past the
/// record (another copy came back, or the drop was applied), or stopped
/// trying. Nothing is confirmed on an older one.
const REPORT_KEPT_SECS: i64 = 600;

/// (extent, offset) → the confirmed drop.
pub(crate) type Drops = BTreeMap<(u64, u64), WalDropRecord>;
/// (partition, extent, offset) → the latest report.
pub(crate) type Reports = BTreeMap<(u64, u64, u64), WalDamage>;

pub(crate) fn key(extent_id: u64, offset: u64) -> String {
    format!("{PREFIX}{extent_id}/{offset}")
}

/// `walDrop/<extent>/<offset>` → (extent, offset).
pub(crate) fn parse_key(raw: &str) -> Option<(u64, u64)> {
    let (extent, offset) = raw.strip_prefix(PREFIX)?.split_once('/')?;
    Some((extent.parse().ok()?, offset.parse().ok()?))
}

fn wire(r: &WalDropRecord) -> WalDrop {
    let WalDropRecord { extent_id, offset, len, part_id, by, at } = r.clone();
    WalDrop { extent_id, offset, len, part_id, by, at }
}

impl AutumnManager {
    /// Whether `extent_id` is on `part_id`'s log stream.
    fn on_partition_log(&self, part_id: u64, extent_id: u64) -> Result<(), String> {
        let s = self.store.inner.borrow();
        let Some(p) = s.partitions.get(&part_id) else {
            return Err(format!("partition {part_id} not found"));
        };
        match s.streams.get(&p.log_stream) {
            Some(st) if st.extent_ids.contains(&extent_id) => Ok(()),
            _ => Err(format!("extent {extent_id} is not on partition {part_id}'s log stream")),
        }
    }

    /// `MSG_REPORT_WAL_DAMAGE`. Leader-gated: the reports live on the leader.
    /// The partition skips the drops it is answered with, so leadership is
    /// confirmed in etcd first, and nothing below awaits.
    pub(crate) async fn handle_report_wal_damage(&self, payload: Bytes) -> HandlerResult {
        let resp = |code: u8, message: String, drops: Vec<WalDrop>| {
            Ok(rkyv_encode(&ReportWalDamageResp { code, message, drops }))
        };
        if let Err(err) = self.confirm_leader().await {
            return resp(Self::err_to_code(&err), err.to_string(), Vec::new());
        }
        let req: ReportWalDamageReq =
            rkyv_decode(&payload).map_err(|e| (StatusCode::InvalidArgument, e))?;
        let mut d = req.damage;
        if let Err(why) = self.on_partition_log(d.part_id, d.extent_id) {
            return resp(CODE_PRECONDITION, why, Vec::new());
        }
        let now = Self::epoch_seconds();
        d.reported_at = now;
        let extent_id = d.extent_id;
        tracing::warn!(
            part_id = d.part_id,
            extent_id,
            offset = d.offset,
            len = d.len,
            detail = %d.detail,
            "a partition reported a log record no copy decodes"
        );
        {
            let mut reports = self.wal_reports.borrow_mut();
            reports.retain(|_, r| r.reported_at >= now - REPORT_KEPT_SECS);
            reports.insert((d.part_id, d.extent_id, d.offset), d);
        }
        let drops = self
            .wal_drops
            .borrow()
            .range((extent_id, 0)..=(extent_id, u64::MAX))
            .map(|(_, r)| wire(r))
            .collect();
        resp(CODE_OK, String::new(), drops)
    }

    /// `MSG_WAL_DAMAGE_LIST`. Leader-gated.
    pub(crate) fn handle_wal_damage_list(&self, payload: Bytes) -> HandlerResult {
        let resp = |code: u8, message: String, reported: Vec<WalDamage>, confirmed: Vec<WalDrop>| {
            Ok(rkyv_encode(&WalDamageListResp { code, message, reported, confirmed }))
        };
        if let Err(err) = self.ensure_leader() {
            return resp(Self::err_to_code(&err), err.to_string(), Vec::new(), Vec::new());
        }
        let req: WalDamageListReq =
            rkyv_decode(&payload).map_err(|e| (StatusCode::InvalidArgument, e))?;
        let wanted = |part_id: u64| req.part_id == 0 || req.part_id == part_id;
        let drops = self.wal_drops.borrow();
        let fresh = Self::epoch_seconds() - REPORT_KEPT_SECS;
        let mut reports = self.wal_reports.borrow_mut();
        reports.retain(|_, d| d.reported_at >= fresh);
        // A report its own confirmation covers is no longer pending; one a
        // confirmation of another length does not cover still is.
        let reported = reports
            .values()
            .filter(|d| wanted(d.part_id))
            .filter(|d| drops.get(&(d.extent_id, d.offset)).is_none_or(|r| r.len != d.len))
            .cloned()
            .collect();
        // A drop is the extent's: every partition whose log lists it sees it.
        let confirmed = drops
            .values()
            .filter(|r| wanted(r.part_id) || self.on_partition_log(req.part_id, r.extent_id).is_ok())
            .map(wire)
            .collect();
        resp(CODE_OK, String::new(), reported, confirmed)
    }

    /// `MSG_WAL_DROP_RECORD`. Leader-gated, admin only; audited.
    pub(crate) async fn handle_wal_drop_record(&self, payload: Bytes) -> HandlerResult {
        let resp = |code: u8, message: String, drop: Option<WalDrop>| {
            Ok(rkyv_encode(&WalDropRecordResp { code, message, drop }))
        };
        if let Err(err) = self.ensure_leader() {
            return resp(Self::err_to_code(&err), err.to_string(), None);
        }
        let req: WalDropRecordReq =
            rkyv_decode(&payload).map_err(|e| (StatusCode::InvalidArgument, e))?;
        let (code, message, drop) = self.wal_drop_record(&req).await;
        self.append_audit(MgrAuditEntry {
            op: if req.op == WAL_DROP_CANCEL { AUDIT_OP_WAL_DROP_CANCEL } else { AUDIT_OP_WAL_DROP },
            node_id: 0,
            extent_id: req.extent_id,
            by: req.by.clone(),
            reason: format!(
                "partition {} extent {} offset {} len {}",
                req.part_id,
                req.extent_id,
                req.offset,
                drop.as_ref().map_or(req.len, |d| d.len)
            ),
            result_code: code,
            result_message: message.clone(),
            ts_ns: 0,
        })
        .await;
        resp(code, message, drop)
    }

    async fn wal_drop_record(&self, req: &WalDropRecordReq) -> (u8, String, Option<WalDrop>) {
        if req.by.is_empty() {
            return (CODE_INVALID_ARGUMENT, "who confirms it (--by) is required".to_string(), None);
        }
        let _guard = self.wal_drop_lock.lock().await;
        let at = (req.extent_id, req.offset);
        let (row, written) = match req.op {
            WAL_DROP_CONFIRM => {
                if let Err(why) = self.on_partition_log(req.part_id, req.extent_id) {
                    return (CODE_PRECONDITION, why, None);
                }
                // Only what a partition reported, lately, at the length it
                // reported and the operator was shown: the reader applies a
                // drop only when it computes the same.
                let fresh = Self::epoch_seconds() - REPORT_KEPT_SECS;
                let reported = self
                    .wal_reports
                    .borrow()
                    .get(&(req.part_id, req.extent_id, req.offset))
                    .filter(|d| d.reported_at >= fresh)
                    .cloned();
                let Some(d) = reported else {
                    return (
                        CODE_PRECONDITION,
                        format!(
                            "partition {} has reported no unreadable record at extent {} offset {} \
                             in the last {REPORT_KEPT_SECS} s; `autumn-op wal-drop-record {}` lists \
                             what it reported",
                            req.part_id, req.extent_id, req.offset, req.part_id
                        ),
                        None,
                    );
                };
                if d.len == 0 {
                    return (
                        CODE_PRECONDITION,
                        format!(
                            "the record at extent {} offset {} has no known end (no readable record \
                             follows in what partition {} read); it cannot be dropped by command",
                            req.extent_id, req.offset, req.part_id
                        ),
                        None,
                    );
                }
                if d.len != req.len {
                    return (
                        CODE_PRECONDITION,
                        format!(
                            "partition {} now reports {} bytes at extent {} offset {}, not the {} \
                             confirmed; look again (`autumn-op wal-drop-record {}`)",
                            req.part_id, d.len, req.extent_id, req.offset, req.len, req.part_id
                        ),
                        None,
                    );
                }
                if let Some(r) = self.wal_drops.borrow().get(&at).filter(|r| r.len == d.len) {
                    return (CODE_OK, "already confirmed".to_string(), Some(wire(r)));
                }
                let row = WalDropRecord {
                    extent_id: req.extent_id,
                    offset: req.offset,
                    len: d.len,
                    part_id: req.part_id,
                    by: req.by.clone(),
                    at: Self::epoch_seconds(),
                };
                let was = self.wal_drops.borrow().get(&at).map(crate::persist::encode);
                let written = match &self.etcd {
                    Some(etcd) => {
                        let k = key(req.extent_id, req.offset);
                        let cmp = vec![Self::compare_was(&k, was)];
                        etcd.put_delete_txn_compare(vec![(k, crate::persist::encode(&row))], vec![], cmp).await
                    }
                    None => Ok(()),
                };
                (row, written)
            }
            WAL_DROP_CANCEL => {
                let Some(row) = self.wal_drops.borrow().get(&at).cloned() else {
                    return (
                        CODE_NOT_FOUND,
                        format!("no confirmed drop at extent {} offset {}", req.extent_id, req.offset),
                        None,
                    );
                };
                let written = match &self.etcd {
                    Some(etcd) => {
                        let k = key(req.extent_id, req.offset);
                        let cmp = vec![Self::compare_was(&k, Some(crate::persist::encode(&row)))];
                        etcd.put_delete_txn_compare(Vec::new(), vec![k], cmp).await
                    }
                    None => Ok(()),
                };
                (row, written)
            }
            other => return (CODE_INVALID_ARGUMENT, format!("unknown wal drop op {other}"), None),
        };
        if let Err(err) = written {
            return (Self::err_to_code(&err), err.to_string(), None);
        }
        tracing::warn!(
            part_id = req.part_id,
            extent_id = req.extent_id,
            offset = req.offset,
            len = row.len,
            by = %req.by,
            cancel = req.op == WAL_DROP_CANCEL,
            "wal record drop changed"
        );
        if req.op == WAL_DROP_CANCEL {
            self.wal_drops.borrow_mut().remove(&at);
        } else {
            self.wal_drops.borrow_mut().insert(at, row.clone());
        }
        (CODE_OK, String::new(), Some(wire(&row)))
    }

    /// An extent is deleted: its confirmed drops go with it.
    pub(crate) async fn forget_wal_drops(&self, extent_id: u64) -> Result<(), autumn_common::AppError> {
        // After a confirmation in flight: it would otherwise land on a
        // deleted extent and stay listed.
        let _guard = self.wal_drop_lock.lock().await;
        let rows: Vec<(u64, Vec<u8>)> = self
            .wal_drops
            .borrow()
            .range((extent_id, 0)..=(extent_id, u64::MAX))
            .map(|(k, r)| (k.1, crate::persist::encode(r)))
            .collect();
        if rows.is_empty() {
            return Ok(());
        }
        let offsets: Vec<u64> = rows.iter().map(|(o, _)| *o).collect();
        if let Some(etcd) = &self.etcd {
            let cmp = rows.iter().map(|(o, was)| Self::compare_was(&key(extent_id, *o), Some(was.clone()))).collect();
            etcd.put_delete_txn_compare(Vec::new(), offsets.iter().map(|o| key(extent_id, *o)).collect(), cmp)
                .await?;
        }
        let mut drops = self.wal_drops.borrow_mut();
        for o in offsets {
            drops.remove(&(extent_id, o));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persist::records::{PartitionRecord, StreamRecord};

    fn run<F: std::future::Future<Output = T>, T>(f: F) -> T {
        compio::runtime::Runtime::new().unwrap().block_on(f)
    }

    /// Partition 5 with log stream 100 = extents [7, 8].
    fn manager() -> AutumnManager {
        let m = AutumnManager::new();
        m.leader.set(true);
        let mut s = m.store.inner.borrow_mut();
        s.streams.insert(
            100,
            StreamRecord { stream_id: 100, extent_ids: vec![7, 8], ec_data_shard: 3, ec_parity_shard: 0, replicates: 3 },
        );
        s.partitions.insert(5, PartitionRecord { part_id: 5, log_stream: 100, row_stream: 101, meta_stream: 102, rg: None });
        drop(s);
        m
    }

    fn report(m: &AutumnManager, extent_id: u64, offset: u64, len: u64) -> ReportWalDamageResp {
        let damage = WalDamage { part_id: 5, extent_id, offset, len, records_after: 3, detail: "CRC mismatch".into(), reported_at: 0 };
        let resp = run(m.handle_report_wal_damage(rkyv_encode(&ReportWalDamageReq { damage })));
        rkyv_decode(&resp.unwrap()).unwrap()
    }

    fn drop_op(m: &AutumnManager, extent_id: u64, offset: u64, op: u8, by: &str) -> WalDropRecordResp {
        drop_len(m, extent_id, offset, 41, op, by)
    }

    fn drop_len(m: &AutumnManager, extent_id: u64, offset: u64, len: u64, op: u8, by: &str) -> WalDropRecordResp {
        let req = WalDropRecordReq { part_id: 5, extent_id, offset, len, by: by.into(), op };
        rkyv_decode(&run(m.handle_wal_drop_record(rkyv_encode(&req))).unwrap()).unwrap()
    }

    fn list(m: &AutumnManager) -> WalDamageListResp {
        rkyv_decode(&m.handle_wal_damage_list(rkyv_encode(&WalDamageListReq { part_id: 0 })).unwrap()).unwrap()
    }

    /// A drop is confirmed only for a record a partition reported, at the
    /// length it reported, and reaches that partition with its next report.
    #[test]
    fn a_reported_record_is_dropped_only_on_an_operators_word() {
        let m = manager();
        // Nothing reported: nothing to confirm.
        let r = drop_op(&m, 7, 400, WAL_DROP_CONFIRM, "alice");
        assert_eq!(r.code, CODE_PRECONDITION, "{}", r.message);

        let r = report(&m, 7, 400, 41);
        assert_eq!((r.code, r.drops.len()), (CODE_OK, 0), "{}", r.message);
        let l = list(&m);
        assert_eq!((l.reported.len(), l.confirmed.len()), (1, 0));
        assert_eq!((l.reported[0].offset, l.reported[0].len, l.reported[0].records_after), (400, 41, 3));

        // Who confirms is required; another offset was not reported; another
        // length is not what the operator was shown.
        assert_eq!(drop_op(&m, 7, 400, WAL_DROP_CONFIRM, "").code, CODE_INVALID_ARGUMENT);
        assert_eq!(drop_op(&m, 7, 401, WAL_DROP_CONFIRM, "alice").code, CODE_PRECONDITION);
        let r = drop_len(&m, 7, 400, 40, WAL_DROP_CONFIRM, "alice");
        assert_eq!(r.code, CODE_PRECONDITION);
        assert!(r.message.contains("now reports 41 bytes"), "{}", r.message);
        assert!(list(&m).confirmed.is_empty());

        let r = drop_op(&m, 7, 400, WAL_DROP_CONFIRM, "alice");
        assert_eq!(r.code, CODE_OK, "{}", r.message);
        let d = r.drop.expect("the drop");
        assert_eq!((d.extent_id, d.offset, d.len, d.part_id, d.by.as_str()), (7, 400, 41, 5, "alice"));
        let l = list(&m);
        assert_eq!((l.reported.len(), l.confirmed.len()), (0, 1), "a confirmed record is no longer pending");

        // The reader learns it with its next report, for that extent only.
        assert_eq!(report(&m, 7, 400, 41).drops, vec![d.clone()]);
        assert!(report(&m, 8, 0, 30).drops.is_empty());

        // Withdrawn: the reader is told nothing again.
        assert_eq!(drop_op(&m, 7, 400, WAL_DROP_CANCEL, "bob").code, CODE_OK);
        assert_eq!(drop_op(&m, 7, 400, WAL_DROP_CANCEL, "bob").code, CODE_NOT_FOUND);
        assert!(report(&m, 7, 400, 41).drops.is_empty());
    }

    /// The reader now finds another length at a confirmed offset: the old
    /// confirmation does not cover it. The record is pending again and can be
    /// confirmed at the new length.
    #[test]
    fn a_confirmation_covers_only_the_length_it_was_made_for() {
        let m = manager();
        report(&m, 7, 400, 41);
        assert_eq!(drop_op(&m, 7, 400, WAL_DROP_CONFIRM, "alice").code, CODE_OK);
        assert_eq!(report(&m, 7, 400, 60).drops.len(), 1, "the reader gets it and will not apply it");
        let l = list(&m);
        assert_eq!((l.reported.len(), l.reported[0].len), (1, 60), "pending again at the new length");
        assert_eq!(drop_len(&m, 7, 400, 41, WAL_DROP_CONFIRM, "alice").code, CODE_PRECONDITION);
        let r = drop_len(&m, 7, 400, 60, WAL_DROP_CONFIRM, "bob");
        assert_eq!((r.code, r.drop.map(|d| (d.len, d.by))), (CODE_OK, Some((60, "bob".to_string()))));
        assert!(list(&m).reported.is_empty());
    }

    /// Nothing is confirmed on a report the reader stopped repeating, or for
    /// an extent that left the partition's log.
    #[test]
    fn a_confirmation_needs_a_recent_report_of_a_listed_extent() {
        let m = manager();
        report(&m, 7, 400, 41);
        m.wal_reports.borrow_mut().values_mut().for_each(|d| d.reported_at -= REPORT_KEPT_SECS + 1);
        assert_eq!(drop_op(&m, 7, 400, WAL_DROP_CONFIRM, "alice").code, CODE_PRECONDITION);

        report(&m, 7, 400, 41);
        m.store.inner.borrow_mut().streams.get_mut(&100).unwrap().extent_ids = vec![8];
        let r = drop_op(&m, 7, 400, WAL_DROP_CONFIRM, "alice");
        assert_eq!(r.code, CODE_PRECONDITION);
        assert!(r.message.contains("not on partition 5's log"), "{}", r.message);
    }

    /// A drop is the extent's: a partition that shares the extent sees it
    /// listed, whoever's report was confirmed.
    #[test]
    fn a_sibling_partition_sees_the_drop_on_a_shared_extent() {
        let m = manager();
        {
            let mut s = m.store.inner.borrow_mut();
            s.streams.insert(
                200,
                StreamRecord { stream_id: 200, extent_ids: vec![7], ec_data_shard: 3, ec_parity_shard: 0, replicates: 3 },
            );
            s.partitions.insert(6, PartitionRecord { part_id: 6, log_stream: 200, row_stream: 201, meta_stream: 202, rg: None });
        }
        report(&m, 7, 400, 41);
        assert_eq!(drop_op(&m, 7, 400, WAL_DROP_CONFIRM, "alice").code, CODE_OK);
        let of = |part_id: u64| -> WalDamageListResp {
            rkyv_decode(&m.handle_wal_damage_list(rkyv_encode(&WalDamageListReq { part_id })).unwrap()).unwrap()
        };
        assert_eq!(of(6).confirmed.len(), 1);
        assert_eq!(of(5).confirmed.len(), 1);
    }

    #[test]
    fn a_record_with_no_known_end_cannot_be_dropped() {
        let m = manager();
        report(&m, 7, 400, 0);
        let r = drop_len(&m, 7, 400, 0, WAL_DROP_CONFIRM, "alice");
        assert_eq!(r.code, CODE_PRECONDITION);
        assert!(r.message.contains("no known end"), "{}", r.message);
    }

    #[test]
    fn a_report_must_name_an_extent_of_the_partitions_log() {
        let m = manager();
        assert_eq!(report(&m, 9, 0, 10).code, CODE_PRECONDITION);
        let damage = WalDamage { part_id: 6, extent_id: 7, offset: 0, len: 10, ..Default::default() };
        let resp = run(m.handle_report_wal_damage(rkyv_encode(&ReportWalDamageReq { damage })));
        let r: ReportWalDamageResp = rkyv_decode(&resp.unwrap()).unwrap();
        assert_eq!(r.code, CODE_PRECONDITION);
        assert!(list(&m).reported.is_empty());
    }

    #[test]
    fn a_deleted_extents_drops_go_with_it() {
        let m = manager();
        report(&m, 7, 400, 41);
        report(&m, 8, 16, 30);
        assert_eq!(drop_op(&m, 7, 400, WAL_DROP_CONFIRM, "alice").code, CODE_OK);
        assert_eq!(drop_len(&m, 8, 16, 30, WAL_DROP_CONFIRM, "alice").code, CODE_OK);
        run(m.forget_wal_drops(7)).unwrap();
        let left: Vec<u64> = list(&m).confirmed.iter().map(|d| d.extent_id).collect();
        assert_eq!(left, vec![8]);
    }

    #[test]
    fn the_key_names_the_extent_and_the_offset() {
        assert_eq!(key(42, 4096), "walDrop/42/4096");
        assert_eq!(parse_key("walDrop/42/4096"), Some((42, 4096)));
        assert_eq!(parse_key("walDrop/42"), None);
        assert_eq!(parse_key("extents/42/1"), None);
    }
}
