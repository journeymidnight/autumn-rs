//! `disks/<id>` from format 1 (`disk_id`, `online`, `uuid`) to format 2
//! (`disk_id`, `uuid`). Whether a disk is online is live state the manager
//! keeps in memory; format 1 stored the value of registration and never
//! changed it. Run by `autumn-convert disk-records` with every manager
//! stopped.

use rkyv::{Archive, Deserialize, Serialize};

use crate::persist::records::DiskRecord;
use crate::persist::{decode, encode, PersistRecord, RECORD_TYPE_DISK};

#[derive(Archive, Serialize, Deserialize)]
struct DiskRecordV1 {
    disk_id: u64,
    online: bool,
    uuid: String,
}

impl PersistRecord for DiskRecordV1 {
    const RECORD_TYPE: u8 = RECORD_TYPE_DISK;
    const FORMAT_VERSION: u8 = 1;
    const NAME: &'static str = "disk (format 1)";
}

pub const DISKS_PREFIX: &str = "disks/";

/// The format-2 value for `raw`, or `None` when it already is one. Anything
/// else (another record, another version, a body that does not decode) is
/// an error naming the key.
pub fn convert_value(key: &str, raw: &[u8]) -> Result<Option<Vec<u8>>, String> {
    if raw.get(5) == Some(&DiskRecord::FORMAT_VERSION) {
        decode::<DiskRecord>(key, raw)?;
        return Ok(None);
    }
    let old = decode::<DiskRecordV1>(key, raw)?;
    Ok(Some(encode(&DiskRecord { disk_id: old.disk_id, uuid: old.uuid })))
}

/// A format-1 value, for tests that need a record the old release wrote.
#[doc(hidden)]
pub fn encode_v1(disk_id: u64, online: bool, uuid: &str) -> Vec<u8> {
    encode(&DiskRecordV1 { disk_id, online, uuid: uuid.to_string() })
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Report {
    pub converted: usize,
    pub already: usize,
}

/// Convert every `disks/` value. Refuses while any manager runs (one that
/// replayed format 1 would compare with it), decodes every value before
/// writing any, and each write compares the bytes it read and that no
/// manager leads. A dry run only reads, and runs beside the managers.
pub async fn convert_disk_records(etcd: &autumn_etcd::EtcdClient, dry_run: bool) -> anyhow::Result<Report> {
    if !dry_run {
        let leader = etcd.get(crate::LEADER_KEY.as_bytes()).await?;
        let alive = etcd.get_prefix(crate::manager_members::MANAGER_ALIVE_PREFIX.as_bytes()).await?;
        if !leader.kvs.is_empty() || !alive.kvs.is_empty() {
            anyhow::bail!(
                "a manager runs ({} or {} is held): stop every manager first, and wait for their etcd leases to expire",
                crate::LEADER_KEY,
                crate::manager_members::MANAGER_ALIVE_PREFIX
            );
        }
    }
    let listed = etcd.get_prefix(DISKS_PREFIX.as_bytes()).await?;
    let mut report = Report::default();
    let mut writes = Vec::new();
    for kv in &listed.kvs {
        let key = String::from_utf8_lossy(&kv.key).into_owned();
        match convert_value(&key, &kv.value).map_err(|e| anyhow::anyhow!(e))? {
            None => report.already += 1,
            Some(new) => writes.push((kv.key.clone(), kv.value.clone(), new)),
        }
    }
    report.converted = writes.len();
    if dry_run {
        return Ok(report);
    }
    for (key, old, new) in writes {
        let txn = autumn_etcd::proto::TxnRequest {
            compare: vec![
                autumn_etcd::Cmp::value(&key, &old),
                autumn_etcd::Cmp::create_revision(crate::LEADER_KEY.as_bytes(), 0),
            ],
            success: vec![autumn_etcd::Op::put(&key, &new)],
            failure: vec![],
        };
        if !etcd.txn(txn).await?.succeeded {
            anyhow::bail!(
                "{} changed during the conversion, or a manager started",
                String::from_utf8_lossy(&key)
            );
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_format_1_value_converts_and_a_format_2_value_is_left() {
        let v1 = encode_v1(7, false, "u7");
        let v2 = convert_value("disks/7", &v1).unwrap().expect("converted");
        let back: DiskRecord = decode("disks/7", &v2).unwrap();
        assert_eq!((back.disk_id, back.uuid.as_str()), (7, "u7"));
        assert_eq!(convert_value("disks/7", &v2).unwrap(), None);
    }

    /// What the release before format 2 wrote (its frozen encoding).
    #[test]
    fn the_old_release_bytes_convert() {
        let hex = "41554d470701757569642d6669656c640000000000007877767574737271000000008a000000e4ffffff00000000";
        let raw: Vec<u8> = (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect();
        let v2 = convert_value("disks/1", &raw).unwrap().expect("converted");
        let back: DiskRecord = decode("disks/1", &v2).unwrap();
        assert_eq!((back.disk_id, back.uuid.as_str()), (0x7172737475767778, "uuid-field"));
    }

    #[test]
    fn anything_else_is_refused() {
        assert!(convert_value("disks/7", b"garbage").is_err());
        let node = encode(&crate::persist::records::NodeRecord::default());
        assert!(convert_value("disks/7", &node).is_err());
    }
}
