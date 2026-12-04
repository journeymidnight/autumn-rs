//! Leases issued by this partition (`lease_rpc.rs`): the lease table
//! (`registry`), its WAL records, the four client requests (`service`) and the
//! expiry scan.
//!
//! A writer-slot change is a WAL record (`OP_LEASE`) that goes through the
//! group commit like a put. It is encoded once, when queued (`queue`); Phase 3
//! and the replay read it back with the same `decode`, so the change applied in
//! memory is the bytes that were made durable.

pub(crate) mod peer;
pub(crate) mod registry;
pub(crate) mod service;
pub(crate) mod validate;

use std::cell::RefCell;
use std::rc::{Rc, Weak};
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use futures::channel::oneshot;

use crate::{PartitionData, WriteOp, WriteRequest, WriteResponder};
use registry::{DropWhy, Pending, Record, Replayed};

const KIND_HOLD: u8 = 1;
const KIND_DROP: u8 = 2;
/// A record that changes nothing; it only carries a record number.
const KIND_BASE: u8 = 3;

const WHY_CLOSED: u8 = 1;
const WHY_REVOKED: u8 = 2;

/// The record's key is the lease name (empty for a base record); its value:
/// `[kind][rec u64 LE]`, then for a hold `[version u64 LE][holder kind]
/// [holder uuid 16][mode]`, for a drop `[why]`.
fn encode(p: &Pending) -> (Bytes, Bytes) {
    let mut v = BytesMut::with_capacity(35);
    match p {
        Pending::Hold { rec, record } => {
            v.put_u8(KIND_HOLD);
            v.put_u64_le(*rec);
            v.put_u64_le(record.version);
            v.put_u8(record.holder.0);
            v.put_slice(&record.holder.1);
            v.put_u8(record.mode);
            (Bytes::copy_from_slice(&record.name), v.freeze())
        }
        Pending::Drop { rec, name, why } => {
            v.put_u8(KIND_DROP);
            v.put_u64_le(*rec);
            v.put_u8(match why {
                DropWhy::Closed => WHY_CLOSED,
                DropWhy::Revoked => WHY_REVOKED,
            });
            (Bytes::copy_from_slice(name), v.freeze())
        }
    }
}

/// A lease record's key (the user key) and value, as `encode` wrote them.
pub(crate) fn decode(name: &[u8], value: &[u8]) -> Result<Replayed, String> {
    let bad = || format!("lease record: {} value bytes do not decode", value.len());
    let (&kind, rest) = value.split_first().ok_or_else(bad)?;
    let rec = u64::from_le_bytes(rest.get(..8).ok_or_else(bad)?.try_into().expect("8 bytes"));
    let rest = &rest[8..];
    match (kind, rest.len()) {
        (KIND_HOLD, 26) => Ok(Replayed::Change(Pending::Hold {
            rec,
            record: autumn_rpc::lease_rpc::LeaseRecord {
                name: name.to_vec(),
                version: u64::from_le_bytes(rest[..8].try_into().expect("8 bytes")),
                holder: (rest[8], rest[9..25].try_into().expect("16 bytes")),
                mode: rest[25],
            },
        })),
        (KIND_DROP, 1) => {
            let why = match rest[0] {
                WHY_CLOSED => DropWhy::Closed,
                WHY_REVOKED => DropWhy::Revoked,
                _ => return Err(bad()),
            };
            Ok(Replayed::Change(Pending::Drop { rec, name: name.to_vec(), why }))
        }
        (KIND_BASE, 0) => Ok(Replayed::Base(rec)),
        _ => Err(bad()),
    }
}

/// What a queued record's writer hears: the name's version once it is
/// applied, or why it is not.
pub(crate) type Committed = oneshot::Receiver<Result<u64, String>>;

/// Queue `r` for the next group commit, in the order records are decided:
/// replay skips a record at or below the checkpoint's `applied_rec`, so records
/// must commit in number order. Call it under the borrow that decided `r`.
pub(crate) fn queue(p: &mut PartitionData, r: Record) -> Committed {
    let (name, value) = encode(&r.pending);
    push(p, name, value, Some(r.turn))
}

/// Queue a record that changes nothing (`LEASE_BASE`); like `queue`, under
/// the borrow that numbers it.
pub(crate) fn queue_base(p: &mut PartitionData) -> Committed {
    let rec = p.leases.base_record();
    let mut v = BytesMut::with_capacity(9);
    v.put_u8(KIND_BASE);
    v.put_u64_le(rec);
    push(p, Bytes::new(), v.freeze(), None)
}

fn push(p: &mut PartitionData, name: Bytes, value: Bytes, turn: Option<registry::TurnGuard>) -> Committed {
    let (outer, rx) = oneshot::channel();
    p.lease_writes.push(WriteRequest { op: WriteOp::Lease { name, value }, resp: WriteResponder::Lease { outer, _turn: turn } });
    if p.split_wake_tx.unbounded_send(()).is_err() {
        // The write loop is gone: nothing will take it. Dropped here, its
        // writer hears the channel closed and the name's turn ends.
        p.lease_writes.pop();
    }
    rx
}

/// Whether the partition is frozen for a split or merge: no record can be
/// written until it is lifted.
pub(crate) fn frozen(p: &PartitionData) -> bool {
    p.merge_freeze.is_halted() || p.frozen_for_split.get().is_some()
}

/// Once a second, on the partition thread: writer slots past their TTL are
/// dropped (a record each; one that fails is found again next second), readers
/// past theirs go, and so do lapsed words of other partitions. No lease
/// expires while the partition is frozen. Ends with the partition.
pub(crate) async fn expiry_loop(part: Weak<RefCell<PartitionData>>) {
    loop {
        compio::time::sleep(Duration::from_secs(1)).await;
        let Some(part) = part.upgrade() else { return };
        let p = &mut *part.borrow_mut();
        let now = Instant::now();
        p.validations.tick(now);
        if frozen(p) {
            continue;
        }
        for r in p.leases.tick(now) {
            // Applied by Phase 3 whoever listens; a failure is logged there.
            drop(queue(p, r));
        }
    }
}

/// The partition opened (is reachable) at `now`: numbers continue above
/// every record seen, restored writers get a full TTL, readers from before
/// get `grace` to register again; if it ever issued a lease, the partitions
/// of its namespace are told to forget what earlier instances confirmed;
/// then the expiry scan starts.
pub(crate) fn start(part_id: u64, part: &Rc<RefCell<PartitionData>>, now: Instant, grace: Duration) {
    let issued_before = {
        let mut p = part.borrow_mut();
        let issued = p.leases.applied_rec > 0;
        p.leases.opened(now, grace);
        issued
    };
    if issued_before {
        peer::broadcast_open(part, now);
    }
    let weak = Rc::downgrade(part);
    crate::spawn_failstop(format!("lease-expiry[part {part_id}]"), expiry_loop(weak));
}

#[cfg(test)]
mod tests {
    use super::*;
    use autumn_rpc::lease_rpc::{LeaseRecord, MODE_WRITE};

    #[test]
    fn records_decode_to_what_was_encoded() {
        let hold = Pending::Hold {
            rec: 0x0102030405060708,
            record: LeaseRecord { name: b"fs/\x00ino".to_vec(), version: 0x1112131415161718, holder: (3, [7; 16]), mode: MODE_WRITE },
        };
        let drop_ = Pending::Drop { rec: 9, name: b"n".to_vec(), why: DropWhy::Revoked };
        for p in [hold, drop_] {
            let (k, v) = encode(&p);
            assert_eq!(decode(&k, &v).unwrap(), Replayed::Change(p));
        }
        let mut base = vec![KIND_BASE];
        base.extend_from_slice(&5u64.to_le_bytes());
        assert_eq!(decode(b"", &base).unwrap(), Replayed::Base(5));
        // Truncated or unknown records are refused, never guessed.
        let (k, v) = encode(&Pending::Drop { rec: 9, name: b"n".to_vec(), why: DropWhy::Closed });
        assert!(decode(&k, &v[..v.len() - 1]).is_err());
        assert!(decode(&k, &[9, 0, 0, 0, 0, 0, 0, 0, 0]).is_err());
    }
}
