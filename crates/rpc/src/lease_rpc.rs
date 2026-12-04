//! Leases issued by partition servers: the persisted forms.
//!
//! A partition issues leases on names that fall in its key range (fs uses an
//! inode's key). The writer slot (WRITE / REPLACE / EXCLUSIVE) is persisted:
//! every grant and release is a log record, and every checkpoint carries the
//! held writer slots. Readers are memory-only. These are the persisted shapes;
//! they live here because `TableLocations`, the checkpoint, does.

use rkyv::{Archive, Deserialize, Serialize};

/// A file open for reading; tolerates a writer.
pub const MODE_READ: u8 = 1;
/// A file open for writing in place.
pub const MODE_WRITE: u8 = 2;
/// A reader that pins the content (an S3 GET): excludes writes in place.
pub const MODE_STABLE: u8 = 3;
/// A writer that swaps the inode out of its name (an S3 overwrite).
pub const MODE_REPLACE: u8 = 4;
/// Reclaiming the data: excludes every other holder.
pub const MODE_EXCLUSIVE: u8 = 5;

/// One held writer slot, in a checkpoint and in a `LEASE_HOLD` log record.
#[derive(Archive, Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct LeaseRecord {
    pub name: Vec<u8>,
    /// The version the slot was granted at: the holder's lease epoch.
    pub version: u64,
    /// The holder: (client kind, client uuid).
    pub holder: (u8, [u8; 16]),
    /// `MODE_WRITE`, `MODE_REPLACE` or `MODE_EXCLUSIVE`.
    pub mode: u8,
}

/// The lease table in a checkpoint.
#[derive(Archive, Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct LeaseCheckpoint {
    /// The partition's counter when the snapshot was taken; versions and
    /// record numbers come from it.
    pub seq: u64,
    /// The highest lease record number applied to memory when the snapshot
    /// was taken. Records commit in order, so every record up to it is in the
    /// snapshot and replay skips them; a record numbered above it (one in
    /// flight at the snapshot) is replayed.
    pub applied_rec: u64,
    /// The names whose writer slot is held.
    pub entries: Vec<LeaseRecord>,
}
