//! Leases issued by partition servers: the persisted forms.
//!
//! A partition issues leases on names that fall in its key range (fs uses an
//! inode's key). The writer slot (WRITE / REPLACE / EXCLUSIVE / DIR_DELEG) is persisted:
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
/// Changing a directory's entries synchronously: many holders at once, in
/// memory only, at the name's version.
pub const MODE_DIR_MUTATE: u8 = 6;
/// A directory delegated to one holder, which answers name operations itself
/// and commits them later: the writer slot, persisted.
pub const MODE_DIR_DELEG: u8 = 7;

/// One held writer slot, in a checkpoint and in a `LEASE_HOLD` log record.
#[derive(Archive, Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct LeaseRecord {
    pub name: Vec<u8>,
    /// The version the slot was granted at: the holder's lease epoch.
    pub version: u64,
    /// The holder: (client kind, client uuid).
    pub holder: (u8, [u8; 16]),
    /// `MODE_WRITE`, `MODE_REPLACE`, `MODE_EXCLUSIVE` or `MODE_DIR_DELEG`.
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

// ── messages ────────────────────────────────────────────────────────────────
//
// A client sends these to the partition its lease names fall in, like a key
// (`ClusterClient` routes by name). Every request but the long poll carries a
// list (one operation is a list of one) of names in that partition; each item
// is answered on its own, and the records the list needs go out in one group
// commit. A request with a stale `region_epoch` or a name out of range is
// refused as a whole (`FailedPrecondition`), and the client refreshes its
// routing.

/// Grant leases: `LeaseAcquireReq` -> `LeaseAcquireResp`.
pub const MSG_LEASE_ACQUIRE: u8 = 0x63;
/// Give up every mode held on each name: `LeaseReleaseReq` -> `LeaseReleaseResp`.
pub const MSG_LEASE_RELEASE: u8 = 0x64;
/// Renew this client's leases on each name: `LeaseHeartbeatReq` ->
/// `LeaseHeartbeatResp`. Writes nothing.
pub const MSG_LEASE_HEARTBEAT: u8 = 0x65;
/// Long poll of this client's inbox in the partition: `LeasePollReq` ->
/// `LeasePollResp`. A newer poll from the same client answers the older one
/// with no events.
pub const MSG_LEASE_POLL: u8 = 0x66;

/// Per-item codes.
pub const LEASE_OK: u8 = 0;
/// Another client's holding refuses the mode.
pub const LEASE_CONFLICT: u8 = 1;
/// Ask again after `eta_ms`: a holder being recalled, or the partition's
/// grace after it opened.
pub const LEASE_REVOKE_PENDING: u8 = 2;
/// `with_value` and the name's key does not exist: nothing granted.
pub const LEASE_NOT_FOUND: u8 = 3;
/// A mode that does not exist.
pub const LEASE_INVALID: u8 = 4;
/// Not settled, ask again: the record did not commit (or its outcome is
/// unknown), the partition is frozen or the name moved, or (`with_value`) the
/// grant stands but the value could not be read. Asking again for what is
/// held renews it.
pub const LEASE_UNAVAILABLE: u8 = 5;
/// Keys were found under `name ++ pending_suffix` (or that range is not all
/// in this partition): nothing granted. They are in `pending`; settle them
/// under `MODE_EXCLUSIVE` and ask again.
pub const LEASE_SETTLE_FIRST: u8 = 6;

/// Inbox event kinds.
pub const EVENT_WRITER_CLOSED: u8 = 1;
/// The writer slot was taken away (its TTL, or a forced acquire).
pub const EVENT_LEASE_REVOKED: u8 = 2;
/// Events were lost (the inbox overflowed): everything held in this partition
/// must be read again. Its name is empty.
pub const EVENT_META_CHANGED: u8 = 3;
/// To a writer being recalled: release within the grace, `version` ms.
pub const EVENT_WILL_REVOKE_IN: u8 = 4;

/// What kind of client a `ClientId` is; part of the holder's identity.
pub const CLIENT_KIND_FUSE: u8 = 1;
pub const CLIENT_KIND_S3: u8 = 2;
pub const CLIENT_KIND_PYTHON: u8 = 3;
pub const CLIENT_KIND_TOOL: u8 = 4;

/// Who holds a lease: a client process. `host` is for diagnostics only.
#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ClientId {
    pub kind: u8,
    pub uuid: [u8; 16],
    pub host: String,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseHead {
    pub part_id: u64,
    pub region_epoch: u64,
    pub client: ClientId,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct AcquireItem {
    pub name: Vec<u8>,
    pub mode: u8,
    /// Depose another client's WRITE after a grace (WRITE only).
    pub force: bool,
    /// Also answer the value of the key `name` (read after the grant);
    /// grant nothing when it does not exist.
    pub with_value: bool,
    /// Non-empty: after the grant, read the keys under `name ++
    /// pending_suffix`. Any found (or the range not all in this partition)
    /// takes a grant other than `MODE_EXCLUSIVE` back (`LEASE_SETTLE_FIRST`);
    /// an EXCLUSIVE grant stands and carries them.
    pub pending_suffix: Vec<u8>,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseAcquireReq {
    pub head: LeaseHead,
    pub items: Vec<AcquireItem>,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct AcquireResult {
    pub code: u8,
    pub message: String,
    /// The name's version: a writer's lease epoch; for a reader a hint.
    pub version: u64,
    pub writer_present: bool,
    pub ttl_ms: u32,
    /// `LEASE_REVOKE_PENDING`: when to ask again.
    pub eta_ms: u32,
    pub value: Option<Vec<u8>>,
    /// `pending_suffix`: the keys found and their values (at most
    /// `MAX_PENDING_KEYS`, in key order).
    pub pending: Vec<(Vec<u8>, Vec<u8>)>,
    /// `pending_suffix`: the range is not all in this partition (a split cut
    /// inside it), so `pending` may miss keys: read them across partitions.
    pub pending_partial: bool,
}

/// The most keys an acquire answers under `pending_suffix`.
pub const MAX_PENDING_KEYS: u32 = 256;

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseAcquireResp {
    pub code: u8,
    pub message: String,
    pub items: Vec<AcquireResult>,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseReleaseReq {
    pub head: LeaseHead,
    pub names: Vec<Vec<u8>>,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ReleaseResult {
    pub code: u8,
    pub message: String,
    /// The name's version after the release.
    pub version: u64,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseReleaseResp {
    pub code: u8,
    pub message: String,
    pub items: Vec<ReleaseResult>,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseHeartbeatReq {
    pub head: LeaseHead,
    pub names: Vec<Vec<u8>>,
    /// Names among `names` this holder is being recalled from and still
    /// flushing: each moves the recall's deadline on (`MODE_DIR_DELEG` only).
    pub flushing: Vec<Vec<u8>>,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct HeartbeatResult {
    /// False: this client holds nothing on the name any more.
    pub held: bool,
    pub version: u64,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseHeartbeatResp {
    pub code: u8,
    pub message: String,
    pub ttl_ms: u32,
    pub items: Vec<HeartbeatResult>,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeasePollReq {
    pub head: LeaseHead,
    /// At most 10 000.
    pub wait_ms: u32,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseEvent {
    pub name: Vec<u8>,
    pub version: u64,
    pub kind: u8,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeasePollResp {
    pub code: u8,
    pub message: String,
    pub events: Vec<LeaseEvent>,
}

// ── between partition servers (Peer connections only) ───────────────────────
//
// M is the partition that issues a lease, P a partition holding data written
// under it. P asks M whether a writer's epoch is still the writer's
// (`MSG_LEASE_VALIDATE`) and may accept that writer's writes for a while;
// before M grants the slot to another writer it tells those P instances to
// forget (`MSG_LEASE_INVALIDATE`), and when M opens it tells every partition of
// its namespace to forget what earlier instances of M confirmed
// (`MSG_LEASE_INVALIDATE_RANGE`).

/// P → M: `LeaseValidateReq` -> `LeaseValidateResp`.
pub const MSG_LEASE_VALIDATE: u8 = 0x67;
/// M → P: `LeaseInvalidateReq` -> `LeaseInvalidateResp`.
pub const MSG_LEASE_INVALIDATE: u8 = 0x68;
/// M → every partition of its namespace, at open:
/// `LeaseInvalidateRangeReq` -> `LeaseInvalidateResp`.
pub const MSG_LEASE_INVALIDATE_RANGE: u8 = 0x69;

/// A partition instance is its partition and the owner epoch it opened with
/// (every open acquires a higher one).
#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct PeerHead {
    /// The partition the request is for.
    pub part_id: u64,
    pub from_part: u64,
    pub from_owner_epoch: i64,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ValidateItem {
    pub name: Vec<u8>,
    pub epoch: u64,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseValidateReq {
    pub head: PeerHead,
    pub items: Vec<ValidateItem>,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ValidateResult {
    /// The name has a writer and `epoch` is its version.
    pub valid: bool,
    /// The name's committed version (the applied record number when it has
    /// no entry).
    pub version: u64,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseValidateResp {
    pub code: u8,
    pub message: String,
    /// The answering instance's owner epoch.
    pub m_owner_epoch: i64,
    pub items: Vec<ValidateResult>,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct InvalidateItem {
    pub name: Vec<u8>,
    /// Forget confirmations of epochs below this.
    pub version: u64,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseInvalidateReq {
    pub head: PeerHead,
    /// The P instance that was given the confirmations; an older instance
    /// answers `FailedPrecondition`.
    pub target_owner_epoch: i64,
    pub items: Vec<InvalidateItem>,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseInvalidateRangeReq {
    /// `from_owner_epoch` is the new instance of M: confirmations given by
    /// older instances are forgotten.
    pub head: PeerHead,
    pub start: Vec<u8>,
    /// Empty = unbounded.
    pub end: Vec<u8>,
}

/// The answer to both invalidations: `code` OK is the ack.
#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseInvalidateResp {
    pub code: u8,
    pub message: String,
}
