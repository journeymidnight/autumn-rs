//! KV key encoding/decoding for the FUSE filesystem.
//!
//! Key layout uses a single-byte type prefix + big-endian u64 fields for natural sort order.
//!
//! | Prefix | Purpose       | Key format                                         |
//! |--------|---------------|----------------------------------------------------|
//! | 0x03   | File extent   | [0x03][ino: u64 BE][logical_off: u64 BE]           |
//! | 0x04   | FS superblock | [0x04][field bytes]                                |
//! | 0x05   | Segment page  | [0x05][map_id: u64 BE][page: u32 BE]               |
//! | 0x06   | Inode meta    | [0x06][meta_hash(ino)][0x03][ino: u64 BE]          |
//! | 0x06   | First unit    | [0x06][meta_hash(ino)][0x03][ino: u64 BE][0x01]    |
//! | 0x06   | Dir entry     | [0x06][meta_hash(parent)][0x02][parent BE][name]   |
//!
//! Metadata (v5) sits behind a hash byte so it spreads over the partitions
//! cut at `[0x06][h]`: inode numbers only grow, and without it every new file
//! and every recent read landed in the last range. Inodes and directory
//! entries share the region, so a partition holding a run of hashes holds
//! both kinds.
//!
//! data is stored as **variable-length extents** keyed by their logical
//! byte offset (was fixed 256 KiB chunks keyed by chunk index). BigEndian
//! `logical_off` keeps extents naturally sorted, so a range-scan of the
//! `[0x03][ino]` prefix returns a file's extents in offset order.

const PREFIX_META: u8 = 0x06;
/// 0x01 held schema-5 inodes; a new kind byte lets the conversion tell a
/// converted inode from one still to convert without decoding it.
const META_INODE: u8 = 0x03;
const META_INODE_V5: u8 = 0x01;
const META_DIRENT: u8 = 0x02;
/// The byte after an inode key that makes it the key of the file's first unit.
const FIRST_UNIT: u8 = 0x01;
const PREFIX_EXTENT: u8 = 0x03;
const PREFIX_SUPER: u8 = 0x04;
const PREFIX_SEGMENT_PAGE: u8 = 0x05;

/// The hash byte in front of an inode's and a directory's metadata keys.
/// FROZEN: it is part of every stored metadata key, so changing it moves
/// every inode and every directory entry. Fibonacci hashing (the top byte of
/// `ino * 2^64/phi`) spreads consecutive inode numbers, which is how the
/// manager hands them out, evenly over the 256 values.
pub fn meta_hash(ino: u64) -> u8 {
    (ino.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 56) as u8
}

/// The start of the metadata region, `[0x06]`.
pub fn meta_region() -> Vec<u8> {
    vec![PREFIX_META]
}

/// The start of hash run `h` in the metadata region, `[0x06][h]`: where
/// presplit cuts it.
pub fn meta_hash_boundary(h: u8) -> Vec<u8> {
    vec![PREFIX_META, h]
}

fn meta_key(owner: u64, kind: u8, extra: usize) -> Vec<u8> {
    let mut key = Vec::with_capacity(11 + extra);
    key.extend_from_slice(&[PREFIX_META, meta_hash(owner), kind]);
    key.extend_from_slice(&owner.to_be_bytes());
    key
}

/// Encode inode metadata key: `[0x06][h(ino)][0x03][ino BE]`
pub fn inode_key(ino: u64) -> Vec<u8> {
    meta_key(ino, META_INODE, 0)
}

/// The byte after a directory's inode key that starts its intent records:
/// `[0x06][h(dir)][0x03][dir BE][0x02][batch BE]`, beside the inode (a
/// striped file's first unit takes `0x01`).
pub const INTENT_SUFFIX: u8 = 0x02;

/// Every intent record of directory `dir`.
pub fn intent_prefix(dir: u64) -> Vec<u8> {
    let mut k = inode_key(dir);
    k.push(INTENT_SUFFIX);
    k
}

/// Directory `dir`'s intent record of batch `batch`; batches sort in order.
pub fn intent_key(dir: u64, batch: u64) -> Vec<u8> {
    let mut k = intent_prefix(dir);
    k.extend_from_slice(&batch.to_be_bytes());
    k
}

/// The byte after an inode key that makes it the file's lock-lease name:
/// `[0x06][h(ino)][0x03][ino BE][0x03]`. Beside the inode, so the partition
/// issuing the write fence's lease issues this one too, and distinct from it,
/// so a lock never touches the fence's writer slot.
pub const LOCK_SUFFIX: u8 = 0x03;

/// The name of `ino`'s whole-file lock lease (`flock`).
pub fn lock_key(ino: u64) -> Vec<u8> {
    let mut key = meta_key(ino, META_INODE, 1);
    key.push(LOCK_SUFFIX);
    key
}

/// The first unit of a striped file, `[0x06][h(ino)][0x03][ino BE][0x01]`:
/// the inode key plus one byte, so it sorts right after its inode and a split
/// separates the two only when cut exactly between them. The file's other
/// units are lane keys (`extent_key_striped`).
pub fn first_unit_key(ino: u64) -> Vec<u8> {
    let mut key = meta_key(ino, META_INODE, 1);
    key.push(FIRST_UNIT);
    key
}

/// Decode inode number from an inode key (a lease event's name).
pub fn parse_inode_key(key: &[u8]) -> Option<u64> {
    if key.len() == 11 && key[0] == PREFIX_META && key[2] == META_INODE {
        let ino = u64::from_be_bytes(key[3..11].try_into().unwrap());
        (key[1] == meta_hash(ino)).then_some(ino)
    } else {
        None
    }
}

/// A schema-5 inode key, `[0x06][h(ino)][0x01][ino BE]` (`crate::convert_v7`).
pub fn inode_key_v5(ino: u64) -> Vec<u8> {
    meta_key(ino, META_INODE_V5, 0)
}

/// The inode number of a schema-5 inode key.
pub fn parse_inode_key_v5(key: &[u8]) -> Option<u64> {
    if key.len() == 11 && key[0] == PREFIX_META && key[2] == META_INODE_V5 {
        let ino = u64::from_be_bytes(key[3..11].try_into().unwrap());
        (key[1] == meta_hash(ino)).then_some(ino)
    } else {
        None
    }
}

/// Encode directory entry key: `[0x06][h(parent)][0x02][parent_ino BE][name]`
pub fn dirent_key(parent_ino: u64, name: &[u8]) -> Vec<u8> {
    let mut key = meta_key(parent_ino, META_DIRENT, name.len());
    key.extend_from_slice(name);
    key
}

/// Encode directory entry prefix for Range scan: `[0x06][h(parent)][0x02][parent_ino BE]`
pub fn dirent_prefix(parent_ino: u64) -> Vec<u8> {
    meta_key(parent_ino, META_DIRENT, 0)
}

/// Parse directory entry key → (parent_ino, name bytes).
pub fn parse_dirent_key(key: &[u8]) -> Option<(u64, &[u8])> {
    if key.len() >= 11 && key[0] == PREFIX_META && key[2] == META_DIRENT {
        let parent = u64::from_be_bytes(key[3..11].try_into().unwrap());
        (key[1] == meta_hash(parent)).then_some((parent, &key[11..]))
    } else {
        None
    }
}

/// Encode file data extent key: `[0x03][ino BE][logical_off BE]`.
///
/// `logical_off` is the byte offset in the file where this extent's data
/// begins (NOT a chunk index). The extent's value length is variable (≤
/// `MAX_EXTENT`).
pub fn extent_key(ino: u64, logical_off: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(17);
    key.push(PREFIX_EXTENT);
    key.extend_from_slice(&ino.to_be_bytes());
    key.extend_from_slice(&logical_off.to_be_bytes());
    key
}

/// Encode the extent prefix for a Range scan over a file's extents:
/// `[0x03][ino BE]`.
pub fn extent_prefix(ino: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(9);
    key.push(PREFIX_EXTENT);
    key.extend_from_slice(&ino.to_be_bytes());
    key
}

/// Parse an extent key → (ino, logical_off).
pub fn parse_extent_key(key: &[u8]) -> Option<(u64, u64)> {
    if key.len() == 17 && key[0] == PREFIX_EXTENT {
        let ino = u64::from_be_bytes(key[1..9].try_into().unwrap());
        let logical_off = u64::from_be_bytes(key[9..17].try_into().unwrap());
        Some((ino, logical_off))
    } else {
        None
    }
}

// ── lane-striped extent keys ─────────────────────────────────────────────────
// A large file's extents are spread across `lanes` partitions so a single file's
// writes/reads parallelise beyond one partition/log_stream. The lane byte sits
// HIGH (right after 0x03) so it dominates partition routing; lane boundaries
// `[0x03][lane]` are STATIC (ino-independent), so fs can be pre-split into lane
// partitions at bootstrap without knowing any ino.

/// Which lane the extent at `logical_off` lives on:
/// `(first_lane + logical_off / unit_bytes) % lanes`. `lanes` ≥ 1 and
/// `unit_bytes` ≥ 1 (`FileStripe::checked`).
pub fn stripe_lane(logical_off: u64, lanes: u8, unit_bytes: u32, first_lane: u8) -> u8 {
    let lanes = lanes as u64;
    ((logical_off / unit_bytes as u64 % lanes + first_lane as u64) % lanes) as u8
}

/// Encode a STRIPED file data extent key: `[0x03][lane][ino BE][logical_off BE]`
/// (18 B), lane from `stripe_lane`.
pub fn extent_key_striped(ino: u64, logical_off: u64, lanes: u8, unit_bytes: u32, first_lane: u8) -> Vec<u8> {
    let mut key = Vec::with_capacity(18);
    key.push(PREFIX_EXTENT);
    key.push(stripe_lane(logical_off, lanes, unit_bytes, first_lane));
    key.extend_from_slice(&ino.to_be_bytes());
    key.extend_from_slice(&logical_off.to_be_bytes());
    key
}

/// Parse a STRIPED extent key → (lane, ino, logical_off).
pub fn parse_striped_extent_key(key: &[u8]) -> Option<(u8, u64, u64)> {
    if key.len() == 18 && key[0] == PREFIX_EXTENT {
        let lane = key[1];
        let ino = u64::from_be_bytes(key[2..10].try_into().unwrap());
        let logical_off = u64::from_be_bytes(key[10..18].try_into().unwrap());
        Some((lane, ino, logical_off))
    } else {
        None
    }
}

/// A data object's extent key: `[0x03][lane][data_ino][off]` with the lane
/// rotated by `data_ino` (see `schema::Segment`). `off` is `unit`-aligned.
pub fn data_extent_key(data_ino: u64, off: u64, lanes: u8, unit: u32) -> Vec<u8> {
    let lane = ((off / unit as u64 + data_ino) % lanes as u64) as u8;
    let mut key = Vec::with_capacity(18);
    key.push(PREFIX_EXTENT);
    key.push(lane);
    key.extend_from_slice(&data_ino.to_be_bytes());
    key.extend_from_slice(&off.to_be_bytes());
    key
}

/// A segment-map page: `[0x05][map_id BE][page BE]`.
pub fn segment_page_key(map_id: u64, page: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(13);
    key.push(PREFIX_SEGMENT_PAGE);
    key.extend_from_slice(&map_id.to_be_bytes());
    key.extend_from_slice(&page.to_be_bytes());
    key
}

/// The lane-partition split boundary (RELATIVE key `[0x03][lane]`). Splitting the
/// fs partition at each of `[0x03][1]..[0x03][N]` yields N lane partitions:
/// lane 0 = `[start, [0x03][1])` (also holds legacy non-striped
/// `[0x03][ino…]` data, which sorts here), lane L = the L-th slice.
pub fn stripe_lane_boundary(lane: u8) -> Vec<u8> {
    vec![PREFIX_EXTENT, lane]
}

/// Encode superblock field key: `[0x04][field]`
pub fn super_key(field: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + field.len());
    key.push(PREFIX_SUPER);
    key.extend_from_slice(field);
    key
}

/// Well-known superblock key for the next inode counter.
pub fn next_inode_key() -> Vec<u8> {
    super_key(b"next_inode")
}

/// Well-known superblock key holding the tree's on-disk layout version
/// (`schema::SCHEMA_VERSION`, BE u64). Relative like every other key, so it lives
/// at `fs/[0x04]schema_version`.
pub fn schema_version_key() -> Vec<u8> {
    super_key(b"schema_version")
}

/// the fs-wide DECLARED stripe geometry
/// (`[0x04]stripe_geom` → rkyv `StripeLayout`).
///
/// Geometry is a policy value and this is its authoritative home. It used to
/// have none: `autumnfs` reverse-engineered the lane count from the CURRENT
/// partition split points on every large-file create. Partitions are the
/// manager's elastic placement unit — it splits, merges and rebalances them
/// autonomously — so deriving a durable per-file property from a mutable
/// placement artifact drifted silently (a merged lane boundary narrowed every
/// subsequent file with no error; a transient lookup failure degraded to
/// `lanes=1` permanently for that file).
///
/// Absent key = the default geometry (`schema::DEFAULT_STRIPE_LANES`). It
/// lives beside `[0x04]schema_version` so it is read by the same fail-loud
/// mount-time sequence, and it is a NEW key — no existing value layout changes,
/// so adopting it needs no schema bump and no reset.
pub fn stripe_geom_key() -> Vec<u8> {
    super_key(b"stripe_geom")
}

/// UNLINK-1: unlink-intent tombstone `[0x04]rmtomb/[ino BE]`. Written the
/// moment an inode becomes UNREACHABLE (its last dirent gone) and removed
/// after its extents + inode key are deleted; the mount-time sweep replays
/// any survivor so a crash mid-unlink can no longer leak the file's data
/// KVs forever. INVARIANT: a tombstone is only ever written for an
/// unreachable inode — the sweep deletes data unconditionally.
pub fn unlink_tombstone_key(ino: u64) -> Vec<u8> {
    let mut k = super_key(b"rmtomb/");
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

/// A segmented file's reclaim record: `[0x04]segc/[file_ino BE][id BE]`,
/// one per data object or paged map the file has ever created. Written
/// before the object or pages themselves, so nothing a crash leaves behind is
/// unfindable; reclaim deletes what the file's current map no longer names.
pub fn segc_key(file_ino: u64, id: u64) -> Vec<u8> {
    let mut k = segc_prefix(file_ino);
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// Marker that segmented file `ino` has garbage to reclaim:
/// `[0x04]segg/[ino BE]`. Written when a change drops data objects or a map
/// the file still has records for; the sweep reclaims under EXCLUSIVE and
/// deletes it.
pub fn segment_garbage_key(ino: u64) -> Vec<u8> {
    let mut k = segment_garbage_prefix();
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

pub fn segment_garbage_prefix() -> Vec<u8> {
    super_key(b"segg/")
}

pub fn parse_segment_garbage_key(key: &[u8]) -> Option<u64> {
    let p = segment_garbage_prefix();
    (key.len() == p.len() + 8 && key.starts_with(&p))
        .then(|| u64::from_be_bytes(key[p.len()..].try_into().unwrap()))
}

/// All reclaim records of one file.
pub fn segc_prefix(file_ino: u64) -> Vec<u8> {
    let mut k = super_key(b"segc/");
    k.extend_from_slice(&file_ino.to_be_bytes());
    k
}

/// Every file's reclaim records.
pub fn segc_all_prefix() -> Vec<u8> {
    super_key(b"segc/")
}

/// `(file_ino, id)` of a reclaim record key.
pub fn parse_segc_key(key: &[u8]) -> Option<(u64, u64)> {
    let p = segc_all_prefix();
    if key.len() == p.len() + 16 && key.starts_with(&p) {
        let f = u64::from_be_bytes(key[p.len()..p.len() + 8].try_into().unwrap());
        let id = u64::from_be_bytes(key[p.len() + 8..].try_into().unwrap());
        Some((f, id))
    } else {
        None
    }
}

/// A publishing session: `[0x04]sess/[session_ino BE]`. Its owner holds a
/// WRITE lease on `session_ino`; the record is how a sweeper finds sessions
/// whose owner died.
pub fn session_key(session: u64) -> Vec<u8> {
    let mut k = super_key(b"sess/");
    k.extend_from_slice(&session.to_be_bytes());
    k
}

pub fn session_prefix() -> Vec<u8> {
    super_key(b"sess/")
}

pub fn parse_session_key(key: &[u8]) -> Option<u64> {
    let p = session_prefix();
    (key.len() == p.len() + 8 && key.starts_with(&p))
        .then(|| u64::from_be_bytes(key[p.len()..].try_into().unwrap()))
}

/// An operation a session has in progress: `[0x04]pend/[session BE][obj BE]`.
/// Written before the operation writes anything, deleted once it is done or
/// undone; a dead session's records say what to finish or roll back.
pub fn pending_key(session: u64, obj: u64) -> Vec<u8> {
    let mut k = pending_prefix(session);
    k.extend_from_slice(&obj.to_be_bytes());
    k
}

pub fn pending_prefix(session: u64) -> Vec<u8> {
    let mut k = super_key(b"pend/");
    k.extend_from_slice(&session.to_be_bytes());
    k
}

/// `(session, obj)` of a pending-operation key.
pub fn parse_pending_key(key: &[u8]) -> Option<(u64, u64)> {
    let p = super_key(b"pend/");
    if key.len() == p.len() + 16 && key.starts_with(&p) {
        let s = u64::from_be_bytes(key[p.len()..p.len() + 8].try_into().unwrap());
        let obj = u64::from_be_bytes(key[p.len() + 8..].try_into().unwrap());
        Some((s, obj))
    } else {
        None
    }
}

/// The inode bytes a session read just before counting down a link of `ino`
/// it retires: `[0x04]rbase/[session BE][ino BE]`. The count and the retire
/// record cannot change in one write; with this, recovery can tell whether
/// the count-down landed (the inode reads as these bytes less one link).
pub fn retire_base_key(session: u64, ino: u64) -> Vec<u8> {
    let mut k = retire_base_prefix(session);
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

pub fn retire_base_prefix(session: u64) -> Vec<u8> {
    let mut k = super_key(b"rbase/");
    k.extend_from_slice(&session.to_be_bytes());
    k
}

/// A multipart upload: `[0x04]mpu/[id BE]` → `schema::UploadRecord`.
pub fn upload_key(id: u64) -> Vec<u8> {
    let mut k = upload_prefix();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// Every upload.
pub fn upload_prefix() -> Vec<u8> {
    super_key(b"mpu/")
}

pub fn parse_upload_key(key: &[u8]) -> Option<u64> {
    let p = upload_prefix();
    (key.len() == p.len() + 8 && key.starts_with(&p))
        .then(|| u64::from_be_bytes(key[p.len()..].try_into().unwrap()))
}

/// One part of an upload: `[0x04]mpp/[id BE][part BE]` → `schema::PartRecord`.
pub fn upload_part_key(id: u64, part: u32) -> Vec<u8> {
    let mut k = upload_part_prefix(id);
    k.extend_from_slice(&part.to_be_bytes());
    k
}

pub fn upload_part_prefix(id: u64) -> Vec<u8> {
    let mut k = super_key(b"mpp/");
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// Every data object an upload ever created, superseded retries included:
/// `[0x04]mpa/[id BE][session BE][data_ino BE]` → `schema::SegcRecord`.
/// Written before the object (and rewritten as it grows), so a terminal
/// upload's cleanup finds everything. The session is in the key so cleanup
/// can ask whether that session still has the object in flight.
pub fn upload_alloc_key(id: u64, session: u64, data_ino: u64) -> Vec<u8> {
    let mut k = upload_alloc_prefix(id);
    k.extend_from_slice(&session.to_be_bytes());
    k.extend_from_slice(&data_ino.to_be_bytes());
    k
}

pub fn upload_alloc_prefix(id: u64) -> Vec<u8> {
    let mut k = super_key(b"mpa/");
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// `(session, data_ino)` of an allocation key.
pub fn parse_upload_alloc_key(key: &[u8]) -> Option<(u64, u64)> {
    let p = super_key(b"mpa/");
    if key.len() == p.len() + 24 && key.starts_with(&p) {
        let s = u64::from_be_bytes(key[p.len() + 8..p.len() + 16].try_into().unwrap());
        let d = u64::from_be_bytes(key[p.len() + 16..].try_into().unwrap());
        Some((s, d))
    } else {
        None
    }
}

/// What a Complete answered, kept for a while after its upload record is
/// gone: `[0x04]mpc/[id BE]` → `schema::CompletedUpload`.
pub fn completed_upload_key(id: u64) -> Vec<u8> {
    let mut k = super_key(b"mpc/");
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// When a completed-upload record expires: `[0x04]mpx/[deadline secs BE][id
/// BE]` → empty. Ordered by deadline, so expiring is a scan of what is due.
pub fn completed_expiry_key(deadline_secs: u64, id: u64) -> Vec<u8> {
    let mut k = completed_expiry_prefix();
    k.extend_from_slice(&deadline_secs.to_be_bytes());
    k.extend_from_slice(&id.to_be_bytes());
    k
}

pub fn completed_expiry_prefix() -> Vec<u8> {
    super_key(b"mpx/")
}

/// `(deadline_secs, id)` of an expiry key.
pub fn parse_completed_expiry_key(key: &[u8]) -> Option<(u64, u64)> {
    let p = completed_expiry_prefix();
    if key.len() == p.len() + 16 && key.starts_with(&p) {
        let t = u64::from_be_bytes(key[p.len()..p.len() + 8].try_into().unwrap());
        let id = u64::from_be_bytes(key[p.len() + 8..].try_into().unwrap());
        Some((t, id))
    } else {
        None
    }
}

pub fn unlink_tombstone_prefix() -> Vec<u8> {
    super_key(b"rmtomb/")
}

pub fn parse_unlink_tombstone(key: &[u8]) -> Option<u64> {
    let p = unlink_tombstone_prefix();
    if key.len() == p.len() + 8 && key.starts_with(&p) {
        Some(u64::from_be_bytes(key[p.len()..].try_into().unwrap()))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unlink_tombstone_roundtrip() {
        let k = unlink_tombstone_key(0xDEAD_BEEF);
        assert!(k.starts_with(&unlink_tombstone_prefix()));
        assert_eq!(parse_unlink_tombstone(&k), Some(0xDEAD_BEEF));
        // wrong length / prefix
        assert_eq!(parse_unlink_tombstone(&unlink_tombstone_prefix()), None);
        assert_eq!(parse_unlink_tombstone(&next_inode_key()), None);
        // must not collide with other super keys under prefix scan
        assert!(!next_inode_key().starts_with(&unlink_tombstone_prefix()));
    }

    #[test]
    fn the_metadata_hash_is_frozen() {
        // Stored in every metadata key: a change here moves them all.
        assert_eq!([meta_hash(1), meta_hash(2), meta_hash(1000)], [0x9e, 0x3c, 0x08]);
    }

    #[test]
    fn metadata_spreads_evenly_over_hash_runs() {
        // Inode numbers are taken in batches of 1000 from a counter; 8 runs
        // of 32 hashes each get about an eighth.
        for start in [1u64, 1_000_000, 1 << 40] {
            let mut runs = [0usize; 8];
            for ino in start..start + 8000 {
                runs[meta_hash(ino) as usize / 32] += 1;
            }
            assert!(runs.iter().all(|&n| (900..=1100).contains(&n)), "start {start}: {runs:?}");
        }
    }

    #[test]
    fn dirent_keys_roundtrip_under_their_prefix() {
        let key = dirent_key(7, b"name");
        assert_eq!(parse_dirent_key(&key), Some((7, &b"name"[..])));
        assert!(key.starts_with(&dirent_prefix(7)));
        assert!(!dirent_key(8, b"name").starts_with(&dirent_prefix(7)));
        assert_eq!(parse_dirent_key(&inode_key(7)), None);
        assert_eq!(parse_inode_key(&dirent_prefix(7)), None);
        assert!(key.starts_with(&meta_region()) && inode_key(7).starts_with(&meta_hash_boundary(meta_hash(7))));
    }

    #[test]
    fn inode_key_roundtrip() {
        let key = inode_key(42);
        assert_eq!(parse_inode_key(&key), Some(42));
    }

    #[test]
    fn super_keys_are_distinct() {
        // Both are superblock keys but must not collide with each other or the
        // rmtomb prefix (all live under 0x04).
        let ni = next_inode_key();
        let sv = schema_version_key();
        assert_ne!(ni, sv);
        assert!(sv.starts_with(&[PREFIX_SUPER]));
        assert!(!sv.starts_with(&unlink_tombstone_prefix()));
        assert_eq!(parse_unlink_tombstone(&sv), None);
    }

    #[test]
    fn multipart_keys_roundtrip_and_stay_apart() {
        assert_eq!(parse_pending_key(&pending_key(7, 9)), Some((7, 9)));
        assert_eq!(parse_upload_key(&upload_key(0xABCD)), Some(0xABCD));
        let a = upload_alloc_key(5, 6, 7);
        assert!(a.starts_with(&upload_alloc_prefix(5)));
        assert_eq!(parse_upload_alloc_key(&a), Some((6, 7)));
        let x = completed_expiry_key(1000, 9);
        assert_eq!(parse_completed_expiry_key(&x), Some((1000, 9)));
        assert!(completed_expiry_key(999, u64::MAX) < x, "ordered by deadline first");
        assert!(completed_upload_key(9) != upload_key(9));
        // One upload's prefixes never cover another's records.
        assert!(!upload_part_key(5, 1).starts_with(&upload_part_prefix(6)));
        assert!(!upload_alloc_key(50, 1, 1).starts_with(&upload_alloc_prefix(5)));
        // The upload scan sees only upload records.
        for k in [upload_part_key(5, 1), a, pending_key(5, 5), session_key(5)] {
            assert!(!k.starts_with(&upload_prefix()));
            assert_eq!(parse_upload_key(&k), None);
        }
    }

    #[test]
    fn dirent_key_roundtrip() {
        let key = dirent_key(1, b"hello.txt");
        let (parent, name) = parse_dirent_key(&key).unwrap();
        assert_eq!(parent, 1);
        assert_eq!(name, b"hello.txt");
    }

    #[test]
    fn extent_key_roundtrip() {
        // logical_off, not a chunk index
        let key = extent_key(100, 8 * 1024 * 1024);
        let (ino, off) = parse_extent_key(&key).unwrap();
        assert_eq!(ino, 100);
        assert_eq!(off, 8 * 1024 * 1024);
    }

    #[test]
    fn striped_extent_offsets_bounded_and_correct() {
        use crate::schema::{striped_extent_offsets, MAX_EXTENT};
        let u = MAX_EXTENT as u64;
        let uu = MAX_EXTENT as u32;
        assert_eq!(striped_extent_offsets(0, uu).unwrap(), Vec::<u64>::new());
        assert_eq!(striped_extent_offsets(1, uu).unwrap(), vec![0]); // 1 byte → 1 extent
        assert_eq!(striped_extent_offsets(u, uu).unwrap(), vec![0]); // exactly one full extent
        assert_eq!(striped_extent_offsets(u + 1, uu).unwrap(), vec![0, u]); // spills to 2nd
        assert_eq!(striped_extent_offsets(3 * u, uu).unwrap(), vec![0, u, 2 * u]);
        // A corrupt near-u64::MAX size errors instead of wrapping / OOMing.
        assert!(striped_extent_offsets(u64::MAX, uu).is_err());
        // A corrupt stamp must error, not divide by zero.
        assert!(striped_extent_offsets(1024, 0).is_err());
    }

    #[test]
    fn stripe_geom_key_is_a_superblock_key_below_every_lane() {
        use crate::schema::MAX_EXTENT;
        let k = stripe_geom_key();
        assert_eq!(k[0], PREFIX_SUPER);
        // It must NOT collide with the other superblock fields.
        assert_ne!(k, schema_version_key());
        assert_ne!(k, next_inode_key());
        assert!(!k.starts_with(&unlink_tombstone_prefix()));
        // Superblock (0x04) sorts ABOVE every extent key (0x03), so declaring
        // geometry never lands inside a lane partition — it stays with the rest
        // of the metadata and is reachable no matter how fs is presplit.
        assert!(k > extent_key_striped(u64::MAX, 0, 255, MAX_EXTENT as u32, 254));
    }

    #[test]
    fn stripe_geom_codec_round_trips_and_rejects_corruption() {
        use crate::schema::{decode_stripe_geom, encode_stripe_geom, StripeLayout};
        let g = StripeLayout { lanes: 6, unit_bytes: 8 << 20 };
        assert_eq!(decode_stripe_geom(&encode_stripe_geom(&g)).unwrap(), g);
        // An absent key is the caller's `Ok(None)`; an EMPTY value is corruption.
        assert!(decode_stripe_geom(&[]).is_err());
        assert!(decode_stripe_geom(b"not rkyv at all").is_err());
        // A zero in either field would divide by zero in `stripe_lane` /
        // `striped_extent_offsets`, so the decoder rejects it up front rather
        // than letting it reach the key builder.
        for bad in [
            StripeLayout { lanes: 0, unit_bytes: 8 << 20 },
            StripeLayout { lanes: 6, unit_bytes: 0 },
        ] {
            assert!(
                decode_stripe_geom(&encode_stripe_geom(&bad)).is_err(),
                "decoder accepted {bad:?}"
            );
        }
    }

    #[test]
    fn striped_offsets_follow_the_stamp_not_the_constant() {
        // THE regression this parameterisation exists for: a file written when
        // the extent cap was 8 MiB must keep enumerating on 8 MiB even after
        // MAX_EXTENT is retuned. Before the fix the stride came from the
        // constant, so a shrink made every striped file enumerate offsets that
        // do not match its written keys — and a missing extent reads as ZEROS
        // (sparse-file semantics), so the file silently came back half zero-filled.
        use crate::schema::striped_extent_offsets;
        const EIGHT_M: u32 = 8 * 1024 * 1024;
        const FOUR_M: u32 = 4 * 1024 * 1024;
        let size = 24 * 1024 * 1024u64; // 3 extents at 8 MiB, 6 at 4 MiB
        assert_eq!(
            striped_extent_offsets(size, EIGHT_M).unwrap(),
            vec![0, 8 << 20, 16 << 20],
            "an 8 MiB-stamped file must enumerate on 8 MiB whatever MAX_EXTENT is today"
        );
        assert_eq!(
            striped_extent_offsets(size, FOUR_M).unwrap().len(),
            6,
            "a 4 MiB-stamped file enumerates on 4 MiB"
        );
        // The two stampings genuinely disagree — which is exactly why reading the
        // stride from a global constant could not have been correct for both.
        assert_ne!(
            striped_extent_offsets(size, EIGHT_M).unwrap(),
            striped_extent_offsets(size, FOUR_M).unwrap()
        );
    }

    #[test]
    fn striped_extent_keys_round_trip_and_route_by_lane() {
        // 4 lanes, unit = 8 MiB, first lane 3 → extent e lands on lane (3+e)%4.
        let (lanes, unit) = (4u8, 8 * 1024 * 1024u32);
        for e in 0..12u64 {
            let off = e * unit as u64;
            let k = extent_key_striped(100, off, lanes, unit, 3);
            assert_eq!(k.len(), 18);
            let (lane, ino, o) = parse_striped_extent_key(&k).unwrap();
            assert_eq!((lane, ino, o), (((3 + e) % 4) as u8, 100, off));
            // The lane byte sits at position 1 (right after 0x03) so it dominates
            // routing: the key falls in `[[0x03][lane], [0x03][lane+1])`.
            assert!(k.as_slice() >= stripe_lane_boundary(lane).as_slice());
            assert!(k.as_slice() < stripe_lane_boundary(lane + 1).as_slice());
        }
        // First lane 0 is the layout files striped by schema 5 have.
        assert_eq!(stripe_lane(5 * unit as u64, lanes, unit, 0), 1);
        // No overflow at the top of the offset range.
        assert_eq!(stripe_lane(u64::MAX, 255, 1, 254), ((u64::MAX % 255 + 254) % 255) as u8);
        // A non-striped (17 B) key never parses as striped and vice-versa.
        assert!(parse_striped_extent_key(&extent_key(100, 0)).is_none());
        assert!(parse_extent_key(&extent_key_striped(100, 0, 4, 4096, 0)).is_none());
    }

    #[test]
    fn a_file_s_first_unit_sits_beside_its_inode_and_the_rest_on_lanes() {
        use crate::schema::{FileStripe, StripeLayout};
        let declared = StripeLayout { lanes: 24, unit_bytes: 8 << 20 };
        let mut hashes = std::collections::BTreeSet::new();
        for ino in 1000..1000 + 24 * 10 {
            let s = FileStripe::for_new_file(&declared, ino);
            let k = s.key(ino, 0);
            assert_eq!(k, first_unit_key(ino));
            assert_eq!(k[..11], inode_key(ino)[..], "the inode key is its prefix");
            assert_eq!(parse_inode_key(&k), None, "not read as an inode");
            hashes.insert(k[1]);
            // Unit 1 and on are lane keys, from the file's first lane.
            let k1 = s.key(ino, 8 << 20);
            assert_eq!(parse_striped_extent_key(&k1), Some((((ino + 1) % 24) as u8, ino, 8 << 20)));
        }
        assert!(hashes.len() > 100, "one-unit files spread by their inode's hash: {}", hashes.len());
        assert!(inode_key(7) < first_unit_key(7), "it sorts right after its inode");
    }

    #[test]
    fn schema_5_inode_keys_are_their_own_kind() {
        assert_ne!(inode_key_v5(7), inode_key(7));
        assert_eq!(parse_inode_key_v5(&inode_key_v5(7)), Some(7));
        assert_eq!(parse_inode_key_v5(&inode_key(7)), None);
        assert_eq!(parse_inode_key(&inode_key_v5(7)), None);
        assert!(inode_key_v5(7).starts_with(&meta_hash_boundary(meta_hash(7))));
    }

    #[test]
    fn extent_prefix_is_key_floor() {
        let pre = extent_prefix(100);
        let k0 = extent_key(100, 0);
        let k1 = extent_key(100, 1);
        assert!(pre.as_slice() <= k0.as_slice());
        assert!(k0 < k1, "extents sort by logical offset");
        // prefix bytes match the key's first 9 bytes
        assert_eq!(&k0[..9], pre.as_slice());
    }

    #[test]
    fn a_directory_s_entries_sort_by_name() {
        // Directories themselves are spread by hash, not in parent order.
        let (k1, k2) = (dirent_key(1, b"aaa"), dirent_key(1, b"bbb"));
        assert!(k1 < k2, "same parent, name a < b");
        assert!(dirent_key(1, b"zzz") < dirent_key(1, b"zzzz"));
    }

    #[test]
    fn extent_keys_sort_by_ino_then_offset() {
        let k1 = extent_key(10, 0);
        let k2 = extent_key(10, 8 * 1024 * 1024);
        let k3 = extent_key(11, 0);
        assert!(k1 < k2);
        assert!(k2 < k3);
    }

    #[test]
    fn type_prefixes_isolate_namespaces() {
        let ik = inode_key(1);
        let dk = dirent_key(1, b"x");
        let ck = extent_key(1, 0);
        let sk = next_inode_key();
        assert!(dk < ik, "same hash: dirent kind 0x02 < inode kind 0x03");
        assert!(ck < sk, "chunk prefix 0x03 < super prefix 0x04");
        assert!(sk < ik && sk < dk, "super prefix 0x04 < metadata region 0x06");
    }
}
