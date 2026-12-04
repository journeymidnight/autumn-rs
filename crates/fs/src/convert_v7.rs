//! Schema 5 (0.4.x) → 7, run once by `autumn-convert fs-v7` with every fs
//! client stopped (mounts, S3 gateways, `autumn.Fs` users). Schema 6 was only
//! written by unreleased builds and does not convert.
//!
//! An inode moves from `[0x06][h][0x01][ino]` to `[0x06][h][0x03][ino]` and its
//! stripe becomes a `FileStripe` with `first_lane` 0, the lane layout its
//! extents were written with. A striped file's first unit moves from its lane
//! key `[0x03][0][ino][0]` to `key::first_unit_key`, beside the inode; its
//! other units stay. The key kind says which form an inode is in, and per
//! inode the first unit moves before the inode does, so the schema-5 inode key
//! the run pages over is the last thing deleted: a run that stops anywhere is
//! run again. The run first stamps `CONVERTING`, which no build mounts, and
//! stamps 7 last, once no old key is left.

use anyhow::{anyhow, bail, Context, Result};
use autumn_client::{ClusterClient, WriteOptions};
use bytes::Bytes;
use futures::stream::{self, StreamExt};
use rkyv::{Archive, Deserialize, Serialize};

use crate::key;
use crate::schema::{self, FileStripe, InodeMeta, SegmentMap, StripeLayout};

/// The schema-5 inode, field for field.
#[derive(Archive, Serialize, Deserialize, Clone, Debug)]
pub struct InodeMetaV5 {
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub nlink: u32,
    pub atime_secs: i64,
    pub atime_nsecs: u32,
    pub mtime_secs: i64,
    pub mtime_nsecs: u32,
    pub ctime_secs: i64,
    pub ctime_nsecs: u32,
    pub inline_data: Option<Vec<u8>>,
    pub symlink_target: Option<Vec<u8>>,
    pub stripe: Option<StripeLayout>,
    pub generation: u64,
    pub segments: Option<SegmentMap>,
}

impl InodeMetaV5 {
    fn into_v7(self) -> InodeMeta {
        InodeMeta {
            mode: self.mode,
            uid: self.uid,
            gid: self.gid,
            size: self.size,
            nlink: self.nlink,
            atime_secs: self.atime_secs,
            atime_nsecs: self.atime_nsecs,
            mtime_secs: self.mtime_secs,
            mtime_nsecs: self.mtime_nsecs,
            ctime_secs: self.ctime_secs,
            ctime_nsecs: self.ctime_nsecs,
            inline_data: self.inline_data,
            symlink_target: self.symlink_target,
            stripe: self.stripe.map(|s| FileStripe {
                lanes: s.lanes,
                unit_bytes: s.unit_bytes,
                first_lane: 0,
                reach: 0,
            }),
            generation: self.generation,
            segments: self.segments,
        }
    }
}

fn decode_v5(v5: &[u8]) -> Result<InodeMetaV5, String> {
    if v5.is_empty() {
        return Err("empty inode".to_string());
    }
    autumn_rpc::partition_rpc::rkyv_decode(v5).map_err(|e| format!("{e:?}"))
}

/// A schema-5 inode value as schema 7 stores it.
pub fn convert_value(v5: &[u8]) -> Result<Vec<u8>, String> {
    Ok(schema::encode_inode_meta(&decode_v5(v5)?.into_v7()))
}

/// What a run found.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Report {
    /// The stamp before the run.
    pub stamp: Option<u64>,
    /// Inodes converted (or, dry, still to convert).
    pub inodes: u64,
    /// First units moved beside their inode. Dry: striped files with data, an
    /// upper bound (a sparse file's first unit may be absent).
    pub first_units: u64,
    /// Bytes moved. Dry: the sum of `min(size, unit)` over those files, an
    /// upper bound (a sparse file may hold less).
    pub first_unit_bytes: u64,
    /// The tree's inode counter after the run (dry: what it would be), when
    /// the manager's counter was given.
    pub inode_counter: Option<u64>,
}

/// Inodes read per page.
const PAGE: u32 = 1024;

/// A key as the operator deletes it by hand: hex, relative to `fs/`.
fn hex(key: &[u8]) -> String {
    key.iter().map(|b| format!("{b:02x}")).collect()
}

fn two_inodes(ino: u64) -> anyhow::Error {
    anyhow!(
        "inode {ino} has a schema-7 inode (key {}) and a different schema-5 one (key {}), written by an \
         old-build client after the conversion; one of the two must be deleted by hand",
        hex(&key::inode_key(ino)),
        hex(&key::inode_key_v5(ino))
    )
}

/// First units moved at once in one hash run; each holds up to a unit (8 MiB)
/// twice while it moves, so a run holds up to `--parallel` x 8 x 16 MiB.
const MOVES_IN_FLIGHT: usize = 8;

/// The stamp while a conversion runs: no build mounts it.
pub const CONVERTING: u64 = (5 << 32) | 7;

async fn stamp_version(client: &ClusterClient, v: u64) -> Result<()> {
    client
        .put(&key::schema_version_key(), v.to_be_bytes().to_vec(), WriteOptions::default())
        .await
        .map_err(|e| anyhow!("stamp schema_version {v}: {e}"))
}

/// Raise the tree's inode counter (`[0x04]next_inode`) to `next`, the
/// manager's counter in 0.4.x (etcd `autumn-rs/fs/next_inode`, the next number
/// it would grant): 0.4.x took every inode number there and kept this key only
/// as a lagging hint. The value it ends at (unchanged when already at or past
/// `next`).
pub async fn raise_inode_counter(client: &ClusterClient, next: u64, dry_run: bool) -> Result<u64> {
    let k = key::next_inode_key();
    loop {
        let cur = client.get(&k).await.map_err(|e| anyhow!("read the inode counter: {e}"))?;
        let have = match &cur {
            None => 0,
            Some(v) => u64::from_be_bytes(
                v.as_slice().try_into().map_err(|_| anyhow!("the inode counter holds {} bytes, want 8", v.len()))?,
            ),
        };
        if have >= next || dry_run {
            return Ok(have.max(next));
        }
        let value = Bytes::copy_from_slice(&next.to_be_bytes());
        match client.compare_put(&k, cur.as_deref(), Some(value), WriteOptions::default()).await {
            Ok(true) => return Ok(next),
            Ok(false) => continue,
            Err(e) => bail!("raise the inode counter to {next}: {e}"),
        }
    }
}

/// Convert the tree `client` is scoped to (`fs`). `parallel` hash runs at once.
/// Dry: decode every old inode, write nothing. On a converted tree it still
/// looks for schema-5 inodes (a client of the old build that kept running
/// writes them) and converts them. `inode_counter`: the manager's 0.4.x inode
/// counter, raised into the tree before schema 7 is stamped (no 0.5 client
/// takes inode numbers before that).
pub async fn convert(client: &ClusterClient, parallel: usize, dry_run: bool, inode_counter: Option<u64>) -> Result<Report> {
    let stamp = match client.get(&key::schema_version_key()).await.map_err(|e| anyhow!("read schema_version: {e}"))? {
        None => None,
        Some(v) => Some(u64::from_be_bytes(
            v.as_slice().try_into().map_err(|_| anyhow!("schema_version holds {} bytes, want 8", v.len()))?,
        )),
    };
    match stamp {
        Some(5) | Some(CONVERTING) => {}
        Some(s) if s == schema::SCHEMA_VERSION => {}
        None => bail!("no schema_version: not an fs tree, or one never mounted"),
        Some(6) => bail!("schema version 6 was written only by unreleased builds and does not convert"),
        Some(s) => bail!("schema version {s}: only 5 converts to {}", schema::SCHEMA_VERSION),
    }
    // An S3 retire in progress keeps a schema-5 copy of an inode under
    // `[0x04]rbase/`, which its recovery decodes; it is not converted.
    let rbase = key::super_key(b"rbase/");
    // At stamp 7 its records are schema-7 bytes, written by the new build.
    let left = client.range(&rbase, &rbase, 1).await.map_err(|e| anyhow!("range rbase/: {e}"))?;
    if stamp != Some(schema::SCHEMA_VERSION) && !left.entries.is_empty() {
        bail!(
            "an S3 gateway left a retire unfinished ([0x04]rbase/ is not empty): run a schema-5 \
             autumn-s3 until its sweep recovers the dead sessions, then convert"
        );
    }
    // From here on neither build mounts the tree: a client started during the
    // run cannot write a schema-5 inode behind it.
    if !dry_run && stamp == Some(5) {
        stamp_version(client, CONVERTING).await?;
    }
    let runs: Vec<Result<Report>> = stream::iter(0..=255u8)
        .map(|h| convert_run(client, h, dry_run, stamp != Some(schema::SCHEMA_VERSION)))
        .buffer_unordered(parallel.max(1))
        .collect()
        .await;
    let mut report = Report { stamp, ..Report::default() };
    if let Some(next) = inode_counter {
        report.inode_counter = Some(raise_inode_counter(client, next, dry_run).await?);
    }
    for r in runs {
        let r = r?;
        report.inodes += r.inodes;
        report.first_units += r.first_units;
        report.first_unit_bytes += r.first_unit_bytes;
    }
    if !dry_run && stamp != Some(schema::SCHEMA_VERSION) {
        stamp_version(client, schema::SCHEMA_VERSION).await?;
    }
    Ok(report)
}

/// Move a schema-5 striped file's first unit from its lane key to its place
/// beside the inode; the bytes moved, `None` when the lane key holds nothing.
/// The lane key is deleted only once the new key holds the same bytes, so a
/// run stopped between the two is finished by the next one. The plain delete
/// relies on the clients being stopped: a compare-and-delete cannot carry a
/// unit-sized expected value. `old_is_current` as in `convert_run`: before
/// stamp 7 the lane key is the data and overwrites the new key.
async fn move_first_unit(client: &ClusterClient, ino: u64, s: &StripeLayout, old_is_current: bool) -> Result<Option<u64>> {
    let old_key = key::extent_key_striped(ino, 0, s.lanes, s.unit_bytes, 0);
    let new_key = key::first_unit_key(ino);
    let Some(old) = client.get(&old_key).await.map_err(|e| anyhow!("read inode {ino}'s first unit: {e}"))? else {
        return Ok(None);
    };
    let old = Bytes::from(old);
    if old_is_current {
        client.put(&new_key, old.clone(), WriteOptions::default()).await.map_err(|e| anyhow!("move inode {ino}'s first unit: {e}"))?;
    } else {
        match client.compare_put(&new_key, None, Some(old.clone()), WriteOptions::default()).await {
            Ok(true) => {}
            Ok(false) | Err(autumn_client::AutumnError::OutcomeUnknown(_)) => {
                match client.get(&new_key).await.map_err(|e| anyhow!("read inode {ino}'s moved first unit: {e}"))? {
                    Some(now) if now.as_slice() == old.as_ref() => {}
                    None => bail!("inode {ino}: the copy of its first unit has an unknown outcome; run again"),
                    Some(_) => bail!(
                        "inode {ino}: its first unit differs at its schema-5 lane key {} and beside the inode at \
                         {}: a schema-5 client wrote after the conversion; keep the current one, delete the \
                         other by hand",
                        hex(&old_key),
                        hex(&new_key)
                    ),
                }
            }
            Err(e) => bail!("move inode {ino}'s first unit: {e}"),
        }
    }
    client.delete(&old_key, WriteOptions::default()).await.map_err(|e| anyhow!("delete inode {ino}'s old first unit: {e}"))?;
    Ok(Some(old.len() as u64))
}

/// One hash run `[0x06][h][0x01]`. Converting deletes what it read, so each
/// page starts from the run's first key until none is left; a key not deleted
/// (it changed, or the delete's outcome is unknown) is converted again.
///
/// `old_is_current`: before stamp 7 no schema-7 client mounts, so the old key
/// is the inode and a new key that differs is an earlier conversion of an older
/// read: it is overwritten. At stamp 7 schema-7 clients may be writing the new
/// key, so it is only created; one that differs stops the run.
async fn convert_run(client: &ClusterClient, h: u8, dry_run: bool, old_is_current: bool) -> Result<Report> {
    let mut prefix = key::meta_hash_boundary(h);
    prefix.push(0x01);
    let mut start = prefix.clone();
    let mut n = Report::default();
    loop {
        let page = client.range(&prefix, &start, PAGE).await.map_err(|e| anyhow!("range hash {h}: {e}"))?;
        let mut olds = Vec::new();
        for e in &page.entries {
            match key::parse_inode_key_v5(&e.key) {
                Some(ino) => olds.push((ino, e.key.clone())),
                None => bail!("hash {h}: key {:02x?} is in the schema-5 inode range but is not an inode key", e.key),
            }
        }
        if olds.is_empty() {
            return Ok(n);
        }
        let keys: Vec<&[u8]> = olds.iter().map(|(_, k)| k.as_slice()).collect();
        let mut news: Vec<(Vec<u8>, Bytes)> = Vec::with_capacity(olds.len());
        let mut read: Vec<Vec<u8>> = Vec::with_capacity(olds.len());
        let mut striped: Vec<(u64, StripeLayout)> = Vec::new();
        for ((ino, _), v) in olds.iter().zip(client.get_many(&keys).await) {
            let v = v.map_err(|e| anyhow!("read inode {ino}: {e}"))?.with_context(|| format!("inode {ino} vanished"))?;
            let old = decode_v5(&v).map_err(|e| anyhow!("inode {ino}: {e}"))?;
            if let Some(s) = &old.stripe {
                s.checked().map_err(|e| anyhow!("inode {ino} (key {}): {e}", hex(&key::inode_key_v5(*ino))))?;
                if dry_run && old.size > 0 {
                    n.first_units += 1;
                    n.first_unit_bytes += old.size.min(s.unit_bytes as u64);
                }
                striped.push((*ino, s.clone()));
            }
            news.push((key::inode_key(*ino), Bytes::from(schema::encode_inode_meta(&old.into_v7()))));
            read.push(v);
        }
        n.inodes += olds.len() as u64;
        if dry_run {
            match (page.has_more, page.entries.last()) {
                (true, Some(last)) => start = crate::dir::name_successor(&last.key),
                _ => return Ok(n),
            }
            continue;
        }
        // At stamp 7 an inode that will not convert (a different schema-7 one
        // exists) stops the run before its first unit moves.
        if !old_is_current {
            let new_keys: Vec<&[u8]> = news.iter().map(|(k, _)| k.as_slice()).collect();
            for ((now, (_, v)), (ino, _)) in client.get_many(&new_keys).await.into_iter().zip(&news).zip(&olds) {
                match now.map_err(|e| anyhow!("read inode {ino}: {e}"))? {
                    Some(now) if now.as_slice() != v.as_ref() => return Err(two_inodes(*ino)),
                    _ => {}
                }
            }
        }
        // First units before the inodes: the schema-5 inode key is what a
        // rerun finds, so it must outlive the move.
        let moved: Vec<Result<Option<u64>>> = stream::iter(striped.iter().map(|(ino, s)| move_first_unit(client, *ino, s, old_is_current)))
            .buffer_unordered(MOVES_IN_FLIGHT)
            .collect()
            .await;
        for m in moved {
            if let Some(bytes) = m? {
                n.first_units += 1;
                n.first_unit_bytes += bytes;
            }
        }
        if old_is_current {
            let items: Vec<(&[u8], Bytes)> = news.iter().map(|(k, v)| (k.as_slice(), v.clone())).collect();
            for (r, (ino, _)) in client.put_many(&items, WriteOptions::default()).await.into_iter().zip(&olds) {
                r.map_err(|e| anyhow!("put inode {ino}: {e}"))?;
            }
        } else {
            // Same bytes: this run's own earlier put.
            let puts = futures::future::join_all(
                news.iter().map(|(k, v)| client.compare_put(k, None, Some(v.clone()), WriteOptions::default())),
            )
            .await;
            for ((r, (ino, _)), (k, v)) in puts.into_iter().zip(&olds).zip(&news) {
                match r {
                    Ok(true) => {}
                    Ok(false) | Err(autumn_client::AutumnError::OutcomeUnknown(_)) => {
                        match client.get(k).await.map_err(|e| anyhow!("read inode {ino}: {e}"))? {
                            Some(now) if now.as_slice() == v.as_ref() => {}
                            None => bail!("inode {ino}: the put of its schema-7 key has an unknown outcome; run again"),
                            Some(_) => return Err(two_inodes(*ino)),
                        }
                    }
                    Err(e) => bail!("put inode {ino}: {e}"),
                }
            }
        }
        // Each old key goes only if it still holds what was converted; one
        // that does not is left for the next page, which converts it again.
        let dels = futures::future::join_all(
            olds.iter().zip(&read).map(|((_, k), v)| client.compare_put(k, Some(v), None, WriteOptions::default())),
        )
        .await;
        for (r, (ino, _)) in dels.into_iter().zip(&olds) {
            match r {
                Ok(_) | Err(autumn_client::AutumnError::OutcomeUnknown(_)) => {}
                Err(e) => bail!("delete schema-5 inode {ino}: {e}"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v5(stripe: Option<StripeLayout>) -> InodeMetaV5 {
        InodeMetaV5 {
            mode: 0o100644,
            uid: 1,
            gid: 2,
            size: 3 << 23,
            nlink: 1,
            atime_secs: 4,
            atime_nsecs: 5,
            mtime_secs: 6,
            mtime_nsecs: 7,
            ctime_secs: 8,
            ctime_nsecs: 9,
            inline_data: None,
            symlink_target: Some(b"t".to_vec()),
            stripe,
            generation: 10,
            segments: None,
        }
    }

    #[test]
    fn a_v5_inode_converts_field_for_field_and_keeps_its_lanes() {
        let old = v5(Some(StripeLayout { lanes: 6, unit_bytes: 8 << 20 }));
        let bytes = autumn_rpc::partition_rpc::rkyv_encode(&old).to_vec();
        let new = schema::decode_inode_meta(&convert_value(&bytes).unwrap()).unwrap();
        assert_eq!((new.mode, new.uid, new.gid, new.size, new.nlink), (0o100644, 1, 2, 3 << 23, 1));
        assert_eq!((new.atime_secs, new.mtime_nsecs, new.ctime_secs, new.generation), (4, 7, 8, 10));
        assert_eq!(new.symlink_target.as_deref(), Some(&b"t"[..]));
        let s = new.stripe.unwrap();
        assert_eq!((s.lanes, s.unit_bytes, s.first_lane, s.reach), (6, 8 << 20, 0, 0));
        // Its units after the first keep the keys they were written under; the
        // first moves beside the inode.
        assert_eq!(s.key(42, 0), key::first_unit_key(42));
        for k in 1..12u64 {
            let off = k * (8 << 20);
            assert_eq!(s.key(42, off), key::extent_key_striped(42, off, 6, 8 << 20, 0));
        }
        let plain = autumn_rpc::partition_rpc::rkyv_encode(&v5(None)).to_vec();
        assert!(schema::decode_inode_meta(&convert_value(&plain).unwrap()).unwrap().stripe.is_none());
    }
}
