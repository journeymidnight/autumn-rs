//! Schema 5 → 6, run once by `autumn-convert fs-v6` with every fs client
//! stopped (mounts, S3 gateways, `autumn.Fs` users).
//!
//! An inode moves from `[0x06][h][0x01][ino]` to `[0x06][h][0x03][ino]` and its
//! stripe becomes a `FileStripe` with `first_lane` 0, which is the lane layout
//! its extents were written with, so no extent moves. The key kind says which
//! form a value is in: a run that stops anywhere is run again, and an inode is
//! put at its new key before its old key is deleted. The run first stamps
//! `CONVERTING`, which neither build mounts, and stamps 6 last, once no old
//! key is left.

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
    fn into_v6(self) -> InodeMeta {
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

/// A schema-5 inode value as schema 6 stores it.
pub fn convert_value(v5: &[u8]) -> Result<Vec<u8>, String> {
    if v5.is_empty() {
        return Err("empty inode".to_string());
    }
    let old: InodeMetaV5 = autumn_rpc::partition_rpc::rkyv_decode(v5).map_err(|e| format!("{e:?}"))?;
    Ok(schema::encode_inode_meta(&old.into_v6()))
}

/// What a run found.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Report {
    /// The stamp before the run.
    pub stamp: Option<u64>,
    /// Inodes converted (or, dry, still to convert).
    pub inodes: u64,
}

/// Inodes read per page.
const PAGE: u32 = 1024;

/// The stamp while a conversion runs: neither build mounts it.
pub const CONVERTING: u64 = (5 << 32) | 6;

async fn stamp_version(client: &ClusterClient, v: u64) -> Result<()> {
    client
        .put(&key::schema_version_key(), v.to_be_bytes().to_vec(), WriteOptions::default())
        .await
        .map_err(|e| anyhow!("stamp schema_version {v}: {e}"))
}

/// Convert the tree `client` is scoped to (`fs`). `parallel` hash runs at once.
/// Dry: decode every old inode, write nothing. On a converted tree it still
/// looks for schema-5 inodes (a client of the old build that kept running
/// writes them) and converts them.
pub async fn convert(client: &ClusterClient, parallel: usize, dry_run: bool) -> Result<Report> {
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
        Some(s) => bail!("schema version {s}: only 5 converts to {}", schema::SCHEMA_VERSION),
    }
    // An S3 retire in progress keeps a schema-5 copy of an inode under
    // `[0x04]rbase/`, which its recovery decodes; it is not converted.
    let rbase = key::super_key(b"rbase/");
    // At stamp 6 its records are schema-6 bytes, written by the new build.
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
    let counts: Vec<Result<u64>> = stream::iter(0..=255u8)
        .map(|h| convert_run(client, h, dry_run, stamp != Some(schema::SCHEMA_VERSION)))
        .buffer_unordered(parallel.max(1))
        .collect()
        .await;
    let mut inodes = 0;
    for c in counts {
        inodes += c?;
    }
    if !dry_run && stamp != Some(schema::SCHEMA_VERSION) {
        stamp_version(client, schema::SCHEMA_VERSION).await?;
    }
    Ok(Report { stamp, inodes })
}

/// One hash run `[0x06][h][0x01]`. Converting deletes what it read, so each
/// page starts from the run's first key until none is left; a key not deleted
/// (it changed, or the delete's outcome is unknown) is converted again.
///
/// `old_is_current`: before stamp 6 no schema-6 client mounts, so the old key
/// is the inode and a new key that differs is an earlier conversion of an older
/// read: it is overwritten. At stamp 6 schema-6 clients may be writing the new
/// key, so it is only created; one that differs stops the run.
async fn convert_run(client: &ClusterClient, h: u8, dry_run: bool, old_is_current: bool) -> Result<u64> {
    let mut prefix = key::meta_hash_boundary(h);
    prefix.push(0x01);
    let mut start = prefix.clone();
    let mut n = 0;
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
        for ((ino, _), v) in olds.iter().zip(client.get_many(&keys).await) {
            let v = v.map_err(|e| anyhow!("read inode {ino}: {e}"))?.with_context(|| format!("inode {ino} vanished"))?;
            let v6 = convert_value(&v).map_err(|e| anyhow!("inode {ino}: {e}"))?;
            news.push((key::inode_key(*ino), Bytes::from(v6)));
            read.push(v);
        }
        n += olds.len() as u64;
        if dry_run {
            match (page.has_more, page.entries.last()) {
                (true, Some(last)) => start = crate::dir::name_successor(&last.key),
                _ => return Ok(n),
            }
            continue;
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
                            None => bail!("inode {ino}: the put of its schema-6 key has an unknown outcome; run again"),
                            Some(_) => bail!(
                                "inode {ino} has a schema-6 inode and a different schema-5 one, written by an \
                                 old-build client after the conversion; one of the two must be deleted by hand"
                            ),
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
        // Its extents keep the keys they were written under.
        for k in 0..12u64 {
            let off = k * (8 << 20);
            assert_eq!(s.key(42, off)[1], (k % 6) as u8);
        }
        let plain = autumn_rpc::partition_rpc::rkyv_encode(&v5(None)).to_vec();
        assert!(schema::decode_inode_meta(&convert_value(&plain).unwrap()).unwrap().stripe.is_none());
    }
}
