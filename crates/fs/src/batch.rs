//! A delegated directory's batch (the fuse mount's `--dir-delegation`): the
//! names it changed locally, and the files it made, written in three steps
//! under the directory's delegation, every write carrying its lease, so a
//! holder deposed meanwhile writes nothing more anywhere:
//!
//! 1. the intent record (`schema::IntentRecord`), before anything else;
//! 2. the new files: all their units, then the inodes (an inode that
//!    exists has all its data: a unit of 64 KiB or more goes out as its own
//!    request, so an inode written beside it could land without it);
//! 3. the names (writes before removals), the link counts the names lowered
//!    (a file at zero tombstoned and reclaimed), the directory's times, and
//!    the record deleted.
//!
//! A batch cut off at any point is finished or undone by the directory's
//! next settler (`settle.rs`), which reads the record.

use std::collections::{BTreeMap, HashSet};

use anyhow::{anyhow, Result};
use autumn_client::WriteOptions;

use crate::ino_lease::{self, InoLease};
use crate::key;
use crate::schema::{self, DirentValue, InodeMeta, IntentInode, IntentLink, IntentName, IntentRecord};
use crate::state::FsState;

/// Test only: 1 stops a batch after its record, 3 after its data units, 2
/// after its inodes (an error, as if the holder stopped there).
#[doc(hidden)]
pub static BATCH_TEST_STOP: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

/// Test only: set, a batch waits before removing names (`BATCH_TEST_HELD`
/// says it got there) until cleared; only the batch of
/// `BATCH_TEST_HOLD_DIR` when that is not 0.
#[doc(hidden)]
pub static BATCH_TEST_HOLD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
#[doc(hidden)]
pub static BATCH_TEST_HOLD_DIR: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
#[doc(hidden)]
pub static BATCH_TEST_HELD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn test_stop(at: u8) -> Result<()> {
    match BATCH_TEST_STOP.load(std::sync::atomic::Ordering::Relaxed) == at {
        true => Err(anyhow!("batch stopped by the test after step {at}")),
        false => Ok(()),
    }
}

/// A file made in the batch.
pub struct NewFile {
    pub ino: u64,
    pub meta: InodeMeta,
    pub data: bytes::Bytes,
}

/// What a batch changed.
pub struct Batch {
    /// Every name touched: its value before the batch and after it.
    pub names: Vec<(Vec<u8>, Option<DirentValue>, Option<DirentValue>)>,
    /// The files made in the batch that a name holds after it; the others
    /// were never written and are not.
    pub files: Vec<NewFile>,
}

/// How many of `ino`'s names a name's value is.
fn names_of(ino: u64, v: &Option<DirentValue>) -> i64 {
    v.is_some_and(|d| d.child_inode == ino) as i64
}

/// How many links a name's value gives its directory (a subdirectory's `..`).
fn dir_links(v: &Option<DirentValue>) -> i64 {
    v.is_some_and(|d| d.file_type == crate::schema::DT_DIR) as i64
}

/// Writes batch `batch_no` of `dir` under `d`, `dir`'s delegation.
pub async fn commit(state: &mut FsState, dir: u64, d: InoLease, batch_no: u64, b: &Batch) -> Result<()> {
    let t0 = std::time::Instant::now();
    let mut at = Vec::with_capacity(8);
    let made: HashSet<u64> = b.files.iter().map(|f| f.ino).collect();
    // Existing inodes whose count the names move, with how much.
    let mut moved: BTreeMap<u64, i64> = BTreeMap::new();
    for (_, before, after) in &b.names {
        for v in [before, after].into_iter().flatten() {
            if !made.contains(&v.child_inode) {
                moved.entry(v.child_inode).or_default();
            }
        }
    }
    for (ino, delta) in moved.iter_mut() {
        *delta = b.names.iter().map(|(_, before, after)| names_of(*ino, after) - names_of(*ino, before)).sum();
    }
    moved.retain(|_, delta| *delta != 0);
    if moved.values().any(|delta| *delta > 0) {
        return Err(anyhow!("a batch of directory {dir} adds a name to an existing inode"));
    }
    // The directory's own count moves with the subdirectories it gains
    // (the settler counts them the same way, after the names).
    let dir_delta: i64 = b.names.iter().map(|(_, before, after)| dir_links(after) - dir_links(before)).sum();
    if dir_delta < 0 {
        return Err(anyhow!("a batch of directory {dir} removes a subdirectory"));
    }
    if dir_delta != 0 {
        moved.insert(dir, dir_delta);
    }
    let mut links = Vec::new();
    let inode_keys: Vec<Vec<u8>> = moved.keys().map(|ino| key::inode_key(*ino)).collect();
    let read = futures::future::join_all(inode_keys.iter().map(|k| state.client.get(k))).await;
    for (raw, ino) in read.into_iter().zip(moved.keys()) {
        let Some(raw) = raw.map_err(|e| anyhow!("KV get: {e}"))? else { continue };
        let m = schema::decode_inode_meta(&raw).map_err(|e| anyhow!("inode {ino}: {e}"))?;
        links.push(IntentLink { ino: *ino, nlink_before: m.nlink, ctime_secs_before: m.ctime_secs, ctime_nsecs_before: m.ctime_nsecs });
    }
    let record = IntentRecord {
        names: b.names.iter().map(|(name, before, after)| IntentName { name: name.clone(), before: *before, after: *after }).collect(),
        new_inodes: b.files.iter().map(|f| IntentInode { ino: f.ino, is_dir: f.meta.mode & crate::meta::S_IFMT == crate::meta::S_IFDIR }).collect(),
        links,
    };
    let lease = ino_lease::write_lease(d.ino, d.lease_epoch);
    let rk = key::intent_key(dir, batch_no);

    at.push(t0.elapsed());
    // 1. The record.
    state.kv_put_fenced(&rk, &schema::encode_intent(&record), d).await?;
    at.push(t0.elapsed());
    test_stop(1)?;

    // 2. The files: every unit, then the inodes.
    let mut units: Vec<(Vec<u8>, bytes::Bytes)> = Vec::new();
    let mut inodes: Vec<(Vec<u8>, bytes::Bytes)> = Vec::new();
    for f in &b.files {
        // A new directory, or an empty file: an inode alone.
        if !f.data.is_empty() {
            let stripe = f.meta.stripe.as_ref().ok_or_else(|| anyhow!("new file {} without a stripe", f.ino))?;
            let unit = stripe.unit_bytes as usize;
            for off in (0..f.data.len()).step_by(unit) {
                units.push((stripe.key(f.ino, off as u64), f.data.slice(off..(off + unit).min(f.data.len()))));
            }
        }
        inodes.push((key::inode_key(f.ino), bytes::Bytes::from(schema::encode_inode_meta(&f.meta))));
    }
    put_all(state, &units, &lease).await?;
    at.push(t0.elapsed());
    test_stop(3)?;
    put_all(state, &inodes, &lease).await?;
    at.push(t0.elapsed());
    test_stop(2)?;

    // 3. The names, the counts they lowered, the directory's times.
    let puts: Vec<(Vec<u8>, bytes::Bytes)> = b
        .names
        .iter()
        .filter_map(|(name, _, after)| after.map(|v| (key::dirent_key(dir, name), bytes::Bytes::from(schema::encode_dirent(&v)))))
        .collect();
    put_all(state, &puts, &lease).await?;
    at.push(t0.elapsed());
    let held_dir = BATCH_TEST_HOLD_DIR.load(std::sync::atomic::Ordering::Relaxed);
    while BATCH_TEST_HOLD.load(std::sync::atomic::Ordering::Relaxed) && (held_dir == 0 || held_dir == dir) {
        BATCH_TEST_HELD.store(true, std::sync::atomic::Ordering::Relaxed);
        compio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let gone: Vec<Vec<u8>> = b.names.iter().filter(|(_, _, after)| after.is_none()).map(|(name, _, _)| key::dirent_key(dir, name)).collect();
    if !gone.is_empty() {
        let refs: Vec<&[u8]> = gone.iter().map(|k| k.as_slice()).collect();
        for r in state.client.delete_many(&refs, WriteOptions::fenced(d)).await {
            r.map_err(|e| anyhow!("batch {batch_no} of directory {dir}: name removal: {e}"))?;
        }
    }
    // The counts concurrently (each its own compare-and-set), then the
    // tombstones of those at zero, then their reclaim.
    let client = state.client.clone();
    let lowered = futures::future::join_all(moved.iter().map(|(ino, delta)| move_links(&client, *ino, *delta, d))).await;
    let mut zero = Vec::new();
    for (r, ino) in lowered.into_iter().zip(moved.keys()) {
        if r? {
            zero.push(*ino);
        }
    }
    let tomb_keys: Vec<Vec<u8>> = zero.iter().map(|ino| key::unlink_tombstone_key(*ino)).collect();
    let tombs = futures::future::join_all(tomb_keys.iter().map(|k| client.put(k, b"1", WriteOptions::fenced(d)))).await;
    for (r, ino) in tombs.into_iter().zip(zero) {
        r.map_err(|e| anyhow!("batch {batch_no} of directory {dir}: tombstone of {ino}: {e}"))?;
        // Open here: reclaimed at its last close (`extent::tombstone_unreachable`).
        if state.open_here_or_held(ino) {
            state.unlinked_open.borrow_mut().insert(ino);
        } else {
            crate::extent::reclaim_now_or_later(state, ino).await;
        }
    }
    // Its count moved behind the attribute cache's back.
    if dir_delta != 0 {
        if let Some(a) = &state.dir_attrs {
            a.borrow_mut().forget(dir);
        }
    }
    at.push(t0.elapsed());
    crate::dir::touch_dir_mtime(state, dir, None).await;
    at.push(t0.elapsed());
    // Everything landed: a record left behind settles to nothing new.
    if let Err(e) = state.client.delete(&rk, WriteOptions::fenced(d)).await {
        tracing::warn!(dir, batch_no, error = %e, "a written batch's record not deleted; the next settler removes it");
    }
    at.push(t0.elapsed());
    // Elapsed at the end of: link reads, record, units, inodes, names put,
    // removals and counts, mtime, record delete.
    tracing::debug!(dir, files = b.files.len(), names = b.names.len(), units = units.len(), unit_bytes = units.iter().map(|(_, v)| v.len()).sum::<usize>(), at = ?at.iter().map(|d| d.as_micros()).collect::<Vec<_>>(), "batch breakdown");
    Ok(())
}

async fn put_all(state: &FsState, items: &[(Vec<u8>, bytes::Bytes)], lease: &autumn_client::WriteLease) -> Result<()> {
    if items.is_empty() {
        return Ok(());
    }
    let refs: Vec<(&[u8], bytes::Bytes)> = items.iter().map(|(k, v)| (k.as_slice(), v.clone())).collect();
    let leases = vec![lease.clone(); items.len()];
    for r in state.client.put_many_leased(&refs, &leases).await {
        r.map_err(|e| anyhow!("batch write: {e}"))?;
    }
    Ok(())
}

/// `ino`'s count moved by `delta` (the directory's own up, its names' down)
/// by a compare-and-set under the delegation (a holder deposed since moves
/// nothing); whether it reached zero.
async fn move_links(client: &autumn_client::ClusterClient, ino: u64, delta: i64, d: InoLease) -> Result<bool> {
    let k = key::inode_key(ino);
    for _ in 0..16 {
        let Some(old) = client.get(&k).await.map_err(|e| anyhow!("KV get: {e}"))? else { return Ok(false) };
        let mut m = schema::decode_inode_meta(&old).map_err(|e| anyhow!("inode {ino}: {e}"))?;
        m.nlink = (m.nlink as i64 + delta).max(0) as u32;
        (m.ctime_secs, m.ctime_nsecs) = crate::meta::link_ctime(&m);
        let new = bytes::Bytes::from(schema::encode_inode_meta(&m));
        let swapped = client.compare_put(&k, Some(&old), Some(new), WriteOptions::fenced(d)).await.map_err(crate::dir::kv_compare_put_error)?;
        if swapped {
            return Ok(m.nlink == 0);
        }
    }
    Err(anyhow!("link count of inode {ino} kept changing"))
}
