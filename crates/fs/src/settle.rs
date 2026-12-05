//! Settling a directory's intent records (`schema::IntentRecord`): what a
//! delegation's batch left when its holder stopped (crashed, was deposed)
//! before deleting the record. Run under the directory's EXCLUSIVE, every
//! write under that lease, so two settlers never run together and one whose
//! EXCLUSIVE was taken away writes nothing more. The rules look only at what
//! is stored now, so settling twice does nothing new.
//!
//! A batch raises the count of an existing inode it gives more names before
//! writing them (as `dir::link`), writes its names, then lowers counts. A
//! move is several names holding one inode, so names are settled in groups
//! (names sharing an inode, before or after), each group all or nothing:
//!
//! - a group with a name already at the batch's value was committed by the
//!   batch: its other names still at their value before are written (their
//!   inodes and raised counts are there); a name another client changed is
//!   left;
//! - a group with none was not: it goes forward only when every name is
//!   still as before, every inode it names exists, every subdirectory it
//!   removes is empty (kept, then, under that directory's EXCLUSIVE until
//!   its inode is deleted), and every count it raises is still its value
//!   before (raised now); otherwise nothing of it is written, and nothing
//!   needs undoing;
//! - an inode the batch created that no name holds is reclaimed;
//! - every count the record lists moves to its value before plus what the
//!   names came to, only while its count and ctime are both as before the
//!   batch (each count change writes a new ctime, so a count lowered and
//!   raised back by another client is not lowered again); otherwise it is
//!   left (it may leak, never goes below the names), except a count at zero
//!   with zero to reach, which is reclaimed;
//! - then the record goes.

use std::collections::{BTreeMap, HashMap};

use anyhow::{anyhow, Result};
use autumn_client::WriteOptions;

use crate::ino_lease::InoLease;
use crate::key;
use crate::schema::{self, DirentValue, IntentLink, IntentRecord, InodeMeta, DT_DIR};
use crate::state::FsState;

/// Settles every intent record of `dir`, in batch order, under `x`, `dir`'s
/// EXCLUSIVE. Reads the records across partitions.
pub async fn settle_dir(state: &mut FsState, dir: u64, x: InoLease) -> Result<()> {
    let prefix = key::intent_prefix(dir);
    loop {
        let keys = state.kv_range_keys(&prefix, &prefix, 256).await?;
        if keys.is_empty() {
            return Ok(());
        }
        for k in keys {
            let Some(bytes) = state.kv_get_opt(&k).await? else { continue };
            let record = schema::decode_intent(&bytes).map_err(|e| anyhow!("directory {dir}: {e}"))?;
            settle_record(state, dir, &record, x).await?;
            state.client.delete(&k, WriteOptions::fenced(x)).await.map_err(|e| anyhow!("delete intent record of directory {dir}: {e}"))?;
            tracing::info!(dir, names = record.names.len(), "intent record settled");
        }
    }
}

/// How many of `ino`'s links a name's value is: its names, or (for the
/// directory itself) its subdirectories.
fn counts(dir: u64, ino: u64, v: &Option<DirentValue>) -> i64 {
    match v {
        Some(d) if ino == dir => (d.file_type == DT_DIR) as i64,
        Some(d) => (d.child_inode == ino) as i64,
        None => 0,
    }
}

/// Indices of the names that change, grouped by the inodes they share.
fn groups(r: &IntentRecord) -> Vec<Vec<usize>> {
    fn root(p: &mut [usize], mut i: usize) -> usize {
        while p[i] != i {
            p[i] = p[p[i]];
            i = p[i];
        }
        i
    }
    let changes: Vec<usize> = (0..r.names.len()).filter(|&i| r.names[i].before != r.names[i].after).collect();
    let mut parent: Vec<usize> = (0..r.names.len()).collect();
    let mut first: HashMap<u64, usize> = HashMap::new();
    for &i in &changes {
        let n = &r.names[i];
        for v in [n.before, n.after].into_iter().flatten() {
            let j = *first.entry(v.child_inode).or_insert(i);
            let (a, b) = (root(&mut parent, i), root(&mut parent, j));
            parent[a] = b;
        }
    }
    let mut out: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for &i in &changes {
        let g = root(&mut parent, i);
        out.entry(g).or_default().push(i);
    }
    out.into_values().collect()
}

async fn settle_record(state: &mut FsState, dir: u64, r: &IntentRecord, x: InoLease) -> Result<()> {
    let mut raws = Vec::with_capacity(r.names.len());
    let mut finals = Vec::with_capacity(r.names.len());
    for n in &r.names {
        let (raw, now) = read_name(state, dir, &n.name).await?;
        raws.push(raw);
        finals.push(now);
    }
    for g in groups(r) {
        settle_group(state, dir, r, &g, &raws, &mut finals, x).await?;
    }
    for i in &r.new_inodes {
        let named = finals.iter().flatten().any(|d| d.child_inode == i.ino);
        if !named {
            reclaim_new(state, i.ino, i.is_dir, x).await?;
        }
    }
    for l in &r.links {
        let delta: i64 = r.names.iter().zip(&finals).map(|(n, f)| counts(dir, l.ino, f) - counts(dir, l.ino, &n.before)).sum();
        settle_links(state, l, delta, x).await?;
    }
    Ok(())
}

async fn settle_group(
    state: &mut FsState,
    dir: u64,
    r: &IntentRecord,
    g: &[usize],
    raws: &[Option<Vec<u8>>],
    finals: &mut [Option<DirentValue>],
    x: InoLease,
) -> Result<()> {
    let names = &r.names;
    let committed = g.iter().any(|&i| finals[i] == names[i].after);
    // Subdirectories the group removes: named before, named by none of its
    // names after (one named again is moved).
    let removed: Vec<u64> = g
        .iter()
        .filter_map(|&i| names[i].before.filter(|b| b.file_type == DT_DIR))
        .map(|b| b.child_inode)
        .filter(|ino| !g.iter().any(|&j| names[j].after.map(|a| a.child_inode) == Some(*ino)))
        .collect();
    let mut held = Vec::new();
    if !committed {
        let go = may_go_forward(state, dir, r, g, finals, &removed, &mut held, x).await;
        if !matches!(go, Ok(true)) {
            give_back_held(state, &held).await;
            return go.map(|_| ());
        }
    }
    if let Err(e) = write_names(state, dir, r, g, raws, finals, x).await {
        give_back_held(state, &held).await;
        return Err(e);
    }
    for sub in removed {
        let taken = match held.iter().position(|(s, _)| *s == sub) {
            Some(p) => Some(held.remove(p).1),
            None if committed => match take_if_empty(state, sub).await {
                Ok(Sub::Held(cx)) => Some(cx),
                Ok(_) => None,
                Err(e) => {
                    give_back_held(state, &held).await;
                    return Err(e);
                }
            },
            None => None,
        };
        if let Some(cx) = taken {
            if let Err(e) = delete_dir_inode(state, sub, cx).await {
                give_back_held(state, &held).await;
                return Err(e);
            }
        }
    }
    Ok(())
}

/// Whether a group the batch had not committed can go forward; the
/// subdirectories it removes are left in `held` under their EXCLUSIVE, and
/// the counts it raises are raised.
#[allow(clippy::too_many_arguments)]
async fn may_go_forward(
    state: &mut FsState,
    dir: u64,
    r: &IntentRecord,
    g: &[usize],
    finals: &[Option<DirentValue>],
    removed: &[u64],
    held: &mut Vec<(u64, InoLease)>,
    x: InoLease,
) -> Result<bool> {
    let names = &r.names;
    if g.iter().any(|&i| finals[i] != names[i].before) {
        return Ok(false);
    }
    for &i in g {
        if let Some(a) = names[i].after {
            // Tombstoned: being reclaimed (a settler deposed after writing
            // it), so as good as gone.
            if state.kv_get_opt(&key::inode_key(a.child_inode)).await?.is_none()
                || state.kv_get_opt(&key::unlink_tombstone_key(a.child_inode)).await?.is_some()
            {
                return Ok(false);
            }
        }
    }
    for &sub in removed {
        match take_if_empty(state, sub).await? {
            Sub::Gone => {}
            Sub::Busy => return Ok(false),
            Sub::Held(cx) => held.push((sub, cx)),
        }
    }
    // Existing files the group gives more names: their counts first, all
    // checked before any is raised.
    let mut inos: Vec<u64> = g.iter().flat_map(|&i| [names[i].before, names[i].after]).flatten().filter(|d| d.file_type != DT_DIR).map(|d| d.child_inode).collect();
    inos.sort_unstable();
    inos.dedup();
    let mut raises = Vec::new();
    for ino in inos {
        if r.new_inodes.iter().any(|n| n.ino == ino) {
            continue;
        }
        let delta: i64 = g.iter().map(|&i| counts(dir, ino, &names[i].after) - counts(dir, ino, &names[i].before)).sum();
        if delta <= 0 {
            continue;
        }
        let Some(l) = r.links.iter().find(|l| l.ino == ino) else { return Ok(false) };
        match read_unmoved(state, l).await? {
            Some((old, m)) => raises.push((l, delta, old, m)),
            None => return Ok(false),
        }
    }
    for (l, delta, old, m) in raises {
        if !set_links(state, l.ino, old, m, (l.nlink_before as i64 + delta) as u32, x).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Writes the group's names still at their value before: those the batch
/// writes first, then those it removes, so a moved inode is never without
/// a name.
async fn write_names(
    state: &mut FsState,
    dir: u64,
    r: &IntentRecord,
    g: &[usize],
    raws: &[Option<Vec<u8>>],
    finals: &mut [Option<DirentValue>],
    x: InoLease,
) -> Result<()> {
    for writes in [true, false] {
        for &i in g {
            let n = &r.names[i];
            if n.after.is_some() != writes || finals[i] != n.before {
                continue;
            }
            let value = n.after.map(|d| bytes::Bytes::from(schema::encode_dirent(&d)));
            let dk = key::dirent_key(dir, &n.name);
            let written = state.client.compare_put(&dk, raws[i].as_deref(), value, WriteOptions::fenced(x)).await.map_err(crate::dir::kv_compare_put_error)?;
            // Not written: the name moved under EXCLUSIVE; the record stays.
            if !written {
                return Err(anyhow!("directory {dir}: a name moved while its intent record was settled"));
            }
            finals[i] = n.after;
        }
    }
    Ok(())
}

/// `l.ino`'s inode as stored, when its count and ctime are both as before
/// the batch; `None` when it moved since (another directory linked or
/// unlinked it, the batch or a settler changed it) or is gone.
async fn read_unmoved(state: &mut FsState, l: &IntentLink) -> Result<Option<(Vec<u8>, InodeMeta)>> {
    let Some(old) = state.kv_get_opt(&key::inode_key(l.ino)).await? else { return Ok(None) };
    let m = schema::decode_inode_meta(&old).map_err(|e| anyhow!("inode {}: {e}", l.ino))?;
    if (m.nlink, m.ctime_secs, m.ctime_nsecs) != (l.nlink_before, l.ctime_secs_before, l.ctime_nsecs_before) {
        tracing::warn!(ino = l.ino, nlink = m.nlink, before = l.nlink_before, "intent record: link count moved since; left as is");
        return Ok(None);
    }
    Ok(Some((old, m)))
}

/// Sets the count of an inode read as `old`; false when it changed since.
async fn set_links(state: &mut FsState, ino: u64, old: Vec<u8>, mut m: InodeMeta, nlink: u32, x: InoLease) -> Result<bool> {
    m.nlink = nlink;
    (m.ctime_secs, m.ctime_nsecs) = crate::meta::link_ctime(&m);
    let new = schema::encode_inode_meta(&m);
    state
        .client
        .compare_put(&key::inode_key(ino), Some(&old), Some(bytes::Bytes::from(new)), WriteOptions::fenced(x))
        .await
        .map_err(crate::dir::kv_compare_put_error)
}

async fn read_name(state: &mut FsState, dir: u64, name: &[u8]) -> Result<(Option<Vec<u8>>, Option<DirentValue>)> {
    let raw = state.kv_get_opt(&key::dirent_key(dir, name)).await?;
    let now = match &raw {
        Some(b) => Some(schema::decode_dirent(b).map_err(|e| anyhow!("dirent: {e}"))?),
        None => None,
    };
    Ok((raw, now))
}

enum Sub {
    Gone,
    /// Has a name in it.
    Busy,
    Held(InoLease),
}

/// A subdirectory to remove: gone, with a name in it (seen without a
/// lease, so one being filled holds nothing up), or held empty under its
/// EXCLUSIVE (its own records settled first, emptiness checked again).
async fn take_if_empty(state: &mut FsState, sub: u64) -> Result<Sub> {
    if state.kv_get_opt(&key::inode_key(sub)).await?.is_none() {
        return Ok(Sub::Gone);
    }
    if !crate::dir::is_empty_dir(state, sub).await? {
        return Ok(Sub::Busy);
    }
    // Boxed: `exclusive` settles the directory it takes, which lands here.
    let Some(cx) = Box::pin(crate::dir_lease::exclusive(state, sub)).await? else { return Ok(Sub::Gone) };
    match crate::dir::is_empty_dir(state, sub).await {
        Ok(true) => Ok(Sub::Held(cx)),
        Ok(false) => {
            crate::dir_lease::give_back(state, sub).await;
            Ok(Sub::Busy)
        }
        Err(e) => {
            crate::dir_lease::give_back(state, sub).await;
            Err(e)
        }
    }
}

async fn give_back_held(state: &mut FsState, held: &[(u64, InoLease)]) {
    for (sub, _) in held {
        crate::dir_lease::give_back(state, *sub).await;
    }
}

/// Deletes an empty directory's inode, held under its EXCLUSIVE, under
/// `lease`, and gives the EXCLUSIVE back.
async fn delete_dir_inode(state: &mut FsState, sub: u64, lease: InoLease) -> Result<()> {
    let deleted = state.client.delete(&key::inode_key(sub), WriteOptions::fenced(lease)).await;
    crate::dir_lease::give_back(state, sub).await;
    deleted.map_err(|e| anyhow!("delete removed directory {sub}: {e}"))
}

/// An inode the batch created that no name holds, removed under `x`: a
/// settler deposed meanwhile (another one may have named it since) removes
/// nothing.
async fn reclaim_new(state: &mut FsState, ino: u64, is_dir: bool, x: InoLease) -> Result<()> {
    if state.kv_get_opt(&key::inode_key(ino)).await?.is_none() {
        return Ok(());
    }
    if !is_dir {
        return reclaim_file(state, ino, x).await;
    }
    // A directory: nothing named it, so nothing was created in it
    // (a subdirectory's batches start after its name landed). Its own
    // EXCLUSIVE deposes a holder of it; the delete goes under `x`.
    match take_if_empty(state, ino).await? {
        Sub::Held(_) => delete_dir_inode(state, ino, x).await,
        _ => Ok(()),
    }
}

/// Moves `l.ino`'s count by `delta` from its value before the batch, only
/// while it is unmoved (`read_unmoved`); one at zero with zero to reach is
/// reclaimed (no name holds it, none can).
async fn settle_links(state: &mut FsState, l: &IntentLink, delta: i64, x: InoLease) -> Result<()> {
    let target = (l.nlink_before as i64 + delta).max(0) as u32;
    if target == 0 {
        let at_zero = match state.kv_get_opt(&key::inode_key(l.ino)).await? {
            Some(b) => schema::decode_inode_meta(&b).map_err(|e| anyhow!("inode {}: {e}", l.ino))?.nlink == 0,
            None => return Ok(()),
        };
        if at_zero {
            return reclaim_file(state, l.ino, x).await;
        }
    }
    if delta == 0 {
        return Ok(());
    }
    let Some((old, m)) = read_unmoved(state, l).await? else { return Ok(()) };
    if !set_links(state, l.ino, old, m, target, x).await? {
        return Err(anyhow!("intent record: link count of inode {} changed while settled", l.ino));
    }
    if target == 0 {
        reclaim_file(state, l.ino, x).await?;
    }
    Ok(())
}

/// Reclaims an unnamed file, its tombstone written under `x` (a settler
/// whose EXCLUSIVE was taken away writes none).
async fn reclaim_file(state: &mut FsState, ino: u64, x: InoLease) -> Result<()> {
    if crate::extent::tombstone_unreachable(state, ino, x).await? && !state.defer_reclaim(crate::state::Reclaim::Inode(ino)) {
        crate::extent::reclaim_unreachable(state, ino).await?;
    }
    Ok(())
}
