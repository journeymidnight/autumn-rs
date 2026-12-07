//! Directory operations: lookup, readdir, mkdir, rmdir, rename.

use autumn_client::WriteOptions;
use std::ffi::OsStr;
use std::time::Duration;

use anyhow::{anyhow, Result};

use crate::key;
use crate::meta::*;
use crate::schema::{self, DirentValue, InodeMeta, ReaddirEntry, DT_DIR, DT_LNK, DT_REG, ROOT_INO};
use crate::state::FsState;

/// Look up a child entry WITHOUT touching the FUSE lookup refcount, returning
/// `Ok(None)` for a genuinely-absent name and `Err` for a hard KV/decode error.
///
/// Uses the `kv_get_opt` barrier so a transient KV/routing failure does NOT
/// masquerade as "not found" — this is the barrier-correct primitive the PyO3
/// `autumn.Fs` binding (M2) needs (a false miss would let a facade
/// wrongly `create`/`rename`-over on a transient error). The FUSE `lookup`
/// layers the ENOENT mapping + lookup-count bump on top.
pub async fn lookup_opt(
    state: &mut FsState,
    parent: u64,
    name: &OsStr,
) -> Result<Option<(u64, InodeMeta)>> {
    let k = key::dirent_key(parent, name.as_encoded_bytes());
    let v = match state.kv_get_opt(&k).await? {
        Some(v) => v,
        None => return Ok(None),
    };
    let dirent: DirentValue = schema::decode_dirent(&v).map_err(|e| anyhow!("{}", e))?;
    let meta = get_inode(state, dirent.child_inode).await?;
    Ok(Some((dirent.child_inode, meta)))
}

/// Lookup a child entry in a directory. Returns `(ino, meta)` — the FUSE
/// layer converts to `FileAttr` at the reply boundary (M1). A miss
/// (or, pre-M2-behavior-preserving, any error mapped by `ops.rs` to ENOENT)
/// is `Err("ENOENT")`.
pub async fn lookup(state: &mut FsState, parent: u64, name: &OsStr) -> Result<(u64, InodeMeta)> {
    match child(state, parent, name).await? {
        Some(ino) => Ok((ino, lookup_inode(state, ino).await?)),
        None => Err(anyhow!("ENOENT")),
    }
}

/// The inode `parent/name` names, if any.
pub async fn child(state: &mut FsState, parent: u64, name: &OsStr) -> Result<Option<u64>> {
    Ok(entry(state, parent, name).await?.map(|e| e.ino))
}

/// A directory entry as read: its inode, and the stored bytes a change to
/// it compares against.
pub struct Entry {
    pub ino: u64,
    pub raw: Vec<u8>,
}

/// The entry `parent/name`, if any.
pub async fn entry(state: &mut FsState, parent: u64, name: &OsStr) -> Result<Option<Entry>> {
    let k = key::dirent_key(parent, name.as_encoded_bytes());
    match state.kv_get_opt(&k).await? {
        Some(raw) => Ok(Some(Entry { ino: schema::decode_dirent(&raw).map_err(|e| anyhow!("{}", e))?.child_inode, raw })),
        None => Ok(None),
    }
}

/// The second half of a lookup that found `ino`: its attributes, and one
/// more kernel reference to it.
pub async fn lookup_inode(state: &mut FsState, ino: u64) -> Result<InodeMeta> {
    let meta = get_inode(state, ino).await?;
    *state.lookup_count.entry(ino).or_insert(0) += 1;
    Ok(meta)
}

/// Resolve an absolute path to its inode by walking dirents from `ROOT_INO`.
///
/// M2: the FUSE kernel always supplies a parent inode, so the mount
/// path never needs this; the PyO3 `autumn.Fs` binding (and the M3 fsspec
/// facade) work in `str` paths and need a path→ino walk. Empty components and
/// `"."` are skipped. `".."` is rejected — the lean POSIX surface (Q5) does not
/// track parent pointers, and fsspec normalizes paths before calling us.
///
/// Returns `Ok(None)` when a component is genuinely absent (ENOENT); a hard
/// KV/routing error surfaces as `Err` (via the `kv_get_opt` barrier — a
/// transient failure must NOT be mistaken for "path does not exist").
pub async fn resolve(state: &mut FsState, path: &str) -> Result<Option<u64>> {
    Ok(resolve_typed(state, path).await?.map(|(ino, _)| ino))
}

/// `resolve`, with the last component's type (`DT_*`) taken from its
/// directory entry, so no inode is read; the root is a directory.
pub async fn resolve_typed(state: &mut FsState, path: &str) -> Result<Option<(u64, u8)>> {
    let (mut ino, mut file_type) = (ROOT_INO, DT_DIR);
    for comp in path.split('/') {
        if comp.is_empty() || comp == "." {
            continue;
        }
        if comp == ".." {
            return Err(anyhow!("unsupported '..' component in path"));
        }
        let dk = key::dirent_key(ino, comp.as_bytes());
        let v = match state.kv_get_opt(&dk).await? {
            Some(v) => v,
            None => return Ok(None),
        };
        let dirent: DirentValue = schema::decode_dirent(&v).map_err(|e| anyhow!("{}", e))?;
        (ino, file_type) = (dirent.child_inode, dirent.file_type);
    }
    Ok(Some((ino, file_type)))
}

/// Symbolic links followed in one resolution before it fails ELOOP (Linux's
/// MAXSYMLINKS).
pub const MAX_SYMLINK_HOPS: usize = 40;

/// `resolve_typed`, following every symbolic link on the way, the last
/// component's too. A relative target is taken from the link's directory;
/// an absolute one from the root of this tree, the only root a front-end
/// without the mount knows (a mount's own absolute targets name the host's
/// paths and resolve here only if the tree happens to hold them). `..` goes
/// to the parent of the directory reached so far; the root's is the root.
/// `Ok(None)`: a component is missing or a non-directory is walked through.
/// `follow_last = false` returns a link in the last component itself
/// (`lstat`); links before it are still followed, and so is a last one
/// written `link/` or `link/.`, as POSIX does.
pub async fn resolve_follow(state: &mut FsState, path: &str, follow_last: bool) -> Result<Option<(u64, u8)>> {
    resolve_follow_with(&state.client, path, follow_last).await
}

/// [`resolve_follow`] with only the client, so a caller can walk a path
/// without holding its `FsState` (the S3 gateway's read path).
pub async fn resolve_follow_with(
    client: &autumn_client::ClusterClient,
    path: &str,
    follow_last: bool,
) -> Result<Option<(u64, u8)>> {
    walk(client, path, follow_last, None).await
}

/// Directory entries that name directories, for a front end that walks paths
/// with no kernel dentry cache (the S3 gateway, where every GET reads its
/// bucket's and its prefixes' entries). Only components with more of the path
/// after them are cached or taken from it, never the last one, which is read
/// every time. Nothing invalidates it: a walk that trusts it and finds nothing
/// is redone with [`DirCacheUse::Refresh`], which reads every entry, caches the
/// directories and drops the names that no longer are one. A directory renamed
/// elsewhere, with another created under its old name, is therefore still
/// followed by the old name until a lookup under it fails.
#[derive(Default)]
pub struct DirCache {
    /// parent → name → child directory.
    map: std::cell::RefCell<std::collections::HashMap<u64, std::collections::HashMap<Box<[u8]>, u64>>>,
    len: std::cell::Cell<usize>,
}

/// Entries past which the cache starts over, as `FsState::known_dirs` does.
const DIR_CACHE_CAP: usize = 65536;

impl DirCache {
    fn get(&self, parent: u64, name: &[u8]) -> Option<u64> {
        self.map.borrow().get(&parent)?.get(name).copied()
    }

    fn put(&self, parent: u64, name: &[u8], child: u64) {
        let mut map = self.map.borrow_mut();
        if self.len.get() >= DIR_CACHE_CAP {
            map.clear();
            self.len.set(0);
        }
        if map.entry(parent).or_default().insert(name.into(), child).is_none() {
            self.len.set(self.len.get() + 1);
        }
    }

    fn forget(&self, parent: u64, name: &[u8]) {
        let mut map = self.map.borrow_mut();
        let Some(names) = map.get_mut(&parent) else { return };
        if names.remove(name).is_some() {
            self.len.set(self.len.get() - 1);
        }
        if names.is_empty() {
            map.remove(&parent);
        }
    }
}

/// How a walk uses a [`DirCache`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum DirCacheUse {
    /// Take cached directories without reading their entries.
    Trust,
    /// Read every entry and rewrite the cache with what is found.
    Refresh,
}

/// [`resolve_follow_with`] through a [`DirCache`].
pub async fn resolve_follow_cached(
    client: &autumn_client::ClusterClient,
    path: &str,
    follow_last: bool,
    cache: &DirCache,
    usage: DirCacheUse,
) -> Result<Option<(u64, u8)>> {
    walk(client, path, follow_last, Some((cache, usage))).await
}

async fn walk(
    client: &autumn_client::ClusterClient,
    path: &str,
    follow_last: bool,
    cache: Option<(&DirCache, DirCacheUse)>,
) -> Result<Option<(u64, u8)>> {
    let get = |k: Vec<u8>| async move { client.get(&k).await.map_err(|e| anyhow!("KV get: {e}")) };
    let follow_last = follow_last || path.ends_with('/') || path.ends_with("/.");
    let mut todo: std::collections::VecDeque<Vec<u8>> = components(path.as_bytes()).collect();
    // The directories walked into, so `..` can go back.
    let mut parents: Vec<u64> = Vec::new();
    let (mut ino, mut file_type) = (ROOT_INO, DT_DIR);
    let mut hops = 0;
    while let Some(comp) = todo.pop_front() {
        if file_type != DT_DIR {
            return Ok(None);
        }
        if comp == b".." {
            ino = parents.pop().unwrap_or(ROOT_INO);
            continue;
        }
        // Only a component with more of the path after it must be a
        // directory; the last one is read every time.
        let cache = cache.filter(|_| !todo.is_empty());
        if let Some((c, DirCacheUse::Trust)) = cache {
            if let Some(child) = c.get(ino, &comp) {
                parents.push(ino);
                (ino, file_type) = (child, DT_DIR);
                continue;
            }
        }
        let found = get(key::dirent_key(ino, &comp)).await?;
        let dirent = match found {
            Some(v) => Some(schema::decode_dirent(&v).map_err(|e| anyhow!("{}", e))?),
            None => None,
        };
        if let Some((c, _)) = cache {
            match &dirent {
                Some(d) if d.file_type == DT_DIR => c.put(ino, &comp, d.child_inode),
                _ => c.forget(ino, &comp),
            }
        }
        let Some(dirent): Option<DirentValue> = dirent else {
            return Ok(None);
        };
        // Once the path's own last component is popped, nothing a link
        // expanded into is left, so it is the one `lstat` stops at.
        if dirent.file_type == DT_LNK && (follow_last || !todo.is_empty()) {
            hops += 1;
            if hops > MAX_SYMLINK_HOPS {
                return Err(anyhow!("ELOOP: more than {MAX_SYMLINK_HOPS} symbolic links"));
            }
            // A link removed since its name was read leads nowhere.
            let Some(b) = get(key::inode_key(dirent.child_inode)).await? else {
                return Ok(None);
            };
            let m = schema::decode_inode_meta(&b).map_err(|e| anyhow!("inode {}: {e}", dirent.child_inode))?;
            let target = m.symlink_target.ok_or_else(|| anyhow!("inode {} is not a symbolic link", dirent.child_inode))?;
            if target.first() == Some(&b'/') {
                (ino, parents) = (ROOT_INO, Vec::new());
            }
            for c in components(&target).rev() {
                todo.push_front(c);
            }
            continue;
        }
        if dirent.file_type == DT_DIR {
            parents.push(ino);
        }
        (ino, file_type) = (dirent.child_inode, dirent.file_type);
    }
    Ok(Some((ino, file_type)))
}

/// A path's components, without empty ones and `.`.
fn components(path: &[u8]) -> impl DoubleEndedIterator<Item = Vec<u8>> + '_ {
    path.split(|&b| b == b'/').filter(|c| !c.is_empty() && *c != b".").map(<[u8]>::to_vec)
}

/// Dirent-key page size for directory scans.
const DIR_PAGE: u32 = 4096;

/// One stored directory entry.
pub struct DirChild {
    pub name: Vec<u8>,
    pub ino: u64,
    /// `DT_REG` / `DT_DIR` / `DT_LNK`.
    pub kind: u8,
}

/// Every child of `dir`, in name order, or `None` past `max` of them.
pub async fn all_children(state: &mut FsState, dir: u64, max: usize) -> Result<Option<Vec<DirChild>>> {
    let mut all = Vec::new();
    let mut from: Vec<u8> = Vec::new();
    loop {
        let (page, resume) = list_children(state, dir, &from, DIR_PAGE).await?;
        all.extend(page);
        if all.len() > max {
            return Ok(None);
        }
        match resume {
            Some(next) => from = next,
            None => return Ok(Some(all)),
        }
    }
}

/// Up to `limit` children of `dir` whose names are `>= from`, in name order,
/// plus where to resume: the successor of the last name SCANNED, or `None`
/// once the scan is exhausted. Resuming from the scan rather than from the
/// last child returned matters when every scanned entry was deleted before
/// its value was read — resuming from the survivors would end the directory
/// there.
///
/// The values arrive in one batched get per partition rather than one
/// round trip per entry. A dirent removed between the key scan and the get
/// is skipped, since the name no longer exists; any other per-entry error
/// fails the call, because a listing that silently drops a live entry is
/// the one answer a caller cannot detect.
pub async fn list_children(
    state: &mut FsState,
    dir: u64,
    from: &[u8],
    limit: u32,
) -> Result<(Vec<DirChild>, Option<Vec<u8>>)> {
    let prefix = key::dirent_prefix(dir);
    let mut start = prefix.clone();
    start.extend_from_slice(from);
    let (keys, has_more) = state.kv_range_page(&prefix, &start, limit).await?;
    let resume = match keys.last() {
        Some(last) if has_more => {
            let (_, name) = key::parse_dirent_key(last).ok_or_else(|| anyhow!("bad dirent key"))?;
            Some(name_successor(name))
        }
        _ => None,
    };
    let children = get_children(state, dir, keys).await?;
    Ok((children, resume))
}

/// The children of `dir` with exactly these names, in the given order,
/// skipping names that do not exist. One batched get.
pub async fn lookup_children(state: &mut FsState, dir: u64, names: &[Vec<u8>]) -> Result<Vec<DirChild>> {
    let keys = names.iter().map(|n| key::dirent_key(dir, n)).collect();
    get_children(state, dir, keys).await
}

async fn get_children(state: &mut FsState, dir: u64, keys: Vec<Vec<u8>>) -> Result<Vec<DirChild>> {
    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let values = state.client.get_many(&refs).await;
    let mut out = Vec::with_capacity(keys.len());
    for (k, v) in keys.iter().zip(values) {
        let Some(v) = v.map_err(|e| anyhow!("KV get dirent: {e}"))? else {
            continue;
        };
        let Some((parent, name)) = key::parse_dirent_key(k) else {
            continue;
        };
        debug_assert_eq!(parent, dir);
        let d: DirentValue = schema::decode_dirent(&v).map_err(|e| anyhow!("{}", e))?;
        out.push(DirChild {
            name: name.to_vec(),
            ino: d.child_inode,
            kind: d.file_type,
        });
    }
    Ok(out)
}

/// The smallest name strictly greater than `name` (range starts are inclusive).
pub fn name_successor(name: &[u8]) -> Vec<u8> {
    let mut next = name.to_vec();
    next.push(0);
    next
}

/// Read every directory entry after `offset`.
pub async fn readdir(state: &mut FsState, ino: u64, offset: i64) -> Result<Vec<ReaddirEntry>> {
    readdir_bounded(state, ino, offset, usize::MAX).await
}

/// Read at most `max` directory entries after `offset`.
///
/// Offsets are positions in name order (`.` = 1, `..` = 2, children from 3),
/// so resuming at an offset has to count the names before it. That count
/// scans keys only; values are fetched just for the entries returned. The
/// FUSE mount passes a bound because the kernel takes one reply buffer per
/// call and asks again from the last offset, so fetching the rest of a large
/// directory on every call would be quadratic.
pub async fn readdir_bounded(
    state: &mut FsState,
    ino: u64,
    offset: i64,
    max: usize,
) -> Result<Vec<ReaddirEntry>> {
    let mut entries = Vec::new();

    if offset <= 0 {
        entries.push(ReaddirEntry {
            ino,
            offset: 1,
            kind: DT_DIR,
            name: ".".into(),
        });
    }
    if offset <= 1 {
        entries.push(ReaddirEntry {
            ino,
            offset: 2,
            kind: DT_DIR,
            name: "..".into(),
        });
    }

    let prefix = key::dirent_prefix(ino);
    // Skip whole pages of names that precede `offset` without fetching values.
    let mut skip = (offset - 2).max(0) as usize;
    let mut index = 0usize;
    let mut from: Vec<u8> = Vec::new();
    while skip > 0 {
        let mut start = prefix.clone();
        start.extend_from_slice(&from);
        let want = skip.min(DIR_PAGE as usize) as u32;
        let (keys, has_more) = state.kv_range_page(&prefix, &start, want).await?;
        let Some(last) = keys.last() else {
            return Ok(entries);
        };
        index += keys.len();
        skip -= keys.len();
        let (_, name) = key::parse_dirent_key(last).ok_or_else(|| anyhow!("bad dirent key"))?;
        from = name_successor(name);
        if !has_more {
            return Ok(entries);
        }
    }

    while entries.len() < max {
        let want = (max - entries.len()).min(DIR_PAGE as usize) as u32;
        let (children, resume) = list_children(state, ino, &from, want).await?;
        for c in children {
            index += 1;
            // SAFETY: names are stored as the OS-encoded bytes they were
            // created from.
            let name = unsafe { std::ffi::OsString::from_encoded_bytes_unchecked(c.name) };
            entries.push(ReaddirEntry {
                ino: c.ino,
                offset: index as i64 + 2,
                kind: c.kind,
                name,
            });
        }
        match resume {
            Some(next) => from = next,
            None => break,
        }
    }

    Ok(entries)
}

/// Before a name is added under `dir`: a file is refused (ENOTDIR; the
/// kernel checks this on a mount, a caller passing raw inode numbers does
/// not). The inode is read only the first time this session meets `dir`
/// (`FsState::known_dirs`); the bytes read are the baseline of the
/// directory's update afterwards, so the check costs no read of its own.
async fn check_parent(state: &mut FsState, dir: u64) -> Result<Option<Vec<u8>>> {
    const KNOWN_DIRS_CAP: usize = 1 << 16;
    if dir == ROOT_INO || state.known_dirs.contains(&dir) {
        return Ok(None);
    }
    let old = state
        .kv_get_opt(&key::inode_key(dir))
        .await?
        .ok_or_else(|| anyhow!("ENOENT: directory {dir}"))?;
    let m = schema::decode_inode_meta(&old).map_err(|e| anyhow!("inode {dir}: {e}"))?;
    if m.mode & S_IFMT != S_IFDIR {
        return Err(anyhow!("ENOTDIR"));
    }
    if state.known_dirs.len() >= KNOWN_DIRS_CAP {
        state.known_dirs.clear();
    }
    state.known_dirs.insert(dir);
    Ok(Some(old))
}

/// One read-modify-write of a directory's inode, compared-and-set against
/// `read` if given, else the bytes read now. `Ok(false)`: another change
/// landed in between.
async fn cas_dir(state: &mut FsState, dir: u64, read: Option<Vec<u8>>, change: &impl Fn(&mut InodeMeta)) -> Result<bool> {
    // Without bytes from the caller, those this mount last saw, if recent: a
    // guess. Losing to one says nothing about a change landing after this one
    // started, so it is tried once more on bytes read now.
    let cached = match read {
        Some(_) => None,
        None => state.dir_attrs.as_ref().and_then(|d| d.borrow().get(dir)).map(|a| a.raw),
    };
    if let Some(guess) = cached {
        if cas_dir_once(state, dir, Some(guess), true, change).await? {
            return Ok(true);
        }
        return cas_dir_once(state, dir, None, false, change).await;
    }
    cas_dir_once(state, dir, read, false, change).await
}

async fn cas_dir_once(
    state: &mut FsState,
    dir: u64,
    read: Option<Vec<u8>>,
    guessed: bool,
    change: &impl Fn(&mut InodeMeta),
) -> Result<bool> {
    let k = key::inode_key(dir);
    let old = match read {
        Some(b) => b,
        None => state.kv_get_opt(&k).await?.ok_or_else(|| anyhow!("ENOENT: directory {dir}"))?,
    };
    let mut meta = schema::decode_inode_meta(&old).map_err(|e| anyhow!("inode {dir}: {e}"))?;
    let (nlink, stored) = (meta.nlink, (meta.ctime_secs, meta.ctime_nsecs));
    change(&mut meta);
    // Never below the stored ctime; a count change after it, whatever the
    // clock.
    let floor = if meta.nlink != nlink { crate::meta::link_ctime_after(stored) } else { stored };
    if (meta.ctime_secs, meta.ctime_nsecs) < floor {
        (meta.ctime_secs, meta.ctime_nsecs) = floor;
    }
    let new = schema::encode_inode_meta(&meta);
    if new == old && !guessed {
        return Ok(true);
    }
    let swapped = match crate::dir_lease::compare_put(state, dir, &k, Some(&old), Some(bytes::Bytes::copy_from_slice(&new))).await {
        Ok(s) => s,
        Err(e) => {
            // It may have landed unseen.
            if let Some(d) = &state.dir_attrs {
                d.borrow_mut().forget(dir);
            }
            return Err(e);
        }
    };
    if swapped {
        if let Some(d) = &state.dir_attrs {
            d.borrow_mut().put(dir, meta.clone(), new.clone());
        }
        crate::meta::remember_stored(state, dir, new);
        if let Some(is) = state.inodes.get_mut(&dir) {
            is.meta = meta;
        }
    } else if let Some(d) = &state.dir_attrs {
        d.borrow_mut().forget(dir);
    }
    Ok(swapped)
}

/// Changes a directory's inode until the change lands, so two clients
/// changing one directory (a subdirectory's link) do not lose each other's
/// update. Each lost race means another change landed; after one this client
/// waits a random time in `0..window`, the window doubling from 100 µs to
/// 1 ms, so clients hammering one directory stop colliding. Callers have
/// already changed a name — the commit point — so a failed read or write is
/// logged, not returned: the count is then off (stat's nlink), nothing is
/// unreachable. The first try compares against `read` if given.
pub(crate) async fn update_dir(state: &mut FsState, dir: u64, mut read: Option<Vec<u8>>, change: impl Fn(&mut InodeMeta)) {
    let mut window_us: u64 = 100;
    loop {
        match cas_dir(state, dir, read.take(), &change).await {
            Ok(true) => return,
            Ok(false) => {
                compio::time::sleep(Duration::from_micros(jitter(window_us))).await;
                window_us = (window_us * 2).min(1_000);
            }
            Err(e) => {
                tracing::warn!(dir, error = %e, "directory inode not updated after a name change");
                return;
            }
        }
    }
}

/// A random number in `0..n`.
fn jitter(n: u64) -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_nanos());
    h.finish() % n.max(1)
}

/// Sets a directory's mtime and ctime to now, unless its mtime already falls
/// in the current wall-clock second: a burst of creates in one directory then
/// does not put a write of it — a compare-and-set on its one busy key — on
/// every create. Directory times thus have one-second resolution, as on a
/// filesystem with 1 s timestamps: a change in a later second always moves
/// them. One try on bytes read (a cached guess that loses is retried on bytes
/// read then, inside `cas_dir`): losing that race is fine, the change that won
/// landed after this one started; so is comparing against `read`, read before it.
pub(crate) async fn touch_dir_mtime(state: &mut FsState, dir: u64, read: Option<Vec<u8>>) {
    let (s, ns) = now_ts();
    if state.dir_attrs.as_ref().and_then(|d| d.borrow().mtime_secs(dir)) == Some(s) {
        return;
    }
    let r = cas_dir(state, dir, read, &|m: &mut InodeMeta| {
        if m.mtime_secs != s {
            m.mtime_secs = s;
            m.mtime_nsecs = ns;
            m.ctime_secs = s;
            m.ctime_nsecs = ns;
        }
    })
    .await;
    if let Err(e) = r {
        tracing::warn!(dir, error = %e, "directory mtime not updated");
    }
}

fn touch(m: &mut InodeMeta) {
    let (s, ns) = now_ts();
    m.mtime_secs = s;
    m.mtime_nsecs = ns;
    m.ctime_secs = s;
    m.ctime_nsecs = ns;
}

/// A directory's link count moved by `delta`, never below its own two.
fn add_links(m: &mut InodeMeta, delta: i64) {
    m.nlink = (m.nlink as i64 + delta).max(2) as u32;
}

/// Writes a new inode and publishes it under `parent/name` only if the name
/// is free: of two clients creating one name, one wins and the other gets
/// EEXIST and removes the inode it wrote.
async fn create_child(
    state: &mut FsState,
    parent: u64,
    name: &OsStr,
    meta: InodeMeta,
    file_type: u8,
) -> Result<u64> {
    let ino = alloc_inode(state).await?;
    create_child_at(state, parent, name, meta, file_type, ino).await?;
    Ok(ino)
}

async fn create_child_at(
    state: &mut FsState,
    parent: u64,
    name: &OsStr,
    meta: InodeMeta,
    file_type: u8,
    ino: u64,
) -> Result<()> {
    // No existence check first: the create-only publish decides, and the
    // kernel looked the name up before asking.
    let dk = key::dirent_key(parent, name.as_encoded_bytes());
    // The lease first: a directory gone or busy refuses before any write.
    crate::dir_lease::mutate(state, parent).await?;
    put_new_inode(state, ino, &meta).await?;
    let dv = schema::encode_dirent(&DirentValue { child_inode: ino, file_type });
    let created = match crate::dir_lease::compare_put(state, parent, &dk, None, Some(bytes::Bytes::copy_from_slice(&dv))).await {
        Ok(c) => c,
        // Nothing names the inode.
        Err(e) if crate::dir_lease::not_written(&e) => {
            if let Err(d) = state.kv_delete(&key::inode_key(ino)).await {
                tracing::warn!(ino, error = %d, "inode of a refused create not deleted");
            }
            return Err(e);
        }
        Err(e) => return Err(e),
    };
    if !created {
        state.kv_delete(&key::inode_key(ino)).await?;
        return Err(anyhow!("EEXIST"));
    }
    Ok(())
}

/// Create a directory. Returns `(ino, meta)` — the FUSE layer converts to
/// `FileAttr` at the reply boundary (M1).
pub async fn mkdir(
    state: &mut FsState,
    parent: u64,
    name: &OsStr,
    mode: u32,
) -> Result<(u64, InodeMeta)> {
    mkdir_by(state, parent, name, mode, crate::meta::Creator::Process).await
}

/// `mkdir` of a directory owned by `by`.
pub async fn mkdir_by(state: &mut FsState, parent: u64, name: &OsStr, mode: u32, by: crate::meta::Creator) -> Result<(u64, InodeMeta)> {
    let (uid, gid, mode) = crate::meta::new_owner(state, parent, by, mode, true).await?;
    let meta = new_dir_meta(mode, uid, gid);
    let read = check_parent(state, parent).await?;
    let ino = create_child(state, parent, name, meta.clone(), DT_DIR).await?;
    state.known_dirs.insert(ino);
    update_dir(state, parent, read, |m| {
        add_links(m, 1);
        touch(m);
    })
    .await;
    *state.lookup_count.entry(ino).or_insert(0) += 1;
    Ok((ino, meta))
}

/// Create an empty regular file. Returns `(ino, meta)` — the FUSE layer
/// converts to `FileAttr` and drives the open-lease at the reply boundary;
/// the PyO3 `autumn.Fs` binding uses the plain `(ino, meta)` directly
/// (M2). This is the single source of the file-create KV steps
/// (`dispatch.rs` Create calls it, then layers on lease acquire + the
/// FUSE-runtime `InodeState` cache) — no drift between the two front-ends.
///
/// NOTE: does NOT acquire a lease and does NOT seed the runtime `InodeState`
/// cache; those are front-end concerns (fuse Open semantics / M4 facade
/// lease-on-open).
pub async fn create(
    state: &mut FsState,
    parent: u64,
    name: &OsStr,
    mode: u32,
) -> Result<(u64, InodeMeta)> {
    let ino = alloc_inode(state).await?;
    Ok((ino, create_at(state, parent, name, mode, ino).await?))
}

/// `create` as inode `ino`, which the caller allocated (`meta::alloc_inode`)
/// so it can take the inode's lease while the inode is written.
pub async fn create_at(state: &mut FsState, parent: u64, name: &OsStr, mode: u32, ino: u64) -> Result<InodeMeta> {
    create_at_by(state, parent, name, mode, ino, crate::meta::Creator::Process).await
}

/// `create_at` of a file owned by `by`.
pub async fn create_at_by(state: &mut FsState, parent: u64, name: &OsStr, mode: u32, ino: u64, by: crate::meta::Creator) -> Result<InodeMeta> {
    let (uid, gid, mode) = crate::meta::new_owner(state, parent, by, mode, false).await?;
    let mut meta = new_file_meta(mode, uid, gid);
    // Striped from the first byte: even a one-unit file then lands on its own
    // lane, not with every other small file on lane 0.
    meta.stripe = Some(crate::schema::FileStripe::for_new_file(&crate::geom::declared(state).await?, ino));
    let read = check_parent(state, parent).await?;
    create_child_at(state, parent, name, meta.clone(), DT_REG, ino).await?;
    touch_dir_mtime(state, parent, read).await;
    *state.lookup_count.entry(ino).or_insert(0) += 1;
    Ok(meta)
}

/// Longest symbolic link target (Linux's PATH_MAX, counting its NUL).
pub const MAX_SYMLINK_TARGET: usize = 4095;

/// Create a symbolic link `parent/name` → `target`. The target is stored as
/// given, never checked or resolved. Like `create`, publishing the name is
/// create-only.
pub async fn symlink(state: &mut FsState, parent: u64, name: &OsStr, target: &[u8]) -> Result<(u64, InodeMeta)> {
    symlink_by(state, parent, name, target, crate::meta::Creator::Process).await
}

/// `symlink` owned by `by`.
pub async fn symlink_by(state: &mut FsState, parent: u64, name: &OsStr, target: &[u8], by: crate::meta::Creator) -> Result<(u64, InodeMeta)> {
    if target.is_empty() {
        return Err(anyhow!("ENOENT: empty symbolic link target"));
    }
    if target.len() > MAX_SYMLINK_TARGET || target.contains(&0) {
        return Err(anyhow!("ENAMETOOLONG: symbolic link target"));
    }
    let (uid, gid, _) = crate::meta::new_owner(state, parent, by, 0o777, false).await?;
    let meta = new_symlink_meta(target, uid, gid);
    let read = check_parent(state, parent).await?;
    let ino = create_child(state, parent, name, meta.clone(), DT_LNK).await?;
    touch_dir_mtime(state, parent, read).await;
    *state.lookup_count.entry(ino).or_insert(0) += 1;
    Ok((ino, meta))
}

/// A symbolic link's target. EINVAL for any other inode, as readlink(2).
pub async fn readlink(state: &mut FsState, ino: u64) -> Result<Vec<u8>> {
    let meta = get_inode(state, ino).await?;
    match meta.symlink_target {
        Some(t) if meta.mode & S_IFMT == S_IFLNK => Ok(t),
        _ => Err(anyhow!("EINVAL: inode {ino} is not a symbolic link")),
    }
}

/// Remove a directory (must be empty). Its EXCLUSIVE is held from before the
/// check that it is empty until its inode is gone: a name created in it
/// meanwhile (under its DIR_MUTATE) is refused until then, and asked again
/// finds the directory gone.
pub async fn rmdir(state: &mut FsState, parent: u64, name: &OsStr) -> Result<()> {
    let dk = key::dirent_key(parent, name.as_encoded_bytes());
    let mut removed = None;
    for _ in 0..8 {
        let v = state.kv_get_opt(&dk).await?.ok_or_else(|| anyhow!("ENOENT"))?;
        let dirent: DirentValue = schema::decode_dirent(&v).map_err(|e| anyhow!("{}", e))?;
        if dirent.file_type != DT_DIR {
            return Err(anyhow!("ENOTDIR"));
        }
        // Not empty is final without a lease; empty is checked again under
        // EXCLUSIVE. The parent's lease first, so the name goes without a
        // wait while the EXCLUSIVE (not renewed) is held.
        if !is_empty_dir(state, dirent.child_inode).await? {
            return Err(anyhow!("ENOTEMPTY"));
        }
        let _using = crate::dir_lease::pin(state, &[parent]);
        crate::dir_lease::mutate(state, parent).await?;
        // Gone meanwhile: the name is read again.
        let Some(x) = crate::dir_lease::exclusive(state, dirent.child_inode).await? else { continue };
        let done = remove_empty_dir(state, parent, &dk, &v, dirent.child_inode, x).await;
        crate::dir_lease::give_back(state, dirent.child_inode).await;
        // Only the name as read: one renamed or replaced meanwhile is not
        // ours to remove, nor is its inode.
        if done? {
            removed = Some(dirent);
            break;
        }
    }
    removed.ok_or_else(|| anyhow!("EBUSY: the name kept changing"))?;
    update_dir(state, parent, None, |m| {
        add_links(m, -1);
        touch(m);
    })
    .await;
    Ok(())
}

/// Under `dir`'s EXCLUSIVE `x`: removes the name `dk` (holding `v`) of the
/// empty directory `dir`, then its inode. `Ok(false)`: the name changed.
async fn remove_empty_dir(state: &mut FsState, parent: u64, dk: &[u8], v: &[u8], dir: u64, x: crate::ino_lease::InoLease) -> Result<bool> {
    if !is_empty_dir(state, dir).await? {
        return Err(anyhow!("ENOTEMPTY"));
    }
    empty_dir_test_hold().await;
    if !remove_name(state, parent, dk, v).await? {
        return Ok(false);
    }
    forget_dir(state, dir);
    // After the commit point (the name is gone): a failure leaks the inode.
    if let Err(e) = state.client.delete(&key::inode_key(dir), WriteOptions::fenced(x)).await {
        tracing::warn!(ino = dir, error = %e, "removed directory's inode not deleted");
    }
    Ok(true)
}

/// Test-only: while set, a removal of an empty directory stops right after
/// the check that it is empty (`EMPTY_DIR_TEST_HELD` says one did).
#[doc(hidden)]
pub static EMPTY_DIR_TEST_HOLD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
#[doc(hidden)]
pub static EMPTY_DIR_TEST_HELD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

async fn empty_dir_test_hold() {
    use std::sync::atomic::Ordering::Relaxed;
    while EMPTY_DIR_TEST_HOLD.load(Relaxed) {
        EMPTY_DIR_TEST_HELD.store(true, Relaxed);
        compio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub(crate) async fn is_empty_dir(state: &mut FsState, dir: u64) -> Result<bool> {
    let prefix = key::dirent_prefix(dir);
    Ok(state.kv_range_keys(&prefix, &prefix, 1).await?.is_empty())
}

/// Drops what this session cached of a removed directory.
fn forget_dir(state: &mut FsState, dir: u64) {
    state.inodes.remove(&dir);
    state.known_dirs.remove(&dir);
    if let Some(d) = &state.dir_attrs {
        d.borrow_mut().forget(dir);
    }
}

/// Unlink a file or symbolic link (drop one name; reap data when it becomes
/// unreachable). Single source of the file-unlink KV steps — `dispatch.rs`
/// Unlink calls this (M2), as does the PyO3 `autumn.Fs` binding.
///
/// UNLINK-1: the `nlink == 0` transition removes the inode's extents through
/// `extent::remove_unreachable_inode` (tombstoned so a crash mid-removal is
/// replayed at next mount rather than leaking data KVs forever).
pub async fn unlink(state: &mut FsState, parent: u64, name: &OsStr) -> Result<()> {
    unlink_read(state, parent, name, None).await
}

/// `unlink`, starting from the entry the caller just read.
pub async fn unlink_read(state: &mut FsState, parent: u64, name: &OsStr, mut read: Option<Entry>) -> Result<()> {
    let dk = key::dirent_key(parent, name.as_encoded_bytes());
    // Remove the name as read, then decrement nlink: a name another client
    // replaced meanwhile names an inode this unlink must not count down.
    let mut removed = None;
    for _ in 0..8 {
        let v = match read.take() {
            Some(e) => e.raw,
            None => state.kv_get_opt(&dk).await?.ok_or_else(|| anyhow!("ENOENT"))?,
        };
        let dirent: DirentValue = schema::decode_dirent(&v).map_err(|e| anyhow!("{}", e))?;
        if dirent.file_type == DT_DIR {
            return Err(anyhow!("EISDIR"));
        }
        if remove_name(state, parent, &dk, &v).await? {
            removed = Some(dirent);
            break;
        }
    }
    let dirent = removed.ok_or_else(|| anyhow!("EBUSY: the name kept changing"))?;
    if change_links(state, dirent.child_inode, -1).await?.nlink == 0 {
        // The inode just became UNREACHABLE — remove its data under an intent
        // tombstone so a crash mid-removal is replayed at next mount instead
        // of leaking the extents forever.
        crate::extent::remove_unreachable_inode(state, dirent.child_inode).await?;
    }
    touch_dir_mtime(state, parent, None).await;
    Ok(())
}

/// Deletes the name `dk` in `dir` if it still holds `v`.
async fn remove_name(state: &mut FsState, dir: u64, dk: &[u8], v: &[u8]) -> Result<bool> {
    crate::dir_lease::compare_put(state, dir, dk, Some(v), None).await
}

/// Add a name to a regular file. The directory entry is create-only so two
/// manifest publishers cannot replace each other's winning inode.
///
/// Persist the reference count before the name: a crash between those writes
/// leaks a reference instead of letting unlink of the old name destroy a
/// published file. Like existing rename/unlink this is not a multi-key txn.
/// The count moves by compare-and-set, and an inode whose last name another
/// session just dropped is refused (ENOENT) rather than named again.
pub async fn link(state: &mut FsState, ino: u64, parent: u64, name: &OsStr) -> Result<InodeMeta> {
    let inode = get_inode(state, ino).await?;
    if inode.mode & S_IFMT != S_IFREG {
        return Err(anyhow!("EPERM"));
    }
    let read = check_parent(state, parent).await?;
    let key = key::dirent_key(parent, name.as_encoded_bytes());
    if state.kv_get_opt(&key).await?.is_some() {
        return Err(anyhow!("EEXIST"));
    }
    // The lease first: a directory gone or busy refuses before the count moves.
    crate::dir_lease::mutate(state, parent).await?;
    let inode = change_links(state, ino, 1).await?;
    let value = schema::encode_dirent(&DirentValue {
        child_inode: ino,
        file_type: DT_REG,
    });
    let created = match crate::dir_lease::compare_put(state, parent, &key, None, Some(bytes::Bytes::copy_from_slice(&value))).await {
        Ok(c) => c,
        // No name was added: the count goes back.
        Err(e) if crate::dir_lease::not_written(&e) => {
            if change_links(state, ino, -1).await?.nlink == 0 {
                crate::extent::remove_unreachable_inode(state, ino).await?;
            }
            return Err(e);
        }
        Err(e) => return Err(e),
    };
    if !created {
        // A retry after a lost ACK can see our own inode. Never decrement a
        // reference whose publication might already have succeeded.
        if state.kv_get_opt(&key).await?.as_deref() != Some(value.as_slice()) {
            // Another session's unlink may have dropped the name this
            // link counted on meanwhile.
            if change_links(state, ino, -1).await?.nlink == 0 {
                crate::extent::remove_unreachable_inode(state, ino).await?;
            }
            return Err(anyhow!("EEXIST"));
        }
    }
    touch_dir_mtime(state, parent, read).await;
    *state.lookup_count.entry(ino).or_insert(0) += 1;
    Ok(inode)
}

/// What a rename of `source` onto a name holding `target` does.
enum Onto {
    Free,
    Replace(DirentValue),
    /// Both names already name the source's inode.
    Same,
}

/// The EXCLUSIVE a rename holds on the empty directory it replaces.
type Replacing = Option<(u64, crate::ino_lease::InoLease)>;

/// The new name may hold nothing, a file (a file replaces it) or an empty
/// directory (a directory replaces it); anything else is refused. A directory
/// is checked empty under its EXCLUSIVE (`replacing`, held until the rename
/// ends), so nothing is created in it before it is gone.
async fn rename_onto(state: &mut FsState, source: &DirentValue, target: Option<&[u8]>, replacing: &mut Replacing) -> Result<Onto> {
    let Some(tv) = target else { return Ok(Onto::Free) };
    let t = schema::decode_dirent(tv).map_err(|e| anyhow!("{}", e))?;
    // POSIX: two names of one inode (or one path twice) is a no-op
    // (treating the source as a replaced target would destroy its data).
    if t.child_inode == source.child_inode {
        return Ok(Onto::Same);
    }
    match (source.file_type == DT_DIR, t.file_type == DT_DIR) {
        (true, false) => Err(anyhow!("ENOTDIR")),
        (false, true) => Err(anyhow!("EISDIR")),
        (true, true) => {
            // Not empty is final without a lease.
            if !is_empty_dir(state, t.child_inode).await? {
                return Err(anyhow!("ENOTEMPTY"));
            }
            if replacing.is_some_and(|(d, _)| d != t.child_inode) {
                let (d, _) = replacing.take().expect("checked");
                crate::dir_lease::give_back(state, d).await;
            }
            if replacing.is_none() {
                // Removed meanwhile: the name no longer holds it, which the
                // compare-and-set of the new name finds.
                let Some(x) = crate::dir_lease::exclusive(state, t.child_inode).await? else { return Ok(Onto::Free) };
                *replacing = Some((t.child_inode, x));
            }
            if is_empty_dir(state, t.child_inode).await? {
                empty_dir_test_hold().await;
                Ok(Onto::Replace(t))
            } else {
                Err(anyhow!("ENOTEMPTY"))
            }
        }
        (false, false) => Ok(Onto::Replace(t)),
    }
}

/// Rename a file or directory; see `rename_onto` for what the new name may
/// hold. Both names are compared-and-set against what was checked: the old
/// name is removed first (a crash in between loses the name, never leaves
/// two names on one link count), and a new name another client changed
/// meanwhile is checked again before it is replaced.
pub async fn rename(
    state: &mut FsState,
    old_parent: u64,
    old_name: &OsStr,
    new_parent: u64,
    new_name: &OsStr,
) -> Result<()> {
    let mut replacing = None;
    let r = rename_holding(state, old_parent, old_name, new_parent, new_name, &mut replacing).await;
    if let Some((d, _)) = replacing {
        crate::dir_lease::give_back(state, d).await;
    }
    r
}

async fn rename_holding(
    state: &mut FsState,
    old_parent: u64,
    old_name: &OsStr,
    new_parent: u64,
    new_name: &OsStr,
    replacing: &mut Replacing,
) -> Result<()> {
    let old_dk = key::dirent_key(old_parent, old_name.as_encoded_bytes());
    let new_dk = key::dirent_key(new_parent, new_name.as_encoded_bytes());
    let new_read = check_parent(state, new_parent).await?;
    // Both directories' leases before the old name goes: held (and kept from
    // the idle release while this runs), neither can be removed under the
    // move.
    let _using = crate::dir_lease::pin(state, &[old_parent, new_parent]);
    crate::dir_lease::mutate(state, old_parent).await?;
    crate::dir_lease::mutate(state, new_parent).await?;
    let mut removed = None;
    for _ in 0..8 {
        let v = state.kv_get_opt(&old_dk).await?.ok_or_else(|| anyhow!("ENOENT"))?;
        let source: DirentValue = schema::decode_dirent(&v).map_err(|e| anyhow!("{}", e))?;
        let target = state.kv_get_opt(&new_dk).await?;
        if let Onto::Same = rename_onto(state, &source, target.as_deref(), replacing).await? {
            return Ok(());
        }
        let removed_now = match remove_name(state, old_parent, &old_dk, &v).await {
            Ok(r) => r,
            // Nothing written: the old name is where it was.
            Err(e) if crate::dir_lease::not_written(&e) => return Err(e),
            Err(e) => return Err(anyhow!("rename: {e}; inode {} may have no name", source.child_inode)),
        };
        if removed_now {
            removed = Some((v, source));
            break;
        }
    }
    let Some((v, source)) = removed else {
        return Err(anyhow!("EBUSY: the old name kept changing"));
    };
    let gone = |e| anyhow!("rename: {e}; inode {} may have no name", source.child_inode);
    for _ in 0..8 {
        let target = state.kv_get_opt(&new_dk).await.map_err(gone)?;
        let replaced = match rename_onto(state, &source, target.as_deref(), replacing).await {
            Ok(Onto::Free) => None,
            Ok(Onto::Replace(t)) => Some(t),
            // Refused now, or the new name came to name the source too: the
            // old name goes back.
            r @ (Ok(Onto::Same) | Err(_)) => {
                if !crate::dir_lease::compare_put_settled(state, old_parent, &old_dk, None, &v).await.map_err(gone)? {
                    return Err(gone(anyhow!("its name was taken while it was being moved")));
                }
                return r.map(drop);
            }
        };
        match crate::dir_lease::compare_put_settled(state, new_parent, &new_dk, target.as_deref(), &v).await {
            Ok(true) => {}
            Ok(false) => continue,
            // Not published: the old name goes back.
            Err(e) if crate::dir_lease::not_written(&e) => {
                if !crate::dir_lease::compare_put_settled(state, old_parent, &old_dk, None, &v).await.map_err(gone)? {
                    return Err(gone(anyhow!("its name was taken while it was being moved")));
                }
                return Err(e);
            }
            Err(e) => return Err(gone(e)),
        }
        let x = replacing.map(|(_, x)| x);
        return finish_rename(state, old_parent, new_parent, new_read, source.file_type == DT_DIR, replaced, x).await;
    }
    // Every try lost to a definite conflict, so nothing was published.
    if !crate::dir_lease::compare_put_settled(state, old_parent, &old_dk, None, &v).await.map_err(gone)? {
        return Err(gone(anyhow!("its name was taken while it was being moved")));
    }
    Err(anyhow!("EBUSY: the new name kept changing"))
}

/// Test-only failpoint for the next `compare_put_settled` attempt:
/// `SETTLE_TEST_UNSENT` reports its outcome unknown without sending it;
/// `SETTLE_TEST_LANDS_LATE` does the same, then sends it after the re-read,
/// just before the next attempt — a copy held up behind a slow append.
#[doc(hidden)]
pub static SETTLE_TEST_FAULT: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);
#[doc(hidden)]
pub const SETTLE_TEST_UNSENT: u8 = 1;
#[doc(hidden)]
pub const SETTLE_TEST_LANDS_LATE: u8 = 2;
/// Set when a `SETTLE_TEST_LANDS_LATE` copy was sent and landed.
#[doc(hidden)]
pub static SETTLE_TEST_LATE_LANDED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// A KV compare-and-set's error: the text says why (errno mapping reads it),
/// and the chain keeps the `AutumnError` (a lease refusal is told apart by it).
pub(crate) fn kv_compare_put_error(e: autumn_client::AutumnError) -> anyhow::Error {
    let text = format!("KV compare_put: {e}");
    anyhow::Error::new(e).context(text)
}

/// Compare-and-sets the name `dk` from `expected` to `value`, settling an
/// unknown outcome by reading again: `value` means it landed; `expected`
/// means it has not, and the same compare-and-set goes again (of copies
/// expecting the same bytes at most one lands); anything else means it did
/// not and cannot. Once an attempt was unknown, a later attempt's refusal
/// is settled the same way: it may have been refused by the earlier copy.
/// This holds while no other session writes the name in the window; one
/// that does can make the read-back mislead (fs CLAUDE.md, rename).
/// `unsure` is the caller's: an attempt it carries in as unknown (one made
/// before a lease was asked for again) is settled the same way.
pub async fn compare_put_settled(
    client: &autumn_client::ClusterClient,
    dk: &[u8],
    expected: Option<&[u8]>,
    value: &[u8],
    opts: WriteOptions,
    unsure: &mut bool,
) -> Result<bool> {
    use std::sync::atomic::Ordering::Relaxed;
    let mut held = false;
    for _ in 0..8 {
        if std::mem::take(&mut held) {
            let landed = client.compare_put(dk, expected, Some(bytes::Bytes::copy_from_slice(value)), opts.clone()).await.map_err(kv_compare_put_error)?;
            SETTLE_TEST_LATE_LANDED.store(landed, Relaxed);
        }
        let fault = match SETTLE_TEST_FAULT.load(Relaxed) {
            0 => 0,
            _ => SETTLE_TEST_FAULT.swap(0, Relaxed),
        };
        let sent = if fault != 0 {
            held = fault == SETTLE_TEST_LANDS_LATE;
            Err(autumn_client::AutumnError::OutcomeUnknown("not sent (test)".into()))
        } else {
            client.compare_put(dk, expected, Some(bytes::Bytes::copy_from_slice(value)), opts.clone()).await
        };
        match sent {
            Ok(true) => return Ok(true),
            Ok(false) if !*unsure => return Ok(false),
            Ok(false) | Err(autumn_client::AutumnError::OutcomeUnknown(_)) => {
                *unsure = true;
                let now = client.get(dk).await.map_err(|e| anyhow!("KV get: {e}"))?;
                if now.as_deref() == Some(value) {
                    return Ok(true);
                }
                if now.as_deref() != expected {
                    return Ok(false);
                }
            }
            Err(e) => return Err(kv_compare_put_error(e)),
        }
    }
    Err(anyhow!("outcome unknown: the name never settled"))
}

/// After the new name points at the source — the commit point: removes what
/// it replaced and updates both parents. A failure here is logged; it leaks
/// what was replaced, the rename has happened.
async fn finish_rename(
    state: &mut FsState,
    old_parent: u64,
    new_parent: u64,
    new_read: Option<Vec<u8>>,
    moved_dir: bool,
    replaced: Option<DirentValue>,
    replacing: Option<crate::ino_lease::InoLease>,
) -> Result<()> {
    let mut replaced_dir = false;
    match replaced {
        Some(t) if t.file_type == DT_DIR => {
            // Checked empty under its EXCLUSIVE; nothing else names it now.
            forget_dir(state, t.child_inode);
            let x = replacing.expect("a replaced directory is held EXCLUSIVE");
            if let Err(e) = state.client.delete(&key::inode_key(t.child_inode), WriteOptions::fenced(x)).await {
                tracing::warn!(ino = t.child_inode, error = %e, "replaced directory's inode not deleted");
            }
            replaced_dir = true;
        }
        // UNLINK-1: rename-over drops the target file's name. Its data goes
        // through the same tombstoned removal as unlink, AFTER the dirent
        // overwrite above (the unreachability point — a tombstone for a
        // still-reachable inode would let the sweep destroy a live file).
        Some(t) => {
            let dropped = async {
                if change_links(state, t.child_inode, -1).await?.nlink == 0 {
                    crate::extent::remove_unreachable_inode(state, t.child_inode).await?;
                }
                anyhow::Ok(())
            }
            .await;
            if let Err(e) = dropped {
                tracing::warn!(ino = t.child_inode, error = %e, "replaced file's name not dropped from its inode");
            }
        }
        None => {}
    }

    // A moved directory's `..` leaves one parent for the other; a replaced
    // directory's leaves the new parent.
    let moved = moved_dir as i64;
    let lost = replaced_dir as i64;
    if old_parent == new_parent {
        update_dir(state, old_parent, new_read, |m| {
            add_links(m, -lost);
            touch(m);
        })
        .await;
    } else {
        update_dir(state, old_parent, None, |m| {
            add_links(m, -moved);
            touch(m);
        })
        .await;
        update_dir(state, new_parent, new_read, |m| {
            add_links(m, moved - lost);
            touch(m);
        })
        .await;
    }
    Ok(())
}

// M1: `dt_to_filetype` moved to `attr.rs` (fuse-gated reply
// boundary) — readdir entries carry the raw `DT_*` byte now.
