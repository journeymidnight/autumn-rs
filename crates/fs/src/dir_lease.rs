//! Directory leases (partition-server CLAUDE.md, "Leases issued by this
//! partition"). Every change of a directory's entries, and of its inode
//! (links, times), is written under the directory's DIR_MUTATE: many holders
//! at once, at the name's version. A delegation or an EXCLUSIVE granted after
//! it moves the version, so a write made under an older one is refused; this
//! session then asks again and writes once more (the write is a
//! compare-and-set, so the name's state decides again). Removing a directory
//! takes its EXCLUSIVE first, so nothing is created in it between the check
//! that it is empty and its removal.
//!
//! A held DIR_MUTATE is a slot in `held_leases` (renewed by the heartbeat,
//! dropped when not held), with its last use in `dir_leases`; a slot unused
//! for `IDLE` is released by the heartbeat task.

use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};
use autumn_client::lease::{Grant, Pending, Want};
use autumn_client::{AutumnError, WriteOptions};
use autumn_rpc::lease_rpc::{MODE_DIR_DELEG, MODE_DIR_MUTATE, MODE_EXCLUSIVE};

use crate::ino_lease::{self, InoLease};
use crate::key;
use crate::state::{FsState, FuseLease};

/// A DIR_MUTATE unused this long is given back.
pub const IDLE: Duration = Duration::from_secs(5);

/// Between asks while another client holds the directory's EXCLUSIVE (a
/// removal, a settlement) or its DIR_MUTATE (asking for EXCLUSIVE).
const BUSY_AGAIN: Duration = Duration::from_millis(50);

fn budget(state: &FsState) -> Duration {
    state.client.rpc_timeout().unwrap_or(Duration::from_secs(30))
}

/// The lease this session writes `dir`'s entries under: its delegation or
/// its DIR_MUTATE, asked for when it holds neither. ENOENT when `dir` is
/// gone.
pub async fn mutate(state: &mut FsState, dir: u64) -> Result<InoLease> {
    if let Some(l) = held(state, dir) {
        return Ok(l);
    }
    let want = Want { with_value: true, pending_suffix: vec![key::INTENT_SUFFIX], ..Want::new(ino_lease::name(dir), MODE_DIR_MUTATE) };
    // Twice: once more after settling what the first answer found.
    for settled in [false, true] {
        let version = match ask(state, dir, want.clone()).await? {
            Asked::Granted(v) => v,
            Asked::Gone => return Err(anyhow!("ENOENT: directory {dir}")),
            Asked::Settle(p) if p.keys.is_empty() && p.partial => match held_after_split_read(state, dir).await? {
                Some(v) => v,
                None if !settled => {
                    settle(state, dir).await?;
                    continue;
                }
                None => return Err(unsettled(dir)),
            },
            Asked::Settle(_) if !settled => {
                settle(state, dir).await?;
                continue;
            }
            Asked::Settle(_) => return Err(unsettled(dir)),
        };
        state.held_leases.borrow_mut().insert(
            dir,
            FuseLease { writer_refs: 0, reader_refs: 0, mode: MODE_DIR_MUTATE, lease_epoch: version, revoked: false },
        );
        state.dir_leases.borrow_mut().insert(dir, Instant::now());
        state.dir_granted.borrow_mut().insert(dir, Instant::now());
        return Ok(InoLease { ino: dir, lease_epoch: version });
    }
    unreachable!("the second pass returns")
}

/// The range is split across partitions: `dir`'s DIR_MUTATE held without
/// the partition's read, then the records read whole here. The grant waited
/// for every word given on an older version to be taken back, so nothing an
/// earlier holder sent can land after this read. `None` (given back): there
/// are records to settle.
async fn held_after_split_read(state: &mut FsState, dir: u64) -> Result<Option<u64>> {
    let want = Want { with_value: true, ..Want::new(ino_lease::name(dir), MODE_DIR_MUTATE) };
    let v = match ask(state, dir, want).await? {
        Asked::Granted(v) => v,
        Asked::Gone => return Err(anyhow!("ENOENT: directory {dir}")),
        Asked::Settle(_) => return Ok(None),
    };
    // Held at the partition but not here yet: given back on any error, or
    // it holds removals off until it lapses.
    match has_intents(state, dir).await {
        Ok(false) => Ok(Some(v)),
        Ok(true) => {
            give_back(state, dir).await;
            Ok(None)
        }
        Err(e) => {
            give_back(state, dir).await;
            Err(e)
        }
    }
}

/// Settles `dir`'s intent records under its EXCLUSIVE (taken and given back
/// here; `exclusive` settles what it finds).
pub async fn settle(state: &mut FsState, dir: u64) -> Result<()> {
    if exclusive(state, dir).await?.is_none() {
        return Err(anyhow!("ENOENT: directory {dir}"));
    }
    give_back(state, dir).await;
    Ok(())
}

fn unsettled(dir: u64) -> anyhow::Error {
    anyhow!("EIO: directory {dir} has intent records left to settle")
}

/// The delegation or DIR_MUTATE this session holds on `dir`, its last use
/// moved to now.
fn held(state: &FsState, dir: u64) -> Option<InoLease> {
    let held = state.held_leases.borrow();
    let l = held.get(&dir).filter(|l| !l.revoked && matches!(l.mode, MODE_DIR_MUTATE | MODE_DIR_DELEG))?;
    state.dir_leases.borrow_mut().insert(dir, Instant::now());
    Some(InoLease { ino: dir, lease_epoch: l.lease_epoch })
}

/// A write under `dir`'s lease at `epoch` was refused: forget that lease,
/// so the next `mutate` asks again. A slot granted since (another shard
/// asked again, or a delegation came) is left: the refusal was for the
/// version before it.
pub fn forget_if(state: &FsState, dir: u64, epoch: u64) {
    let current = state.held_leases.borrow().get(&dir).map(|l| l.lease_epoch);
    if current == Some(epoch) {
        forget(state, dir);
    }
}

/// Forget `dir`'s DIR_MUTATE or delegation slot.
pub fn forget(state: &FsState, dir: u64) {
    let mut held = state.held_leases.borrow_mut();
    // A delegation refused too: the version moved past it.
    if held.get(&dir).is_some_and(|l| matches!(l.mode, MODE_DIR_MUTATE | MODE_DIR_DELEG)) {
        held.remove(&dir);
    }
    state.dir_leases.borrow_mut().remove(&dir);
    state.dir_granted.borrow_mut().remove(&dir);
}

enum Asked {
    Granted(u64),
    Gone,
    Settle(Pending),
}

/// Asks until granted, the name is gone, or keys are pending. A conflict
/// (another client's EXCLUSIVE, or for EXCLUSIVE another's DIR_MUTATE) is
/// waited out within the RPC timeout, then EBUSY.
async fn ask(state: &FsState, dir: u64, want: Want) -> Result<Asked> {
    let deadline = Instant::now() + budget(state);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let answer = state.client.lease_acquire_waiting(&state.client_id, std::slice::from_ref(&want), left).await.pop().expect("one answer");
        match answer.map_err(|e| anyhow!("lease on directory {dir}: {e}"))? {
            Grant::Granted { version, .. } => return Ok(Asked::Granted(version)),
            Grant::NotFound => return Ok(Asked::Gone),
            Grant::SettleFirst(p) => return Ok(Asked::Settle(p)),
            Grant::Conflict(m) | Grant::Unavailable(m) if Instant::now() < deadline => {
                tracing::debug!(dir, message = %m, "directory lease busy; asking again");
                compio::time::sleep(BUSY_AGAIN).await;
            }
            Grant::Conflict(m) => return Err(anyhow!("EBUSY: directory {dir}: {m}")),
            Grant::RevokePending(_) => return Err(anyhow!("EBUSY: directory {dir}: still being recalled")),
            Grant::Unavailable(m) => return Err(anyhow!("lease on directory {dir} unavailable: {m}")),
            Grant::Invalid(m) => return Err(anyhow!("lease on directory {dir}: {m}")),
        }
    }
}

/// `dir`'s EXCLUSIVE, to remove the directory or settle it: waits out other
/// clients changing it within the RPC timeout (EBUSY). Intent records it
/// finds are settled under it before it is returned. `None` when `dir` is
/// gone. Release it with `give_back`.
pub async fn exclusive(state: &mut FsState, dir: u64) -> Result<Option<InoLease>> {
    match exclusive_within(state, dir, budget(state)).await? {
        Tried::Held(x) => Ok(Some(x)),
        Tried::Gone => Ok(None),
        Tried::Busy(m) => Err(anyhow!("EBUSY: directory {dir}: {m}")),
    }
}

/// What one request for a directory's EXCLUSIVE came to.
pub enum Tried {
    Held(InoLease),
    Gone,
    /// Another client holds or is recalled from it.
    Busy(String),
}

/// `dir`'s EXCLUSIVE asked for once, not waited for (a reclaimer that
/// takes it when the directory is idle and tries again next round).
pub async fn try_exclusive(state: &mut FsState, dir: u64) -> Result<Tried> {
    exclusive_within(state, dir, Duration::ZERO).await
}

async fn exclusive_within(state: &mut FsState, dir: u64, budget: Duration) -> Result<Tried> {
    let want = Want { with_value: true, pending_suffix: vec![key::INTENT_SUFFIX], ..Want::new(ino_lease::name(dir), MODE_EXCLUSIVE) };
    let deadline = Instant::now() + budget;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let answer = state.client.lease_acquire_waiting(&state.client_id, std::slice::from_ref(&want), left).await.pop().expect("one answer");
        match answer.map_err(|e| anyhow!("lease on directory {dir}: {e}"))? {
            Grant::Granted { version, pending, .. } => {
                // Its own DIR_MUTATE went with the grant.
                forget(state, dir);
                let x = InoLease { ino: dir, lease_epoch: version };
                if pending.keys.is_empty() && !pending.partial {
                    return Ok(Tried::Held(x));
                }
                // Given back on any error: nothing renews it.
                return match crate::settle::settle_dir(state, dir, x).await {
                    Ok(()) => Ok(Tried::Held(x)),
                    Err(e) => {
                        give_back(state, dir).await;
                        Err(e)
                    }
                };
            }
            Grant::NotFound => return Ok(Tried::Gone),
            Grant::Conflict(m) | Grant::Unavailable(m) if Instant::now() < deadline => {
                tracing::debug!(dir, message = %m, "directory busy; asking for EXCLUSIVE again");
                compio::time::sleep(BUSY_AGAIN).await;
            }
            Grant::Conflict(m) => return Ok(Tried::Busy(m)),
            Grant::RevokePending(_) => return Ok(Tried::Busy("still being recalled".into())),
            Grant::SettleFirst(_) => return Err(anyhow!("lease on directory {dir}: settle-first for EXCLUSIVE")),
            Grant::Unavailable(m) => return Err(anyhow!("lease on directory {dir} unavailable: {m}")),
            Grant::Invalid(m) => return Err(anyhow!("lease on directory {dir}: {m}")),
        }
    }
}

async fn has_intents(state: &mut FsState, dir: u64) -> Result<bool> {
    let prefix = key::intent_prefix(dir);
    Ok(!state.kv_range_keys(&prefix, &prefix, 1).await?.is_empty())
}

/// Gives back everything this session holds on `dir` (best effort: an
/// unreleased lease lapses with its TTL).
pub async fn give_back(state: &FsState, dir: u64) {
    forget(state, dir);
    if let Err(e) = ino_lease::release(&state.client, &state.client_id, dir).await {
        tracing::warn!(dir, error = %e, "directory lease not given back; it lapses");
    }
}

/// An error after which nothing was written: the lease could not be had, or
/// the write was refused for it. A caller can undo what it did before (a
/// rename puts the old name back, a create deletes its inode).
#[derive(Debug)]
pub struct NotWritten(String);

impl std::fmt::Display for NotWritten {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NotWritten {}

fn not_written_from(e: anyhow::Error) -> anyhow::Error {
    anyhow::Error::new(NotWritten(format!("{e:#}")))
}

/// Whether `e` says nothing was written (`NotWritten`).
pub fn not_written(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.is::<NotWritten>())
}

/// `key`'s compare-and-set under `dir`'s lease (`mutate`). Refused for the
/// lease, the lease is asked for again and the write tried once more.
pub async fn compare_put(
    state: &mut FsState,
    dir: u64,
    key: &[u8],
    expected: Option<&[u8]>,
    value: Option<bytes::Bytes>,
) -> Result<bool> {
    for retried in [false, true] {
        let lease = mutate(state, dir).await.map_err(not_written_from)?;
        match state.client.compare_put(key, expected, value.clone(), WriteOptions::fenced(lease)).await {
            Err(AutumnError::Fenced(m)) if !retried => {
                tracing::debug!(dir, message = %m, "directory lease refused; asking again");
                forget_if(state, dir, lease.lease_epoch);
            }
            Err(AutumnError::Fenced(m)) => {
                forget_if(state, dir, lease.lease_epoch);
                return Err(anyhow::Error::new(NotWritten(format!("directory {dir}: {m}"))));
            }
            r => return r.map_err(crate::dir::kv_compare_put_error),
        }
    }
    unreachable!("the second try returns")
}

/// `dir::compare_put_settled` under `dir`'s lease, asked for again once when
/// refused for it. An attempt of unknown outcome before the refusal is still
/// settled after it: it may land late.
pub async fn compare_put_settled(state: &mut FsState, dir: u64, key: &[u8], expected: Option<&[u8]>, value: &[u8]) -> Result<bool> {
    let mut unsure = false;
    for retried in [false, true] {
        let lease = match mutate(state, dir).await {
            Ok(l) => l,
            Err(e) if unsure => return Err(e),
            Err(e) => return Err(not_written_from(e)),
        };
        match crate::dir::compare_put_settled(&state.client, key, expected, value, WriteOptions::fenced(lease), &mut unsure).await {
            Err(e) if !retried && is_fenced(&e) => forget_if(state, dir, lease.lease_epoch),
            Err(e) if is_fenced(&e) => {
                forget_if(state, dir, lease.lease_epoch);
                if !unsure {
                    return Err(not_written_from(e));
                }
                return Err(e);
            }
            r => return r,
        }
    }
    unreachable!("the second try returns")
}

pub(crate) fn is_fenced(e: &anyhow::Error) -> bool {
    e.chain().any(|c| matches!(c.downcast_ref::<AutumnError>(), Some(AutumnError::Fenced(_))))
}

/// The DIR_MUTATE slots unused for `IDLE`, taken out of `held` (the
/// heartbeat task releases them).
pub fn take_idle(
    held: &std::cell::RefCell<std::collections::HashMap<u64, FuseLease>>,
    used: &std::cell::RefCell<std::collections::HashMap<u64, Instant>>,
    pins: &std::cell::RefCell<std::collections::HashMap<u64, u32>>,
    now: Instant,
) -> Vec<u64> {
    let pins = pins.borrow();
    let idle: Vec<u64> = used
        .borrow()
        .iter()
        .filter(|(d, at)| now.saturating_duration_since(**at) >= IDLE && !pins.contains_key(d))
        .map(|(d, _)| *d)
        .collect();
    let mut held = held.borrow_mut();
    let mut used = used.borrow_mut();
    idle.into_iter()
        .filter(|d| {
            used.remove(d);
            held.get(d).is_some_and(|l| l.mode == MODE_DIR_MUTATE) && held.remove(d).is_some()
        })
        .collect()
}

/// Gives back every directory lease this session holds: a session that runs
/// no heartbeat (a one-shot command) does so before it ends, or another
/// client's removal of those directories waits for them to lapse.
pub async fn give_back_all(state: &FsState) {
    let dirs: Vec<u64> = state.dir_leases.borrow().keys().copied().collect();
    for dir in dirs {
        give_back(state, dir).await;
    }
}

/// Directories an operation keeps using across waits (a rename's parents, an
/// rmdir's parent while it waits for EXCLUSIVE): the idle release leaves
/// their leases alone until it is dropped.
pub struct Pinned {
    pins: std::rc::Rc<std::cell::RefCell<std::collections::HashMap<u64, u32>>>,
    dirs: Vec<u64>,
}

/// Pins `dirs` for the life of the returned guard.
pub fn pin(state: &FsState, dirs: &[u64]) -> Pinned {
    let mut pins = state.dir_pins.borrow_mut();
    for d in dirs {
        *pins.entry(*d).or_insert(0) += 1;
    }
    Pinned { pins: state.dir_pins.clone(), dirs: dirs.to_vec() }
}

impl Drop for Pinned {
    fn drop(&mut self) {
        let mut pins = self.pins.borrow_mut();
        for d in &self.dirs {
            if let Some(n) = pins.get_mut(d) {
                *n -= 1;
                if *n == 0 {
                    pins.remove(d);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::collections::HashMap;

    /// An idle lease is taken out unless an operation pins its directory.
    #[test]
    fn a_pinned_directory_is_not_released_idle() {
        let slot = || FuseLease { writer_refs: 0, reader_refs: 0, mode: MODE_DIR_MUTATE, lease_epoch: 3, revoked: false };
        let held = RefCell::new(HashMap::from([(1, slot()), (2, slot())]));
        let t = Instant::now();
        let used = RefCell::new(HashMap::from([(1, t), (2, t)]));
        let pins = RefCell::new(HashMap::from([(2, 1)]));
        assert_eq!(take_idle(&held, &used, &pins, t + IDLE), vec![1]);
        assert!(held.borrow().contains_key(&2) && !held.borrow().contains_key(&1));
        pins.borrow_mut().clear();
        assert_eq!(take_idle(&held, &used, &pins, t + IDLE), vec![2]);
    }
}
