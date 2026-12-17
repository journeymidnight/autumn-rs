//! Whole-file locks (`flock`) that hold across mounts.
//!
//! Two layers, because a mount that asks for `FUSE_FLOCK_LOCKS` owns ALL the
//! arbitration: the kernel then stops judging even two processes on THAT
//! mount, so neither layer alone is enough.
//!
//! - **This table** is the local half: one entry per open file description
//!   (the kernel's `lock_owner`, which a `dup` shares and a second `open`
//!   does not — exactly `flock`'s own identity).
//! - **The file's lock lease** (`ino_lease::lock_name`, the inode key plus one
//!   byte) is the cross-mount half: a shared lock is `MODE_STABLE`, an
//!   exclusive one `MODE_WRITE`. Those two modes already clash as the two lock
//!   kinds must — STABLE beside STABLE, each `Deny` against the other's WRITE,
//!   WRITE against WRITE refused unless forced (nothing here forces) — so
//!   locks need no mode of their own. A client never clashes with itself,
//!   which is why the local half exists.
//!
//! The lease is only asked for when the table's strongest kind CHANGES, so a
//! second shared holder on this mount costs nothing, and a compile holding one
//! lock pays one grant and one release.
//!
//! Only a kernel mount calls this; the gateway, `autumn.Fs` and `autumnfs`
//! hold no entry.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use anyhow::{anyhow, Result};
use autumn_rpc::lease_rpc::{MODE_STABLE, MODE_WRITE};

use crate::ino_lease::{self, AcquireResult, LeaseHolder};
use crate::state::FsState;

/// What a lock holder asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// `LOCK_SH`
    Shared,
    /// `LOCK_EX`
    Exclusive,
}

impl Kind {
    fn mode(self) -> u8 {
        match self {
            Kind::Shared => MODE_STABLE,
            Kind::Exclusive => MODE_WRITE,
        }
    }

    /// Does holding `self` cover a request for `want`?
    fn covers(self, want: Kind) -> bool {
        self == Kind::Exclusive || want == Kind::Shared
    }
}

#[derive(Clone, Copy, Debug)]
struct Holder {
    owner: u64,
    kind: Kind,
}

/// One file's locks on this mount.
#[derive(Default, Debug)]
pub struct Locks {
    /// A handful at most: a Vec is cheaper to scan than a map is to hash.
    holders: Vec<Holder>,
    /// What this mount holds on the lock name right now.
    lease: Option<Kind>,
}

/// Every file this mount holds a lock on. Shared by the mount's shards (an
/// inode is only ever handled by its own shard, but the heartbeat renews them
/// all).
pub type Table = Rc<RefCell<HashMap<u64, Locks>>>;

/// What a lock request needs without borrowing `FsState`, so the mount can
/// ask again from a task of its own.
#[derive(Clone)]
pub struct Ctx {
    client: Rc<autumn_client::ClusterClient>,
    holder: Rc<LeaseHolder>,
    table: Table,
}

impl Ctx {
    pub fn of(state: &FsState) -> Self {
        Self::new(state.client.clone(), state.client_id.clone(), state.file_locks.clone())
    }

    pub fn new(client: Rc<autumn_client::ClusterClient>, holder: Rc<LeaseHolder>, table: Table) -> Self {
        Self { client, holder, table }
    }
}

/// The answer to one lock request.
#[derive(Debug)]
pub enum Outcome {
    Granted,
    /// Someone else holds it; `why` names who, for the log.
    WouldBlock { why: String },
}

/// Whether `kind` is free for `owner`, among this mount's own holders.
fn free_locally(holders: &[Holder], owner: u64, kind: Kind) -> Option<String> {
    let blocker = holders.iter().find(|h| {
        h.owner != owner && (kind == Kind::Exclusive || h.kind == Kind::Exclusive)
    })?;
    Some(format!("this mount's lock owner {} holds it {:?}", blocker.owner, blocker.kind))
}

/// The strongest kind the holders hold.
fn strongest(holders: &[Holder]) -> Option<Kind> {
    holders
        .iter()
        .map(|h| h.kind)
        .fold(None, |acc, k| match (acc, k) {
            (Some(Kind::Exclusive), _) | (_, Kind::Exclusive) => Some(Kind::Exclusive),
            _ => Some(Kind::Shared),
        })
}

/// The inodes whose lock lease this mount holds, for the heartbeat.
pub fn leased(table: &Table) -> Vec<u64> {
    table.borrow().iter().filter(|(_, l)| l.lease.is_some()).map(|(ino, _)| *ino).collect()
}

/// The partition no longer holds this mount's lock lease — its TTL lapsed
/// under a starved heartbeat, or the partition reopened and a SHARED lock was
/// lost with it (a shared hold is memory-only there, and the reopen grace
/// cannot cover a lock name: the grace is given only for a name that exists as
/// a key, and a lock name is never written as one).
///
/// Ask again for what the holders still need. Nothing else would: a holder of
/// a lock it already has makes no further request, and the application cannot
/// be told its `flock` is gone (POSIX has no channel for it). Refused — another
/// mount took it in the meantime — all that is left is to say so.
///
/// A mount calls it on the inode's serial loop, like every other change here
/// (`FsState::regain_on_owner`): beside an `unlock` it left the partition a
/// lease no entry named, held until its TTL.
pub async fn regain(cx: &Ctx, ino: u64) {
    let want = {
        let mut table = cx.table.borrow_mut();
        let Some(locks) = table.get_mut(&ino) else { return };
        locks.lease = None;
        strongest(&locks.holders)
    };
    let Some(want) = want else {
        cx.table.borrow_mut().remove(&ino);
        return;
    };
    while REGAIN_TEST_HOLD.load(std::sync::atomic::Ordering::Relaxed) == ino {
        compio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    match ino_lease::acquire_lock(&cx.client, &cx.holder, ino, want.mode()).await {
        Ok(AcquireResult::Granted(_)) => {
            if let Some(l) = cx.table.borrow_mut().get_mut(&ino) {
                l.lease = Some(want);
            }
        }
        Ok(other) => tracing::error!(ino, ?other, "flock: this mount's lock is gone and another client holds the file"),
        Err(e) => tracing::error!(ino, error = %e, "flock: this mount's lock is gone"),
    }
}

/// Give back the lock leases of the inodes `mine` names (a clean unmount), so
/// another mount is not refused for the rest of a TTL. Their entries go
/// whatever happens: the mount is going away. A shard names only the inodes it
/// owns: another shard may be inside a request on one of its own, and an entry
/// removed under it leaves that request's grant unrecorded.
pub async fn give_back_all(cx: &Ctx, mine: impl Fn(u64) -> bool) {
    let inos: Vec<u64> = {
        let mut table = cx.table.borrow_mut();
        let leased = table.iter().filter(|(ino, l)| mine(**ino) && l.lease.is_some()).map(|(ino, _)| *ino).collect();
        table.retain(|ino, _| !mine(*ino));
        leased
    };
    for ino in inos {
        if let Err(e) = ino_lease::release_lock(&cx.client, &cx.holder, ino).await {
            tracing::warn!(ino, error = %e, "flock: releasing a lock lease at unmount");
        }
    }
}

/// Take `kind` on `ino` for `owner`, without waiting: `WouldBlock` when
/// another owner on this mount, or another mount, holds it. The same owner
/// asking again is a conversion, as `flock` defines it.
pub async fn lock(cx: &Ctx, ino: u64, owner: u64, kind: Kind) -> Result<Outcome> {
    let (blocked, held) = {
        let table = cx.table.borrow();
        let locks = table.get(&ino);
        let holders: &[Holder] = locks.map_or(&[], |l| &l.holders);
        (free_locally(holders, owner, kind), locks.and_then(|l| l.lease))
    };
    if let Some(why) = blocked {
        return Ok(Outcome::WouldBlock { why });
    }
    // The grant comes BEFORE the entry: refused, this mount must not have
    // recorded a lock it does not hold.
    if !held.is_some_and(|h| h.covers(kind)) {
        match ino_lease::acquire_lock(&cx.client, &cx.holder, ino, kind.mode()).await? {
            AcquireResult::Granted(_) => {}
            AcquireResult::Conflict { message } => return Ok(Outcome::WouldBlock { why: message }),
            // A grace to wait out (a reopen's, a recall's): the caller asks
            // again, as it does for any refusal.
            AcquireResult::RevokePending { eta } => {
                return Ok(Outcome::WouldBlock { why: format!("still being settled, {eta:?}") })
            }
            // Only answered for an ask that reads the key, which this is not.
            AcquireResult::NotFound => return Err(anyhow!("the lock lease on inode {ino} was answered not-found")),
        }
        cx.table.borrow_mut().entry(ino).or_default().lease = Some(kind);
    }
    {
        let mut table = cx.table.borrow_mut();
        let locks = table.entry(ino).or_default();
        match locks.holders.iter_mut().find(|h| h.owner == owner) {
            Some(h) => h.kind = kind,
            None => locks.holders.push(Holder { owner, kind }),
        }
    }
    // A conversion down to shared gives the writer slot back, and the shared
    // ask after it can be refused — `flock(2)` says exactly that: a conversion
    // is not atomic, so it "either blocks, or fails if LOCK_NB was specified".
    // The holder is dropped, so the caller is told, rather than being left
    // believing it holds a lock another mount now has.
    if relax(cx, ino).await.is_err() {
        unlock(cx, ino, owner).await;
        return Ok(Outcome::WouldBlock { why: "the downgrade's shared ask was refused".into() });
    }
    Ok(Outcome::Granted)
}

/// Give up `owner`'s lock on `ino` (`LOCK_UN`, and the close of its fd).
pub async fn unlock(cx: &Ctx, ino: u64, owner: u64) {
    let had = {
        let mut table = cx.table.borrow_mut();
        let Some(locks) = table.get_mut(&ino) else { return };
        let before = locks.holders.len();
        locks.holders.retain(|h| h.owner != owner);
        before != locks.holders.len()
    };
    if had {
        // A give-back that fails leaves the lease until its TTL; there is
        // nobody to answer.
        let _gave_back = relax(cx, ino).await;
    }
}

/// Bring the lease down to what the holders still need: gone with the last
/// of them, shared once no exclusive holder is left.
async fn relax(cx: &Ctx, ino: u64) -> Result<(), ()> {
    let (want, held) = {
        let table = cx.table.borrow();
        let Some(locks) = table.get(&ino) else { return Ok(()) };
        (strongest(&locks.holders), locks.lease)
    };
    let Some(held) = held else {
        // Nothing held: drop an empty entry so the table does not grow.
        if want.is_none() {
            cx.table.borrow_mut().remove(&ino);
        }
        return Ok(());
    };
    // Only ever gives back: `lock` takes what it needs before it records a
    // holder, so the lease is never weaker than the holders need.
    let too_strong = matches!((want, held), (None, _) | (Some(Kind::Shared), Kind::Exclusive));
    if !too_strong {
        return Ok(());
    }
    // Both remaining shapes give the writer slot back first: a release hands
    // back everything held on the name, so a downgrade is a release and a
    // fresh shared ask. Another mount can take the file between the two — a
    // downgrade is therefore not atomic (docs/ops.md); it is rare (nothing in
    // the kernel-JIT path downgrades) and the alternative, holding the
    // exclusive lease on, would refuse another mount's shared lock for as
    // long as any shared holder lives here.
    if let Err(e) = ino_lease::release_lock(&cx.client, &cx.holder, ino).await {
        tracing::warn!(ino, error = %e, "flock: releasing the lock lease");
    }
    match want {
        // `want` is None exactly when no holder is left.
        None => {
            cx.table.borrow_mut().remove(&ino);
            Ok(())
        }
        Some(want) => {
            cx.table.borrow_mut().entry(ino).or_default().lease = None;
            let asked = match refused_by_test(ino) {
                true => Ok(AcquireResult::Conflict { message: "refused by the test".into() }),
                false => ino_lease::acquire_lock(&cx.client, &cx.holder, ino, want.mode()).await,
            };
            match asked {
                Ok(AcquireResult::Granted(_)) => {
                    cx.table.borrow_mut().entry(ino).or_default().lease = Some(want);
                    Ok(())
                }
                Ok(other) => {
                    tracing::warn!(ino, ?other, "flock: a downgrade lost the lock");
                    Err(())
                }
                Err(e) => {
                    tracing::warn!(ino, error = %e, "flock: a downgrade lost the lock");
                    Err(())
                }
            }
        }
    }
}

/// Test only: the shared ask after a downgrade of this inode behaves as
/// refused, as it would with another mount taking the file in that window
/// (0: none).
#[doc(hidden)]
pub static DOWNGRADE_TEST_REFUSE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Test only: `regain` of this inode stops before its ask (0: none).
#[doc(hidden)]
pub static REGAIN_TEST_HOLD: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn refused_by_test(ino: u64) -> bool {
    DOWNGRADE_TEST_REFUSE.load(std::sync::atomic::Ordering::Relaxed) == ino
}

#[cfg(test)]
mod tests {
    use super::*;

    fn h(owner: u64, kind: Kind) -> Holder {
        Holder { owner, kind }
    }

    #[test]
    fn an_exclusive_holder_blocks_every_other_owner() {
        let held = [h(1, Kind::Exclusive)];
        assert!(free_locally(&held, 2, Kind::Shared).is_some());
        assert!(free_locally(&held, 2, Kind::Exclusive).is_some());
        // Its own owner converts.
        assert!(free_locally(&held, 1, Kind::Shared).is_none());
    }

    #[test]
    fn shared_holders_block_only_an_exclusive_request() {
        let held = [h(1, Kind::Shared), h(2, Kind::Shared)];
        assert!(free_locally(&held, 3, Kind::Shared).is_none());
        assert!(free_locally(&held, 3, Kind::Exclusive).is_some());
        // The sole shared holder may upgrade.
        assert!(free_locally(&held[..1], 1, Kind::Exclusive).is_none());
    }

    #[test]
    fn the_strongest_kind_decides_the_lease() {
        assert_eq!(strongest(&[]), None);
        assert_eq!(strongest(&[h(1, Kind::Shared), h(2, Kind::Shared)]), Some(Kind::Shared));
        assert_eq!(strongest(&[h(1, Kind::Shared), h(2, Kind::Exclusive)]), Some(Kind::Exclusive));
    }

    #[test]
    fn an_exclusive_lease_covers_a_shared_ask() {
        assert!(Kind::Exclusive.covers(Kind::Shared));
        assert!(Kind::Exclusive.covers(Kind::Exclusive));
        assert!(Kind::Shared.covers(Kind::Shared));
        assert!(!Kind::Shared.covers(Kind::Exclusive));
    }
}
