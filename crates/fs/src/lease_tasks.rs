//! Per-session lease background tasks — heartbeat + invalidation polls.
//!
//! In the `fuser`-free core so both front-ends share one implementation: the
//! `autumn-fuse` mount (passing a real kernel `InodeInvalidator`) and the PyO3
//! `autumn.Fs` binding (passing `None` — headless, no kernel page cache to
//! evict). The tasks operate purely on the `Rc<RefCell<…>>` fields of
//! `FsState` (`held_leases` / `meta_invalidated` / `client` / `client_id`),
//! never on `&mut FsState`, so they run concurrently with the request loop on
//! the single-threaded compio runtime (brief, non-await-crossing borrows).
//!
//! Leases are issued by the partitions holding the inode keys: the heartbeat
//! renews every held one (the SDK sends one request per partition), and each
//! partition with holdings has its own long poll. A poll that fails or
//! overflows says events of that partition may have been missed; only its
//! holdings are treated as stale.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::time::Duration;

use autumn_rpc::lease_rpc::{EVENT_LEASE_REVOKED, EVENT_META_CHANGED, MODE_DIR_DELEG, MODE_STABLE, MODE_WRITE};

use crate::state::{FsState, FuseLease};

/// Callback the per-session invalidation polls run for every per-ino
/// `WriterClosed` / `LeaseRevoked` event. In the fuse mount it queues the
/// ino for the mount's invalidation thread, whose `notifier.inval_inode(ino,
/// 0, 0)` drops the kernel's attribute + page cache for the ino so the next
/// syscall reaches the dispatcher.
///
/// It must return without waiting for the kernel: the notify blocks on pages
/// whose reads only this runtime's dispatcher can answer, so a callback that
/// waited would wedge the mount (`autumn-fuse`'s `inval.rs`).
///
/// `None` in the PyO3 binding + tests skips kernel-side eviction (the
/// user-space lease bookkeeping still updates correctly).
pub type InodeInvalidator = Rc<dyn Fn(u64)>;

type Held = RefCell<HashMap<u64, FuseLease>>;

/// A heartbeat answered not held: the partition forgot `ino`'s lease (its TTL
/// ran out, or it reopened and this was a reader), so a writer closing since
/// is not pushed to us and the cached meta and kernel pages are as stale as
/// after a lost poll; they are dropped the same way. A WRITE slot stays,
/// revoked: its writes fail and its flush carries the epoch it had, which the
/// partition refuses. Dropped, the flush would go out anonymous over whoever
/// holds the lease now.
///
/// A STABLE slot with readers stays revoked for the same shape of reason: one
/// removed here and taken again by the next GET would read to the S3 GET
/// streaming under it as its own pin, across a gap in which a writer or the
/// reclaimer could have been granted the file. The last reader's release
/// takes it out (`objects::release_if_idle`).
pub fn lease_not_held(
    held: &Held,
    meta_invalidated: &RefCell<HashSet<u64>>,
    invalidator: Option<&InodeInvalidator>,
    ino: u64,
) {
    tracing::warn!(ino, "heartbeat: lease not held; giving it up and dropping the inode's cache");
    {
        let mut held = held.borrow_mut();
        match held.get_mut(&ino) {
            Some(l) if l.mode == MODE_WRITE => l.revoked = true,
            Some(l) if l.mode == MODE_STABLE && l.reader_refs > 0 => l.revoked = true,
            _ => {
                held.remove(&ino);
            }
        }
    }
    meta_invalidated.borrow_mut().insert(ino);
    if let Some(inv) = invalidator {
        inv(ino);
    }
}

/// A failed poll or an overflow in a partition: its events may have been
/// missed, so the cached meta and kernel pages of every held inode `inos`
/// names are dropped, and every slot but a WRITE one with them (taken again
/// at the next open). A WRITE slot stays: the poll says nothing about the
/// write lease, which the heartbeat still renews and marks revoked when not
/// held. Dropping it handed the lease to the next client that asked and
/// failed the writer's open fd. A STABLE slot with readers stays revoked for
/// the reason `lease_not_held` gives. Returns the dropped inos.
pub fn drop_after_lost_poll(
    held: &Held,
    inos: &[u64],
    meta_invalidated: &RefCell<HashSet<u64>>,
    invalidator: Option<&InodeInvalidator>,
) -> Vec<u64> {
    let mut dropped = Vec::new();
    {
        let mut held = held.borrow_mut();
        for ino in inos {
            let kept = held.get_mut(ino).map(|l| match l.mode {
                MODE_STABLE if l.reader_refs > 0 => {
                    l.revoked = true;
                    true
                }
                mode => mode == MODE_WRITE,
            });
            if kept == Some(false) {
                held.remove(ino);
                dropped.push(*ino);
            }
        }
    }
    meta_invalidated.borrow_mut().extend(inos.iter().copied());
    if let Some(inv) = invalidator {
        for ino in inos {
            inv(*ino);
        }
    }
    dropped
}

/// Mark every held lease that just got a `LEASE_REVOKED` event as revoked.
/// Returns the newly revoked inos (the caller best-effort releases them). A
/// revoked entry is KEPT in the map so `check_write_allowed` can fast-fail a
/// stale writer's next op (the client-side half of the fence).
pub fn evict_revoked_held_leases(revoked: &[u64], held_leases: &mut HashMap<u64, FuseLease>) -> Vec<u64> {
    let mut newly_revoked = Vec::new();
    for ino in revoked {
        if let Some(slot) = held_leases.get_mut(ino) {
            if !slot.revoked {
                slot.revoked = true;
                newly_revoked.push(*ino);
            }
        }
    }
    newly_revoked
}

/// What a partition's poll brought: the inodes its events name, the ones
/// revoked, and whether events were lost (an overflow).
struct Polled {
    inos: Vec<u64>,
    revoked: Vec<u64>,
    lost: bool,
}

fn sort_events(events: &[autumn_client::lease::Event]) -> Polled {
    let mut p = Polled { inos: Vec::new(), revoked: Vec::new(), lost: false };
    for ev in events {
        if ev.kind == EVENT_META_CHANGED && ev.name.is_empty() {
            p.lost = true;
            continue;
        }
        let Some(ino) = crate::ino_lease::ino_of(&ev.name) else { continue };
        tracing::info!(ino, version = ev.version, kind = ev.kind, "lease event");
        p.inos.push(ino);
        if ev.kind == EVENT_LEASE_REVOKED {
            p.revoked.push(ino);
        }
    }
    p
}

/// The held inodes (revoked or not) grouped by the partition issuing their
/// leases, from the routing cache.
async fn held_by_partition(state: &Tasks) -> HashMap<u64, Vec<u64>> {
    let inos: Vec<u64> = state.held.borrow().keys().copied().collect();
    let mut by_part: HashMap<u64, Vec<u64>> = HashMap::new();
    for ino in inos {
        match state.client.lease_partition(&crate::ino_lease::name(ino)).await {
            Ok(part) => by_part.entry(part).or_default().push(ino),
            Err(e) => tracing::warn!(ino, error = %e, "lease: no partition for the inode's lease"),
        }
    }
    by_part
}

/// Held inodes by partition, as the poll supervisor last grouped them.
type Groups = Rc<RefCell<HashMap<u64, Vec<u64>>>>;

/// What the two tasks share.
#[derive(Clone)]
struct Tasks {
    client: Rc<autumn_client::ClusterClient>,
    holder: Rc<crate::ino_lease::LeaseHolder>,
    held: Rc<Held>,
    dir_leases: Rc<RefCell<HashMap<u64, std::time::Instant>>>,
    dir_pins: Rc<RefCell<HashMap<u64, u32>>>,
    granted: Rc<RefCell<HashMap<u64, std::time::Instant>>>,
    seen: Rc<RefCell<HashMap<u64, std::time::Instant>>>,
    stale: Rc<RefCell<HashSet<u64>>>,
    locks: crate::file_lock::Table,
    regain_on_owner: crate::state::RegainOnOwner,
    invalidator: Option<InodeInvalidator>,
}

/// Test only: heartbeats of this ino fail (0: none), as if its partition
/// could not be reached.
#[doc(hidden)]
pub static HEARTBEAT_TEST_FAIL: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Test only: the session's heartbeat takes this long more (ms), as if one
/// of its partitions were slow.
#[doc(hidden)]
pub static HEARTBEAT_TEST_SLOW_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn failed_by_test(ino: u64) -> bool {
    HEARTBEAT_TEST_FAIL.load(std::sync::atomic::Ordering::Relaxed) == ino
}

/// One lease's heartbeat alone, to its own partition (the session's
/// heartbeat waits for every partition it holds leases in): (held, version).
pub async fn heartbeat_one(client: &autumn_client::ClusterClient, holder: &crate::ino_lease::LeaseHolder, ino: u64) -> Result<(bool, u64), autumn_client::AutumnError> {
    if failed_by_test(ino) {
        return Err(autumn_client::AutumnError::ConnectionError("heartbeat failed by the test".into()));
    }
    client.lease_heartbeat(holder, &[crate::ino_lease::name(ino)]).await.pop().expect("one answer")
}

impl Tasks {
    async fn release_each(&self, inos: &[u64], why: &str) {
        for &ino in inos {
            if let Err(e) = crate::ino_lease::release(&self.client, &self.holder, ino).await {
                tracing::warn!(ino, error = %e, "best-effort release after {why}");
            }
        }
    }

    /// One heartbeat for every held lease: a revoked slot is kept only so its
    /// flush is refused, so it is not renewed. A directory's DIR_MUTATE idle
    /// for `dir_lease::IDLE` is given back first.
    async fn heartbeat(&self) {
        let idle = crate::dir_lease::take_idle(&self.held, &self.dir_leases, &self.dir_pins, std::time::Instant::now());
        // Only directories still held keep a grant time (a slot dropped by
        // any path leaves `dir_leases` with it).
        let held_dirs = self.dir_leases.borrow();
        self.granted.borrow_mut().retain(|d, _| held_dirs.contains_key(d));
        drop(held_dirs);
        self.release_each(&idle, "an idle directory lease").await;
        let inos: Vec<u64> = self.held.borrow().iter().filter(|(_, l)| !l.revoked).map(|(ino, _)| *ino).collect();
        if inos.is_empty() {
            return;
        }
        let names: Vec<Vec<u8>> = inos.iter().map(|&ino| crate::ino_lease::name(ino)).collect();
        // Leases this session no longer holds are not shown held any more.
        self.seen.borrow_mut().retain(|ino, _| self.held.borrow().contains_key(ino));
        let slow = HEARTBEAT_TEST_SLOW_MS.load(std::sync::atomic::Ordering::Relaxed);
        if slow > 0 {
            compio::time::sleep(Duration::from_millis(slow)).await;
        }
        // Held as of when it was asked (the answer may come much later).
        let sent = std::time::Instant::now();
        for (ino, answer) in inos.into_iter().zip(self.client.lease_heartbeat(&self.holder, &names).await) {
            let answer = match failed_by_test(ino) {
                true => Err(autumn_client::AutumnError::ConnectionError("heartbeat failed by the test".into())),
                false => answer,
            };
            match answer {
                // A write slot's epoch comes only from its grant: a held
                // writer's version never moves, and a writer deposed while
                // also a reader is renewed with the NEW writer's version.
                // Likewise a delegation's, which is shown held only at the
                // version it was granted.
                // Held, but not the delegation this session was granted.
                Ok((true, version))
                    if self.held.borrow().get(&ino).is_some_and(|s| s.mode == MODE_DIR_DELEG && s.lease_epoch != version) =>
                {
                    lease_not_held(&self.held, &self.stale, self.invalidator.as_ref(), ino)
                }
                Ok((true, version)) => {
                    if let Some(slot) = self.held.borrow_mut().get_mut(&ino) {
                        match slot.mode {
                            MODE_WRITE | MODE_DIR_DELEG => {
                                crate::state::note_seen(&self.seen, ino, sent);
                            }
                            _ => {
                                slot.lease_epoch = version;
                                crate::state::note_seen(&self.seen, ino, sent);
                            }
                        }
                    }
                }
                Ok((false, _)) => lease_not_held(&self.held, &self.stale, self.invalidator.as_ref(), ino),
                Err(e) => tracing::warn!(ino, error = %e, "heartbeat transient"),
            }
        }
    }

    /// The lock leases (`file_lock`) renewed beside the inode leases: a
    /// kernel compile holds one for far longer than the TTL. A lock name is
    /// not an inode key, so the polls ignore its events (`sort_events`) and
    /// this answer is the only thing that reports one lost.
    async fn heartbeat_locks(&self) {
        let inos = crate::file_lock::leased(&self.locks);
        if inos.is_empty() {
            return;
        }
        let names: Vec<Vec<u8>> = inos.iter().map(|&ino| crate::ino_lease::lock_name(ino)).collect();
        for (ino, answer) in inos.into_iter().zip(self.client.lease_heartbeat(&self.holder, &names).await) {
            match answer {
                Ok((true, _)) => {}
                Ok((false, _)) => {
                    tracing::warn!(ino, "flock: the partition no longer holds this mount's lock lease; asking again");
                    // On the inode's shard when there are shards: its locks
                    // change nowhere else.
                    let routed = match self.regain_on_owner.borrow().as_ref() {
                        Some(to_owner) => {
                            to_owner(ino);
                            true
                        }
                        None => false,
                    };
                    if !routed {
                        let cx = crate::file_lock::Ctx::new(self.client.clone(), self.holder.clone(), self.locks.clone());
                        crate::file_lock::regain(&cx, ino).await;
                    }
                }
                Err(e) => tracing::warn!(ino, error = %e, "flock: lock lease heartbeat transient"),
            }
        }
    }

    /// The inodes held in `part` now (a lost poll drops their state).
    async fn held_in(&self, part: u64) -> Vec<u64> {
        held_by_partition(self).await.remove(&part).unwrap_or_default()
    }

    /// Long polls of partition `part` while the supervisor's last grouping
    /// (`groups`) has holdings there.
    async fn poll_partition(self, part: u64, polling: Rc<RefCell<HashSet<u64>>>, groups: Groups) {
        while groups.borrow().contains_key(&part) {
            match self.client.lease_poll(&self.holder, part, autumn_client::lease::MAX_POLL).await {
                Ok(events) => {
                    let polled = sort_events(&events);
                    self.stale.borrow_mut().extend(polled.inos.iter().copied());
                    if let Some(inv) = &self.invalidator {
                        for ino in &polled.inos {
                            inv(*ino);
                        }
                    }
                    let revoked = evict_revoked_held_leases(&polled.revoked, &mut self.held.borrow_mut());
                    self.release_each(&revoked, "a revoke").await;
                    if polled.lost {
                        tracing::warn!(part, "lease events of the partition overflowed; its holdings are stale");
                        let held_here = self.held_in(part).await;
                        let dropped = drop_after_lost_poll(&self.held, &held_here, &self.stale, self.invalidator.as_ref());
                        self.release_each(&dropped, "an overflow").await;
                    }
                }
                Err(e) => {
                    tracing::warn!(part, error = %e, "lease poll failed; the partition's holdings are stale");
                    let held_here = self.held_in(part).await;
                    let dropped = drop_after_lost_poll(&self.held, &held_here, &self.stale, self.invalidator.as_ref());
                    self.release_each(&dropped, "a failed poll").await;
                    compio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
        polling.borrow_mut().remove(&part);
    }
}

/// Per-session background tasks. Spawn ONCE on the compio runtime right
/// after `FsState::new` (before the dispatch / job loop):
///
/// - heartbeat: every `--lease-heartbeat-secs` (5 s), renews every held lease;
///   not held invalidates the inode's cached meta and kernel pages (nothing
///   is pushed to a holder the partition no longer lists) and drops a READ
///   slot; a WRITE slot, and a STABLE one with readers, stay `revoked` — a
///   writer's writes then fail with EIO and its flush carries the epoch it
///   had, which the partition refuses, and a pinned GET stops.
/// - polls: once a second the held leases are grouped by partition, and each
///   partition with holdings gets a long poll of its own. Each event marks its
///   inode for a meta re-read (`meta_invalidated`) and calls
///   `invalidator(ino)` (when supplied) so the kernel's attribute + page cache
///   is dropped — without this, a reader may keep serving from the page cache
///   after a writer closes. A revoke also marks the slot revoked and releases
///   it; an overflow or a failed poll treats the partition's holdings as
///   stale and releases their READ slots.
pub fn spawn_lease_background_tasks(state: &FsState, invalidator: Option<InodeInvalidator>) {
    // Stash the invalidator on FsState so the Open arm can retry the kernel
    // notify when `notify_inval_failed` contains the ino. Stored only when the
    // fuse mount supplied a real Notifier-backed closure; the binding + tests
    // pass None, in which case the Open arm short-circuits to "drop the cached
    // InodeState" (no kernel retry to attempt).
    if let Some(ref inv) = invalidator {
        *state.kernel_invalidator.borrow_mut() = Some(inv.clone());
    }
    let tasks = Tasks {
        client: state.client.clone(),
        holder: state.client_id.clone(),
        held: state.held_leases.clone(),
        dir_leases: state.dir_leases.clone(),
        dir_pins: state.dir_pins.clone(),
        granted: state.dir_granted.clone(),
        seen: state.lease_seen.clone(),
        stale: state.meta_invalidated.clone(),
        locks: state.file_locks.clone(),
        regain_on_owner: state.regain_on_owner.clone(),
        invalidator,
    };
    let beat = tasks.clone();
    compio::runtime::spawn(async move {
        loop {
            compio::time::sleep(Duration::from_secs(crate::params().lease_heartbeat_secs.get())).await;
            // Together, not one behind the other: a black-holed partition
            // holds `heartbeat` for the client's whole RPC budget, and a lock
            // lease lapses in 30 s.
            futures::join!(beat.heartbeat(), beat.heartbeat_locks());
        }
    })
    .detach();
    compio::runtime::spawn(async move {
        let polling: Rc<RefCell<HashSet<u64>>> = Rc::default();
        let groups: Groups = Rc::default();
        loop {
            let fresh = held_by_partition(&tasks).await;
            let parts: Vec<u64> = fresh.keys().copied().collect();
            *groups.borrow_mut() = fresh;
            for part in parts {
                if polling.borrow_mut().insert(part) {
                    compio::runtime::spawn(tasks.clone().poll_partition(part, polling.clone(), groups.clone())).detach();
                }
            }
            compio::time::sleep(Duration::from_secs(1)).await;
        }
    })
    .detach();
}

#[cfg(test)]
mod tests {
    use super::*;
    use autumn_client::lease::Event;
    use autumn_rpc::lease_rpc::{EVENT_WRITER_CLOSED, MODE_READ};

    fn ev(ino: u64, kind: u8) -> Event {
        Event { name: crate::ino_lease::name(ino), version: 6, kind }
    }

    fn lease(mode: u8) -> FuseLease {
        let mut l = FuseLease { writer_refs: 0, reader_refs: 0, mode, lease_epoch: 1, revoked: false };
        l.add_ref(mode);
        l
    }

    /// An overflow marker (empty name) is the partition's loss, never an
    /// inode to invalidate; every inode an event names is, revoked or not.
    #[test]
    fn events_sort_into_inodes_revokes_and_loss() {
        let marker = Event { name: Vec::new(), version: 0, kind: EVENT_META_CHANGED };
        let p = sort_events(&[marker, ev(100, EVENT_WRITER_CLOSED), ev(200, EVENT_LEASE_REVOKED), ev(300, EVENT_WRITER_CLOSED)]);
        assert!(p.lost);
        assert_eq!(p.inos, vec![100, 200, 300]);
        assert_eq!(p.revoked, vec![200]);
        // A name that is not an inode key names no inode.
        let other = Event { name: b"x".to_vec(), version: 1, kind: EVENT_WRITER_CLOSED };
        assert!(sort_events(&[other]).inos.is_empty());
    }

    /// A revoke marks the slot and keeps it (writes and release act on it),
    /// once; a writer closing marks nothing.
    #[test]
    fn a_revoke_marks_the_slot_once_and_keeps_it() {
        let mut held = HashMap::from([(42, lease(MODE_WRITE)), (99, lease(MODE_READ))]);
        assert_eq!(evict_revoked_held_leases(&[42], &mut held), vec![42]);
        assert!(held[&42].revoked && !held[&99].revoked);
        assert!(evict_revoked_held_leases(&[42], &mut held).is_empty(), "a second revoke is not new");
        assert!(held.contains_key(&42));
    }

    /// A pin an S3 GET is streaming under is kept, revoked, by both paths
    /// that give a lease up: the `Pin` it holds names no more than this slot,
    /// so a slot removed here and taken again by the next GET would read to
    /// that one as its own pin. With no reader left it is removed as before.
    #[test]
    fn a_stable_slot_with_readers_is_revoked_and_kept() {
        let stale = RefCell::new(HashSet::new());
        for lost_poll in [false, true] {
            let held = RefCell::new(HashMap::from([(1, lease(MODE_STABLE)), (2, lease(MODE_STABLE))]));
            held.borrow_mut().get_mut(&2).expect("the idle slot").reader_refs = 0;
            match lost_poll {
                true => assert_eq!(drop_after_lost_poll(&held, &[1, 2], &stale, None), vec![2], "the idle slot is dropped"),
                false => {
                    lease_not_held(&held, &stale, None, 1);
                    lease_not_held(&held, &stale, None, 2);
                }
            }
            let held = held.borrow();
            assert!(held[&1].revoked, "the pinned slot is revoked (lost_poll {lost_poll})");
            assert!(!held.contains_key(&2), "the idle slot is removed (lost_poll {lost_poll})");
        }
    }

    /// A lost poll drops only the READ slots it names; a WRITE slot stays.
    #[test]
    fn a_lost_poll_drops_the_partition_s_read_slots() {
        let held = RefCell::new(HashMap::from([(1, lease(MODE_WRITE)), (2, lease(MODE_READ)), (3, lease(MODE_READ))]));
        let stale = RefCell::new(HashSet::new());
        let dropped = drop_after_lost_poll(&held, &[1, 2], &stale, None);
        assert_eq!(dropped, vec![2]);
        assert!(held.borrow().contains_key(&1) && held.borrow().contains_key(&3));
        assert_eq!(*stale.borrow(), HashSet::from([1, 2]));
    }
}
