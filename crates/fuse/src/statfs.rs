//! `df` on the mount: one scalar triple out of the cluster's capacity facts.
//!
//! A byte's physical cost depends on where it is — `replicates` copies while
//! its extent is open, `(K+M)/K` once a sealed extent has been EC-converted —
//! and `statfs` has a single triple to say it in. So the price is MEASURED,
//! never assumed: `physical_used / logical size`, the extent nodes' own
//! footprint per logical byte. A cluster bootstrapped `--replication 1+0`
//! therefore reports what it really has free instead of a third of it, and one
//! at `5+0` does not report five times too much.
//!
//! NOT `autumn-op df`'s `AMPLIFICATION`, which divides `raw used` (statvfs) by
//! the same denominator. That answers how full the disks are, neighbours
//! included, and is the right numerator for it; here it would be read as the
//! cost of one of OUR bytes. On an extent-node filesystem shared with another
//! workload the two are nowhere near each other — a dev box holding 2.9 TiB of
//! something else and 0.5 GiB of Autumn gives a ratio in the thousands, and
//! `avail` came out a few tens of MB. `raw_free` is statvfs either way, so what
//! the neighbours took is already gone from it.
//!
//! What the triple means, in one currency (logical bytes, one copy):
//! - `used` = the cluster's live logical bytes (`logical_stored +
//!   logical_open_tail − logical_wal_debt`), de-amplified, dead bytes
//!   subtracted. EVERY namespace, not this mount's alone — the manager
//!   publishes one cluster-wide figure, and asking it per namespace needs a
//!   message that does not exist (`ClusterDfResp` is frozen client surface).
//! - `avail` = `raw_free` at that price.
//! - `size` = `used + avail`, so it GROWS as cold data converts to EC, the way
//!   CephFS's `MAX AVAIL` does.
//!
//! **Only a WHOLE snapshot prices a byte.** An extent node that did not answer
//! this tick contributes to neither `physical_used` nor `raw_free`, while the
//! manager's logical scan counts every extent whoever holds it — so a partial
//! snapshot divides a short numerator by the whole denominator and prices a
//! byte BELOW what it costs. Measured: one of three extent nodes killed took
//! the price from 3.0 to 2.0 and offered 390.7 GB where 260.5 GB fit. A
//! partial snapshot is therefore charged the last whole price against its own
//! `raw_free`, so a node going away shrinks `avail` instead of inflating it.
//!
//! The price is an average over what is stored, not the marginal cost of the
//! next byte: new data always lands in open extents at `replicates` and is
//! converted later, so a cluster whose data is mostly EC reports more free
//! space than a writer can actually use (at most `replicates / ((K+M)/K)`
//! times more). Reporting the marginal price needs each stream's
//! `replicates`, which no client-surface message carries.

use std::sync::Mutex;

use autumn_rpc::manager_rpc::ClusterDfResp;

use crate::bridge::StatfsData;

/// Block size the triple is reported in.
const BSIZE: u64 = 4096;

/// The inode counts stay constants. The tree's `[0x04]next_inode` is a
/// monotonic allocator — it counts numbers handed out, deleted ones included —
/// so it is not a count of live inodes, and nothing else counts them.
const FILES: u64 = 1 << 20;
const FFREE: u64 = 1 << 19;

/// What one logical byte costs on the disks, as the ratio of the two measured
/// sums it came from (no floats on the way to a block count).
#[derive(Clone, Copy)]
struct Price {
    physical: u64,
    logical: u64,
}

impl Price {
    /// Logical bytes that still fit in `raw_free` at this price.
    fn fits_in(self, raw_free: u64) -> u64 {
        // Never below 1x: a GC-truncated extent file is shorter than the
        // `sealed_length` the manager records for it, and a price under one
        // would offer more logical bytes than there is capacity to hold them.
        if self.physical <= self.logical {
            return raw_free;
        }
        ((raw_free as u128) * (self.logical as u128) / (self.physical as u128)) as u64
    }
}

/// The last whole snapshot's price, and the triple it produced: what a `df`
/// gets when this one cannot be priced (a silent node) or cannot be answered
/// at all (the 2 s bound, a manager restart). A mount that has been told once
/// keeps telling the same; only one that never was reports `unknown`.
static LAST: Mutex<(Option<Price>, Option<StatfsData>)> = Mutex::new((None, None));

fn remember(price: Price, s: StatfsData) -> StatfsData {
    *LAST.lock().unwrap_or_else(|p| p.into_inner()) = (Some(price), Some(s));
    s
}

fn last_price() -> Option<Price> {
    LAST.lock().unwrap_or_else(|p| p.into_inner()).0
}

/// The last triple a whole snapshot produced, or `unknown` if there is none.
pub(crate) fn recall() -> StatfsData {
    LAST.lock().unwrap_or_else(|p| p.into_inner()).1.unwrap_or_else(unknown)
}

/// What `df` shows for a mount whose cluster has never answered: all zeros, so
/// an unknown capacity reads as unknown. It used to be a plausible 4 TiB /
/// 2 TiB, which looks exactly like a healthy small cluster.
pub(crate) fn unknown() -> StatfsData {
    StatfsData { blocks: 0, bfree: 0, bavail: 0, files: FILES, ffree: FFREE, bsize: BSIZE as u32, namelen: 255 }
}

fn triple(used: u64, avail: u64) -> StatfsData {
    let avail_blocks = avail / BSIZE;
    StatfsData {
        blocks: (used.saturating_add(avail) / BSIZE).max(1),
        bfree: avail_blocks,
        bavail: avail_blocks,
        files: FILES,
        ffree: FFREE,
        bsize: BSIZE as u32,
        namelen: 255,
    }
}

/// What a snapshot says, before any process state is touched.
enum Answer {
    /// A whole snapshot that priced its own bytes: remember both.
    Priced(Price, StatfsData),
    /// A triple that must not become the remembered one (a fresh cluster, or a
    /// snapshot charged the last whole price: a partial one, or one with no
    /// logical size yet).
    Plain(StatfsData),
    /// Nothing to say — the caller answers with what it was told last.
    Unpriceable,
}

/// Pure: what `df` should show for this snapshot, given the last whole price.
fn decide(df: &ClusterDfResp, last: Option<Price>) -> Answer {
    if df.raw_total == 0 {
        return Answer::Unpriceable;
    }
    // `all` on an empty list is true, and an answer with no nodes in it must
    // not pass for a whole one.
    let whole = !df.per_node.is_empty() && df.per_node.iter().all(|n| n.online);
    let logical = df.logical_stored.saturating_add(df.logical_open_tail);
    let used = logical.saturating_sub(df.logical_wal_debt);
    if whole {
        if logical > 0 && df.physical_used > 0 {
            let price = Price { physical: df.physical_used, logical };
            return Answer::Priced(price, triple(used, price.fits_in(df.raw_free)));
        }
        if logical == 0 {
            // No logical size in this snapshot, so no ratio to take from it.
            return Answer::Plain(match last {
                // The manager has not scanned yet (a new leader): the stored
                // bytes still cost what they did, so both halves are charged
                // the last price. `used` is then the footprint de-amplified,
                // dead bytes included.
                Some(price) => triple(price.fits_in(df.physical_used), price.fits_in(df.raw_free)),
                // A fresh cluster: what it holds, in physical bytes, which is
                // its own bytes and never a neighbour's.
                None => triple(df.physical_used, df.raw_free),
            });
        }
    }
    // Partial, or whole but not yet able to price its own bytes (a multi-shard
    // node hands shard 0 its footprint every 60 s, so a burst can outrun it).
    // Charge the last whole price against this snapshot's own free space.
    match last {
        Some(price) if logical > 0 => Answer::Plain(triple(used, price.fits_in(df.raw_free))),
        _ => Answer::Unpriceable,
    }
}

/// The triple for a cluster-df answer. A whole, priceable snapshot is
/// remembered on the way out; anything else falls back to what it told us last.
pub(crate) fn map(df: &ClusterDfResp) -> StatfsData {
    match decide(df, last_price()) {
        Answer::Priced(price, s) => remember(price, s),
        Answer::Plain(s) => s,
        Answer::Unpriceable => recall(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use autumn_rpc::manager_rpc::NodeCapWire;

    const TIB: u64 = 1 << 40;

    fn node(online: bool) -> NodeCapWire {
        NodeCapWire { node_id: 1, total: 0, free: 0, extent_bytes: 0, online, disks: vec![] }
    }

    /// A snapshot every node answered: 30 TiB of disks, 12 TiB free, and
    /// `physical`/`logical` as measured.
    fn whole(physical: u64, logical_open_tail: u64, wal_debt: u64) -> ClusterDfResp {
        ClusterDfResp {
            code: 0,
            message: String::new(),
            raw_total: 30 * TIB,
            raw_free: 12 * TIB,
            physical_used: physical,
            logical_stored: 0,
            logical_open_tail,
            logical_wal_debt: wal_debt,
            node_count: 3,
            last_update_ms: 0,
            logical_last_update_ms: 0,
            per_node: vec![node(true), node(true), node(true)],
        }
    }

    /// The triple `decide` produces, whichever arm it took.
    fn priced(df: &ClusterDfResp, last: Option<Price>) -> StatfsData {
        match decide(df, last) {
            Answer::Priced(_, s) | Answer::Plain(s) => s,
            Answer::Unpriceable => panic!("snapshot carried no capacity"),
        }
    }

    fn bytes(s: &StatfsData) -> (u64, u64) {
        (s.blocks * BSIZE - s.bavail * BSIZE, s.bavail * BSIZE)
    }

    /// Three replicas and nothing converted: the price comes out of the facts,
    /// so this is the mapping `df` had hardcoded.
    #[test]
    fn a_three_replica_cluster_reports_a_third_of_its_free_space() {
        let s = priced(&whole(18 * TIB, 6 * TIB, 0), None);
        assert_eq!(bytes(&s), (6 * TIB, 4 * TIB), "6 TiB stored at 3x, 12 TiB raw free");
    }

    /// The one the hardcoded factor got wrong: `--replication 1+0` had two
    /// thirds of its free space hidden.
    #[test]
    fn a_single_replica_cluster_reports_all_of_its_free_space() {
        let s = priced(&whole(18 * TIB, 18 * TIB, 0), None);
        assert_eq!(bytes(&s), (18 * TIB, 12 * TIB));
    }

    /// And the other way: five replicas had `df` offering five times what a
    /// writer could use.
    #[test]
    fn a_five_replica_cluster_reports_a_fifth() {
        let mut df = whole(20 * TIB, 4 * TIB, 0);
        df.raw_free = 10 * TIB;
        assert_eq!(bytes(&priced(&df, None)).1, 2 * TIB);
    }

    /// Once sealed data is EC-converted its bytes cost `(K+M)/K`, and the same
    /// division reports the space that frees up. Not measured on a live
    /// cluster — see `crates/fuse/CLAUDE.md`.
    #[test]
    fn a_converted_cluster_reports_the_space_its_conversion_freed() {
        // 8 TiB stored as 4+1 = 10 TiB of shards, 10 TiB raw free at 1.25x.
        let mut df = whole(10 * TIB, 8 * TIB, 0);
        df.raw_free = 10 * TIB;
        assert_eq!(bytes(&priced(&df, None)), (8 * TIB, 8 * TIB));
    }

    /// Dead bytes are stored but not live, so they leave `used` and stay in the
    /// price (they occupy their replicas until GC punches them).
    #[test]
    fn dead_bytes_are_not_used_but_still_cost_capacity() {
        let s = priced(&whole(18 * TIB, 6 * TIB, TIB), None);
        assert_eq!(bytes(&s), (5 * TIB, 4 * TIB), "one TiB of the six is dead");
    }

    /// A node that did not answer leaves its bytes out of `physical_used` AND
    /// its free space out of `raw_free`, so pricing from it would offer more
    /// than fits. The last whole price is charged against what is left.
    #[test]
    fn a_silent_node_does_not_make_the_price_look_cheaper() {
        // Whole: 6 TiB stored at 3x on three nodes, 12 TiB free.
        let Answer::Priced(price, _) = decide(&whole(18 * TIB, 6 * TIB, 0), None) else {
            panic!("a whole snapshot prices its bytes");
        };
        // One of the three goes silent: a third of the footprint and a third of
        // the free space leave the snapshot with it.
        let mut df = whole(12 * TIB, 6 * TIB, 0);
        df.raw_free = 8 * TIB;
        df.per_node = vec![node(true), node(true), node(false)];
        let s = priced(&df, Some(price));
        assert_eq!(bytes(&s).1 / BSIZE, (8 * TIB / 3) / BSIZE, "8 TiB free still costs 3x");
        // Pricing the partial snapshot itself would have read 12/6 = 2x and
        // offered 4 TiB — half as much again as fits.
        assert!(bytes(&s).1 < 4 * TIB);
        // With no price ever taken there is nothing to charge it at.
        assert!(matches!(decide(&df, None), Answer::Unpriceable));
    }

    /// Before the manager's read-only scan has produced a logical size there is
    /// no ratio to take, and what the cluster holds is reported in physical
    /// bytes — its own, never a neighbour's on a shared filesystem.
    #[test]
    fn a_fresh_cluster_reports_what_it_holds() {
        let s = priced(&whole(0, 0, 0), None);
        assert_eq!(bytes(&s), (0, 12 * TIB), "nothing stored, all of it free");
    }

    /// A whole snapshot whose logical size is not out yet (a new manager
    /// leader before its first scan) is charged the last price, both halves.
    /// Unpriced, a three-replica cluster offered three times what fits.
    #[test]
    fn a_snapshot_without_a_logical_size_is_charged_the_last_price() {
        let Answer::Priced(price, _) = decide(&whole(18 * TIB, 6 * TIB, 0), None) else {
            panic!("a whole snapshot prices its bytes");
        };
        let unscanned = whole(18 * TIB, 0, 0);
        assert_eq!(bytes(&priced(&unscanned, Some(price))), (6 * TIB, 4 * TIB));
        // It must not become the remembered answer either.
        assert!(matches!(decide(&unscanned, Some(price)), Answer::Plain(_)));
    }

    /// A GC-truncated extent file is shorter than the `sealed_length` the
    /// manager records for it; the price floor keeps `avail` from exceeding the
    /// capacity behind it.
    #[test]
    fn the_price_never_falls_below_one() {
        let mut df = whole(8 * TIB, 9 * TIB, 0);
        df.raw_free = 22 * TIB;
        assert_eq!(bytes(&priced(&df, None)).1, 22 * TIB);
    }

    /// A cluster with no disks reported says nothing, rather than saying zero.
    #[test]
    fn an_empty_snapshot_maps_to_nothing() {
        let mut df = whole(0, 0, 0);
        df.raw_total = 0;
        assert!(matches!(decide(&df, None), Answer::Unpriceable));
    }

    /// `size` is `used + avail`, not the raw capacity: it grows as cold data
    /// converts and frees the copies it was holding.
    #[test]
    fn size_is_used_plus_avail() {
        let mut df = whole(18 * TIB, TIB, 0);
        df.logical_stored = 5 * TIB;
        let s = priced(&df, None);
        assert_eq!(s.blocks, (10 * TIB) / BSIZE, "6 TiB used + 4 TiB avail");
        assert_eq!(s.bfree, (4 * TIB) / BSIZE);
        assert_eq!(s.bavail, s.bfree);
    }

    /// A `df` the manager does not answer repeats the last one it did, so a
    /// mount that has reported its capacity never goes back to reporting none.
    /// The only test that touches the process-global state; keep it that way,
    /// or the module's tests become order-dependent (they share a process).
    #[test]
    fn an_unanswered_df_repeats_the_last_answer() {
        let df = whole(18 * TIB, 6 * TIB, 0);
        let before = map(&df);
        assert_eq!(bytes(&before), (6 * TIB, 4 * TIB));
        assert_eq!((recall().blocks, recall().bavail), (before.blocks, before.bavail));
        // A snapshot with no capacity in it does not overwrite that.
        let mut none = df.clone();
        none.raw_total = 0;
        assert_eq!(map(&none).bavail, before.bavail);
    }

    #[test]
    fn an_unknown_capacity_reads_as_unknown() {
        let s = unknown();
        assert_eq!((s.blocks, s.bfree, s.bavail), (0, 0, 0));
        assert_eq!(s.namelen, 255, "a nameless mount is a different claim");
    }
}
