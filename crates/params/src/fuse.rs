//! autumn-fuse parameters. One process-wide instance: `autumn_fuse::params()`.

use crate::MIB;

crate::params! {
    /// Every FUSE daemon parameter.
    pub struct FuseParams("fuse") {
        // ── Process ──────────────────────────────────────────────────────
        /// Mount point.
        [required] mountpoint: std::path::PathBuf;
        /// Manager endpoints.
        manager: String = "127.0.0.1:9001".into();
        transport: crate::Transport;
        /// Credential file (`<principal>\n<hex>`, from `autumn-op
        /// principal-create`); needed when the cluster protects `fs/`.
        credential_file: Option<std::path::PathBuf>;
        /// Let other users access the mount.
        [switch] allow_other: bool;
        /// Read extents of 64 KiB and more straight from the extent nodes
        /// (a failed direct read falls back to the PS).
        direct_read: bool = true;
        /// Lease identity of this mount (default: the host name).
        host: Option<String>;

        /// Shards the mount's requests run on: each handles its own inodes'
        /// requests one at a time, so a request waits only behind its shard.
        meta_shards: u64 = 16, [1, 256];
        /// Read I/O threads, each with its own runtime and cluster client
        /// (0 = reads stay on the dispatcher).
        read_io_threads: usize = 4, [0, 256];
        /// Memory the daemon may hold for its own readahead, MiB (0 = off;
        /// needs read-io-threads > 0).
        prefetch_mem_mb: u64 = 1024, [0, 1_048_576];
        /// Prefetch unit; blocks start at multiples of it.
        prefetch_block_bytes: u64 = 4 * MIB, [64 * 1024, 256 * MIB];
        /// How far ahead of a reader's front blocks are kept in flight; a
        /// front never gets more than its even share of prefetch-mem-mb.
        prefetch_window_bytes: u64 = 64 * MIB, [64 * 1024, 16 * 1024 * MIB];
        /// A READ this close to a front continues it (one kernel readahead
        /// window).
        prefetch_front_tolerance_bytes: u64 = 2 * MIB, [0, 256 * MIB];
        /// A run is sequential once it has read this much.
        prefetch_min_run_bytes: u64 = 3 * MIB, [0, 1024 * MIB];
        /// Sequential fronts tracked per file.
        prefetch_max_fronts: usize = 16, [1, 1024];
        /// A prefetched block nobody read is freed after this long.
        prefetch_idle_secs: u64 = 5, [1, 3600];
        /// Kernel readahead window for this mount, KiB, written to the bdi on
        /// the first request after INIT (0 = leave the kernel's 128 KiB). Best
        /// effort: a /sys that is absent or read-only only logs a warning.
        readahead_kb: u64 = 2048, [0, 1_048_576];
        /// Answer a close before its data is durable: the shard writes closed
        /// files in batches, and fsync waits. A file closed but not yet
        /// written is lost if the daemon or host dies.
        write_behind: bool = false;
        /// Closed files a shard gathers before writing them out.
        write_behind_files: usize = 64, [1, 4096];
        /// Buffered bytes a shard gathers before writing them out.
        write_behind_bytes: u64 = 64 * MIB, [MIB, 4096 * MIB];
        /// Longest a closed file waits for others to join its batch.
        write_behind_delay_ms: u64 = 2, [0, 1000];
        /// Delegate to this mount a directory it keeps changing: its names
        /// are read once and LOOKUP / READDIR answered from them until
        /// another client changes it.
        dir_delegation: bool = true;
        /// How long a delegated directory's first local change waits for
        /// others to join its batch.
        deleg_batch_delay_ms: u64 = 2, [0, 10_000];
        /// How long a directory's attributes, read or written by this mount,
        /// are answered without a read (0 = always read). Another mount's change
        /// to a directory shows this much later at most.
        dir_attr_ttl_ms: u64 = 1000, [0, 60_000];
        /// Kernel attr/entry cache TTL.
        attr_ttl_secs: u64 = 30, [0, 86_400];
        /// Background requests (readahead READs) the kernel keeps in flight; the
        /// congestion threshold is 3/4 of it.
        max_background: u16 = 64, [1, 21_845];
        /// Deadline of one request handed from a FUSE thread to the runtime.
        reply_timeout_secs: u64 = 30, [1, 3600];
        /// Period of the sync of dirty files.
        dirty_sync_secs: u64 = 30, [1, 3600];
        /// How long the mount waits for the cluster at startup.
        cluster_ready_timeout_secs: u64 = 60, [1, 3600];
    }
}

impl crate::CrossCheck for FuseParams {
    fn cross_check(&self) -> Result<(), String> {
        if self.prefetch_window_bytes.get() < self.prefetch_block_bytes.get() {
            return Err(format!(
                "prefetch-window-bytes {} is below prefetch-block-bytes {}",
                self.prefetch_window_bytes.get(),
                self.prefetch_block_bytes.get()
            ));
        }
        // A floor on the configuration, chosen, not a runtime invariant: a
        // front's share of the budget is clamped up to one block, so below this
        // even a single file at full fan-out asks for more than the budget
        // holds. Two such files exceed it anyway and the cache refuses the
        // excess, which is why this is a floor and not an invariant. Kept as a
        // refusal by decision, so the message has to say what to change: it
        // turns budgets of 1-63 MiB that used to start into an exit.
        let (budget, block) = (self.prefetch_mem_mb.get() * MIB, self.prefetch_block_bytes.get());
        let fronts = self.prefetch_max_fronts.get() as u64;
        let per_front = budget / fronts;
        if budget > 0 && per_front < block {
            let (least_mb, fits) = budget_floor_advice(budget, block, fronts);
            let fewer = fits.map_or(String::new(), |f| format!(", or --prefetch-max-fronts {f} or fewer"));
            return Err(format!(
                "prefetch-mem-mb {} is {per_front} bytes per front at prefetch-max-fronts {fronts}, under one prefetch-block-bytes ({block}): \
                 a single file reading on all {fronts} of its fronts cannot be given one block each, so the cache refuses the excess. \
                 Pass --prefetch-mem-mb {least_mb} or more{fewer}, or --prefetch-mem-mb 0 to turn the daemon's readahead off",
                self.prefetch_mem_mb.get(),
            ));
        }
        Ok(())
    }
}

/// What the budget floor's message tells an operator to do: the smallest
/// `prefetch-mem-mb` that would pass, and the largest `prefetch-max-fronts`
/// this budget would carry (`None` when it cannot hold even one block, where
/// lowering the fan-out cannot help). Both have to pass the check that just
/// refused them, which is what the test pins — advice that does not work is
/// invisible to every other test.
fn budget_floor_advice(budget: u64, block: u64, fronts: u64) -> (u64, Option<u64>) {
    let fits = budget / block;
    ((fronts * block).div_ceil(MIB), (fits > 0).then_some(fits))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_budget_floors_advice_passes_the_check_that_refused_it() {
        for block in [64 * 1024, MIB, 4 * MIB, 7 * MIB + 1, 256 * MIB] {
            for fronts in [1u64, 2, 15, 16, 1023, 1024] {
                for mem_mb in [1u64, 2, 31, 32, 63, 64, 1000, 1_048_576] {
                    let budget = mem_mb * MIB;
                    if budget / fronts >= block {
                        continue; // taken as it is
                    }
                    let (least_mb, fits) = budget_floor_advice(budget, block, fronts);
                    let at = format!("block {block}, fronts {fronts}, mem_mb {mem_mb}");
                    assert!((1..=1_048_576).contains(&least_mb), "mem-mb {least_mb} out of range at {at}");
                    assert!(least_mb * MIB / fronts >= block, "advised mem-mb {least_mb} still refused at {at}");
                    match fits {
                        Some(f) => {
                            assert!((1..=1024).contains(&f), "max-fronts {f} out of range at {at}");
                            assert!(f < fronts, "advised max-fronts {f} is not a lowering at {at}");
                            assert!(budget / f >= block, "advised max-fronts {f} still refused at {at}");
                        }
                        None => assert!(budget < block, "fan-out advice withheld though a block fits at {at}"),
                    }
                }
            }
        }
    }
}

