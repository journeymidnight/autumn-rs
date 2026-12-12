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
        // excess, which is why this is a floor and not an invariant. It refuses
        // budgets of 1-63 MiB that used to start.
        let budget = self.prefetch_mem_mb.get() << 20;
        let per_front = budget / self.prefetch_max_fronts.get() as u64;
        if budget > 0 && per_front < self.prefetch_block_bytes.get() {
            return Err(format!(
                "prefetch-mem-mb {} leaves {} bytes per front at prefetch-max-fronts {}, below prefetch-block-bytes {}",
                self.prefetch_mem_mb.get(),
                per_front,
                self.prefetch_max_fronts.get(),
                self.prefetch_block_bytes.get()
            ));
        }
        Ok(())
    }
}

