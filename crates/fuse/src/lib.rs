//! The kernel mount over the `fs/` tree.
//!
//! The filesystem itself — layout, namespace ops, data path, sessions — is
//! `autumn-fs`. This crate is only what a kernel mount adds: the
//! `fuser::Filesystem` impl (`ops`), the fuser<->compio channel (`bridge`),
//! the dispatch loop (`dispatch`) and the shards that run it (`shard`), the kernel cache invalidation thread
//! (`inval`), the read I/O pool (`read_pool`), daemon-side readahead
//! (`prefetch`), `df` on the mount (`statfs`), and the ONLY place core types
//! convert to `fuser` reply types (`attr`).

pub mod attr;
pub mod bridge;
pub mod deleg;
pub mod dispatch;
pub mod inval;
pub mod local;
pub mod ops;
pub mod prefetch;
pub mod read_pool;
pub mod readahead;
pub mod shard;
mod statfs;

/// Every FUSE daemon tunable (`autumn_params::fuse`), one per process.
pub fn params() -> &'static autumn_params::fuse::FuseParams {
    static PARAMS: std::sync::LazyLock<autumn_params::fuse::FuseParams> =
        std::sync::LazyLock::new(autumn_params::fuse::FuseParams::default);
    &PARAMS
}

/// Re-export `fuser` so downstream test crates (autumn-manager
/// inode-lease tests) can name the bridge-handler reply types
/// (`fuser::FileAttr`) without taking a direct dep on `fuser`.
pub use fuser;
