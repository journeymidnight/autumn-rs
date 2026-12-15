//! Leases on inodes. A file's lease is named by its inode key and issued by
//! the partition holding that key (`autumn_client::lease`); a write under it
//! carries the name and the writer slot's epoch (`write_lease`).
//!
//! Asking waits out what the partition says to wait for (a forced take-over's
//! grace, a reopen's grace and broadcast, a previous writer's validations
//! being taken back) within the client's RPC timeout; a conflict is answered
//! at once.

use std::time::Duration;

use anyhow::{anyhow, Result};
use autumn_client::lease::{Grant, Want};
use autumn_client::{ClusterClient, WriteLease};

pub use autumn_client::lease::LeaseHolder;

/// The lease name of inode `ino`: its key.
pub fn name(ino: u64) -> Vec<u8> {
    crate::key::inode_key(ino)
}

/// The inode a lease name (an event's) names; None for any other name.
pub fn ino_of(name: &[u8]) -> Option<u64> {
    crate::key::parse_inode_key(name)
}

/// A write under `ino`'s writer slot at `epoch`.
pub fn write_lease(ino: u64, epoch: u64) -> WriteLease {
    WriteLease::new(name(ino), epoch)
}

/// A writer slot held on an inode (a file's, or a publishing session's):
/// what fs code passes around, `Copy`; its `WriteLease` names the inode key.
/// `ANON` (ino 0) = no lease.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InoLease {
    pub ino: u64,
    pub lease_epoch: u64,
}

impl InoLease {
    pub const ANON: InoLease = InoLease { ino: 0, lease_epoch: 0 };
}

impl From<InoLease> for WriteLease {
    fn from(l: InoLease) -> WriteLease {
        match l.ino {
            0 => WriteLease::ANON,
            ino => write_lease(ino, l.lease_epoch),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Granted {
    /// A writer's epoch (what its writes carry); for a reader a hint.
    pub version: u64,
    /// With `with_value`: the inode as stored.
    pub value: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub enum AcquireResult {
    Granted(Granted),
    /// Another client's holding refuses it.
    Conflict { message: String },
    /// Still to wait when the timeout ran out (a forced take-over's grace).
    RevokePending { eta: Duration },
    /// `with_value` and the inode does not exist: nothing granted.
    NotFound,
}

fn budget(client: &ClusterClient) -> Duration {
    client.rpc_timeout().unwrap_or(Duration::from_secs(30))
}

async fn ask(client: &ClusterClient, holder: &LeaseHolder, lease: Vec<u8>, ino: u64, mode: u8, force: bool, with_value: bool) -> Result<AcquireResult> {
    let mut want = Want::new(lease, mode);
    want.force = force;
    want.with_value = with_value;
    let answer = client.lease_acquire_waiting(holder, &[want], budget(client)).await.pop().expect("one answer per name");
    match answer.map_err(|e| anyhow!("lease on ino {ino}: {e}"))? {
        Grant::Granted { version, value, .. } => Ok(AcquireResult::Granted(Granted { version, value })),
        Grant::Conflict(message) => Ok(AcquireResult::Conflict { message }),
        Grant::RevokePending(eta) => Ok(AcquireResult::RevokePending { eta }),
        Grant::NotFound => Ok(AcquireResult::NotFound),
        Grant::Unavailable(why) => Err(anyhow!("lease on ino {ino} unavailable: {why}")),
        Grant::Invalid(why) => Err(anyhow!("lease on ino {ino}: {why}")),
        Grant::SettleFirst(_) => Err(anyhow!("lease on ino {ino}: answered settle-first, never asked to read pending keys")),
    }
}

/// Ask for `mode` on `ino`.
pub async fn acquire(client: &ClusterClient, holder: &LeaseHolder, ino: u64, mode: u8) -> Result<AcquireResult> {
    ask(client, holder, name(ino), ino, mode, false, false).await
}

/// `acquire`, also reading the inode (`Granted::value`); `NotFound` when it
/// does not exist.
pub async fn acquire_with_value(client: &ClusterClient, holder: &LeaseHolder, ino: u64, mode: u8) -> Result<AcquireResult> {
    ask(client, holder, name(ino), ino, mode, false, true).await
}

/// `acquire` of a writer slot that deposes another client's after its grace.
pub async fn acquire_force(client: &ClusterClient, holder: &LeaseHolder, ino: u64, mode: u8) -> Result<AcquireResult> {
    ask(client, holder, name(ino), ino, mode, true, false).await
}

/// Give back everything held on `ino`; the name's version after it.
pub async fn release(client: &ClusterClient, holder: &LeaseHolder, ino: u64) -> Result<u64> {
    let answer = client.lease_release(holder, &[name(ino)], budget(client)).await.pop().expect("one answer per name");
    answer.map_err(|e| anyhow!("release lease on ino {ino}: {e}"))
}

/// The name of `ino`'s whole-file lock lease (`key::lock_key`), the one
/// `flock` is arbitrated on. A different name from the write fence's, so a
/// lock neither takes nor loses the writer slot a write fd holds.
pub fn lock_name(ino: u64) -> Vec<u8> {
    crate::key::lock_key(ino)
}

/// Ask for `mode` on `ino`'s LOCK name (`file_lock` maps a shared lock to
/// `MODE_STABLE` and an exclusive one to `MODE_WRITE`).
pub async fn acquire_lock(client: &ClusterClient, holder: &LeaseHolder, ino: u64, mode: u8) -> Result<AcquireResult> {
    ask(client, holder, lock_name(ino), ino, mode, false, false).await
}

/// Give back everything this session holds on `ino`'s lock name.
pub async fn release_lock(client: &ClusterClient, holder: &LeaseHolder, ino: u64) -> Result<u64> {
    let answer = client.lease_release(holder, &[lock_name(ino)], budget(client)).await.pop().expect("one answer per name");
    answer.map_err(|e| anyhow!("release the lock lease on ino {ino}: {e}"))
}
