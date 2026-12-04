//! An inode's lease as the fs layer holds it (`autumn_fs::ino_lease`), from
//! a test's side: renew it, read its partition's events.

use std::time::Duration;

use autumn_client::ClusterClient;
use autumn_fs::ino_lease::{self, LeaseHolder};

/// Whether `holder` still holds `ino`'s lease (renewing it).
pub async fn held(c: &ClusterClient, holder: &LeaseHolder, ino: u64) -> bool {
    c.lease_heartbeat(holder, &[ino_lease::name(ino)]).await.pop().expect("one answer").expect("heartbeat").0
}

/// `holder`'s events in the partition issuing `ino`'s lease, waiting up to
/// `wait` for one: (ino, version, kind), ino 0 for a name that is no inode.
pub async fn events(c: &ClusterClient, holder: &LeaseHolder, ino: u64, wait: Duration) -> Vec<(u64, u64, u8)> {
    let part = c.lease_partition(&ino_lease::name(ino)).await.expect("lease partition");
    c.lease_poll(holder, part, wait)
        .await
        .expect("poll")
        .into_iter()
        .map(|e| (ino_lease::ino_of(&e.name).unwrap_or(0), e.version, e.kind))
        .collect()
}
