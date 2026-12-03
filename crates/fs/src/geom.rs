//! the fs-wide DECLARED stripe geometry.
//!
//! Geometry is a policy value and `[0x04]stripe_geom` is its authoritative home.
//! It used to have none: `autumnfs` reverse-engineered the lane count from the
//! CURRENT partition split points on every large-file create. Partitions are the
//! manager's elastic placement unit — it splits, merges and rebalances them
//! autonomously — so deriving a durable per-file property from a mutable
//! placement artifact drifted silently.
//!
//! `autumnfs` shares this exact reader with the mount. One implementation, no
//! drift — the duplication this replaces is what let the CLI
//! hardcode the wire prefix `b"fs/"`.
//!
//! What stays per-file is the STAMP (`InodeMeta.stripe`): every file remains
//! self-describing, so reads never consult cluster shape and any
//! split/merge/rebalance leaves existing files correct. Only the write-side
//! derivation moves here.

use anyhow::{anyhow, Result};

use crate::key;
use crate::schema::{self, StripeLayout};

/// Read the fs-wide stripe geometry, falling back to the built-in default.
///
/// - `Ok(geom)` where the key exists — the fs declared its own geometry.
/// - `Ok(default)` when the key is ABSENT — `DEFAULT_STRIPE_LANES` lanes. Lanes
///   are a property of the KEY LAYOUT, not of the current partition map, so an
///   fs that was never presplit still stripes; the lanes simply all live in one
///   partition until someone cuts them apart. That is what makes a later split
///   pay off retroactively for files written before it.
/// - `Err` — a hard KV error. **PROPAGATES.** The detection this replaces
///   swallowed every failure into `lanes = 1`, so one transient manager blip at
///   create time produced a permanently single-partition large file whose only
///   symptom was "throughput is mysteriously bad" — the hardest class to
///   diagnose. A loud, immediate, retryable refusal is strictly better. Note the
///   asymmetry that makes the default safe: "absent" is a legitimate steady
///   state (nobody ran presplit), while an error is not, so only the latter is
///   allowed to fail the caller.
///
/// Callers read this ONCE per session (`autumnfs` per invocation) and cache it;
/// it is not a per-file lookup.
pub async fn read_stripe_geom(client: &autumn_client::ClusterClient) -> Result<StripeLayout> {
    let bytes = client
        .get(&key::stripe_geom_key())
        .await
        .map_err(|e| anyhow!("read declared stripe geometry: {e}"))?;
    match bytes {
        Some(b) => {
            schema::decode_stripe_geom(&b).map_err(|e| anyhow!("declared stripe geometry is corrupt: {e}"))
        }
        None => Ok(StripeLayout {
            lanes: schema::DEFAULT_STRIPE_LANES,
            unit_bytes: schema::MAX_EXTENT as u32,
        }),
    }
}

/// Declare the fs-wide stripe geometry.
///
/// Written by `autumn-op namespace-create --name fs --parts N` in the SAME command
/// that cuts the lane boundaries, so the declaration and the placement cannot be
/// created out of step.
pub async fn write_stripe_geom(
    client: &autumn_client::ClusterClient,
    layout: &StripeLayout,
) -> Result<()> {
    layout.checked().map_err(|e| anyhow!(e))?;
    client
        .put(&key::stripe_geom_key(), schema::encode_stripe_geom(layout), autumn_client::WriteOptions::default())
        .await
        .map_err(|e| anyhow!("declare stripe geometry: {e}"))
}

/// The declared geometry, read once per session.
pub async fn declared(state: &mut crate::state::FsState) -> Result<StripeLayout> {
    if state.stripe_geom.is_none() {
        state.stripe_geom = Some(read_stripe_geom(&state.client).await?);
    }
    Ok(state.stripe_geom.clone().expect("just set"))
}
