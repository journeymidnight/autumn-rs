//! `autumn-convert` — the persisted-format conversions a release needs, one
//! subcommand each, run once against a stopped cluster. A subcommand is
//! deleted in a later release. The conversions themselves live beside the
//! formats they produce (`autumn_partition_server::checkpoint_convert`).
//!
//! ```text
//! autumn-convert checkpoint --manager HOST:PORT --cluster-secret-file F
//!                    [--dry-run] [--part ID]... [--parallel N]
//!                    [--max-extent-size-bytes N]
//!     every PS stopped, manager and extent nodes up: each partition's
//!     checkpoint record from 0.4.x's form to the current one (envelope ACK1
//!     -> ACK2, with an empty lease table)
//!
//! autumn-convert fs-v7 --manager HOST:PORT --etcd HOST:PORT,... [etcd auth
//!                    flags as below] [--credential-file F] [--dry-run]
//!                    [--parallel N]
//!     every fs client stopped (mounts, S3 gateways, `autumn.Fs`), the cluster
//!     up: the `fs` tree from schema 5 (0.4.x) to 7 (`autumn_fs::convert_v7`),
//!     and its inode counter raised to the managers' (etcd
//!     `autumn-rs/fs/next_inode`)
//!
//! autumn-convert disk-records --etcd HOST:PORT,... [--etcd-user U
//!                    --etcd-password-file F] [--etcd-cacert F [--etcd-cert F
//!                    --etcd-key F]] [--dry-run]
//!     every manager stopped: each disks/<id> record without `online`
//!     (`autumn_manager::disk_convert`)
//! ```

use std::process::ExitCode;
use std::rc::Rc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use futures::stream::{self, StreamExt};

use autumn_params::convert::ConvertParams;
use autumn_partition_server::checkpoint_convert::{convert_partition, Outcome};
use autumn_rpc::manager_rpc::{self, rkyv_decode, rkyv_encode};
use autumn_stream::{normalize_endpoint, ConnPool};

const USAGE: &str = "usage: autumn-convert <checkpoint|disk-records|fs-v7> [flags]";

/// The manager evicts a PS it has not heard from in 10 s.
const LIVE_PS_HEARTBEAT_SECS: u64 = 10;

fn main() -> ExitCode {
    let p = ConvertParams::default();
    let rest = autumn_params::parse_or_exit(USAGE, &[&p], autumn_params::Positional::Anywhere);
    if rest.iter().any(|w| w == "-h" || w == "--help") {
        print!("{}", autumn_params::help_text(USAGE, &[&p]));
        return ExitCode::SUCCESS;
    }
    let cmd = match rest.as_slice() {
        [c] => c.as_str(),
        [] => {
            eprintln!("error: no subcommand\n{USAGE}");
            return ExitCode::from(2);
        }
        _ => {
            eprintln!("error: one subcommand, got {rest:?}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let rt = match compio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("autumn-convert: runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let r = match cmd {
        "checkpoint" => rt.block_on(checkpoint_cmd(&p)),
        "disk-records" => rt.block_on(disk_records_cmd(&p)),
        "fs-v7" => rt.block_on(fs_v7_cmd(&p)),
        other => {
            eprintln!("error: unknown subcommand {other:?}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match r {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("autumn-convert {cmd}: {e:#}");
            ExitCode::FAILURE
        }
    }
}

async fn fs_v7_cmd(p: &ConvertParams) -> Result<()> {
    let manager = p.manager.get();
    let client = match p.credential_file.get() {
        Some(path) => {
            let (principal, secret) = autumn_client::read_credential_file(&path).context("--credential-file")?;
            autumn_client::ClusterClient::connect_with_credential(&manager, "fs", principal, secret)
                .await
                .context("connect to manager (with credential)")?
        }
        None => autumn_client::ClusterClient::connect(&manager, "fs").await.context("connect to manager")?,
    };
    // 0.4.x's managers handed out every inode number; the tree takes over
    // from where they stopped.
    let etcd = etcd_client(p).await?;
    // An etcd of another cluster has no counter or a smaller one, and either
    // would read as "nothing to raise".
    let resp = client
        .mgr_call(manager_rpc::MSG_GET_CLUSTER_ID, rkyv_encode(&manager_rpc::GetClusterIdReq {}))
        .await
        .context("ask the manager for its cluster id")?;
    let resp: manager_rpc::GetClusterIdResp = rkyv_decode(&resp).map_err(|e| anyhow!("decode the cluster id: {e}"))?;
    if resp.code != manager_rpc::CODE_OK {
        bail!("the manager's cluster id: code {}: {}", resp.code, resp.message);
    }
    let theirs = etcd.get(CLUSTER_ID_KEY).await.context("read the cluster id from etcd")?;
    let theirs = theirs.kvs.first().map(|kv| String::from_utf8_lossy(&kv.value).into_owned());
    if theirs.as_deref() != Some(resp.cluster_id.as_str()) {
        let held = theirs.map_or("no cluster id".to_string(), |id| format!("cluster id {id}"));
        bail!("--etcd holds {held}, the manager is in cluster {}: give the etcd the managers use", resp.cluster_id);
    }
    let got = etcd.get(INODE_COUNTER_KEY).await.context("read the managers' inode counter")?;
    let inode_counter = match got.kvs.first() {
        None => None,
        Some(kv) => Some(u64::from_be_bytes(kv.value.as_slice().try_into().map_err(|_| {
            anyhow!("{INODE_COUNTER_KEY} holds {} bytes, want 8", kv.value.len())
        })?)),
    };
    let dry_run = p.dry_run.get();
    let t = Instant::now();
    let r = autumn_fs::convert_v7::convert(&client, p.parallel.get(), dry_run, inode_counter).await?;
    let secs = t.elapsed().as_secs_f64();
    let mib = r.first_unit_bytes as f64 / (1 << 20) as f64;
    let stamp = match r.stamp {
        Some(autumn_fs::convert_v7::CONVERTING) => "5, a stopped conversion".to_string(),
        s => s.unwrap_or_default().to_string(),
    };
    match (r.stamp, dry_run) {
        (_, true) => println!(
            "fs schema {stamp}: {} schema-5 inodes to convert, all decode; at most {} first units to move, {mib:.1} MiB",
            r.inodes, r.first_units
        ),
        (Some(autumn_fs::schema::SCHEMA_VERSION), false) if r.inodes == 0 => println!("fs schema 7: nothing to convert"),
        (_, false) => println!(
            "fs schema 5 -> 7: {} inodes converted, {} first units moved ({mib:.1} MiB) in {secs:.1} s",
            r.inodes, r.first_units
        ),
    }
    match (inode_counter, r.inode_counter) {
        (Some(from), Some(at)) => println!(
            "inode counter: {} {at} (the managers' counter: {from})",
            if dry_run { "would be" } else { "at" }
        ),
        _ => println!("inode counter: the managers have none ({INODE_COUNTER_KEY} absent), nothing to raise"),
    }
    Ok(())
}

/// The managers' inode counter in 0.4.x: the next number they would grant.
const INODE_COUNTER_KEY: &str = "autumn-rs/fs/next_inode";

/// Where the managers keep the cluster id.
const CLUSTER_ID_KEY: &str = "autumn-rs/cluster_id";

async fn etcd_client(p: &ConvertParams) -> Result<autumn_etcd::EtcdClient> {
    let mut endpoints: Vec<autumn_etcd::EtcdEndpoint> = Vec::new();
    for item in p.etcd.get().join(",").split(',').filter(|s| !s.trim().is_empty()) {
        let name = autumn_etcd::EtcdEndpoint::new(item).server_name;
        for sa in autumn_transport::resolve_host_port(item).map_err(|e| anyhow!("--etcd: {e}"))? {
            endpoints.push(autumn_etcd::EtcdEndpoint { addr: sa.to_string(), server_name: name.clone() });
        }
    }
    if endpoints.is_empty() {
        bail!("--etcd is required");
    }
    let config = autumn_etcd::EtcdConfig::from_files(
        endpoints,
        p.etcd_cacert.get().as_deref(),
        p.etcd_cert.get().as_deref(),
        p.etcd_key.get().as_deref(),
        p.etcd_user.get(),
        p.etcd_password_file.get().as_deref(),
    )?;
    Ok(autumn_etcd::EtcdClient::connect_with(config, Duration::from_secs(10)).await?)
}

async fn disk_records_cmd(p: &ConvertParams) -> Result<()> {
    let etcd = etcd_client(p).await?;
    let dry_run = p.dry_run.get();
    let report = autumn_manager::disk_convert::convert_disk_records(&etcd, dry_run).await?;
    println!(
        "disk records: {} {}, {} already converted",
        report.converted,
        if dry_run { "to convert" } else { "converted" },
        report.already
    );
    Ok(())
}

struct Mgr {
    pool: Rc<ConnPool>,
    addrs: Vec<String>,
}

impl Mgr {
    /// Each manager in turn until one answers other than NotLeader.
    async fn call<T>(&self, msg: u8, payload: Bytes, decode: impl Fn(&[u8]) -> Result<(T, u8, String)>) -> Result<T> {
        let mut last = anyhow!("no manager address");
        for addr in &self.addrs {
            match self.pool.call_timeout(addr, msg, payload.clone(), Duration::from_secs(10)).await {
                Ok(bytes) => {
                    let (v, code, message) = decode(&bytes)?;
                    if code == manager_rpc::CODE_OK {
                        return Ok(v);
                    }
                    last = anyhow!("manager {addr}: code {code}: {message}");
                    if code != manager_rpc::CODE_NOT_LEADER {
                        break;
                    }
                }
                Err(e) => last = e.context(format!("manager {addr}")),
            }
        }
        Err(last)
    }

    async fn regions(&self) -> Result<manager_rpc::GetRegionsResp> {
        self.call(manager_rpc::MSG_GET_REGIONS, Bytes::new(), |b| {
            let r: manager_rpc::GetRegionsResp = rkyv_decode(b).map_err(|e| anyhow!(e))?;
            let (code, msg) = (r.code, r.message.clone());
            Ok((r, code, msg))
        })
        .await
    }

    /// PSes heard from in the last 10 s: `(ps_id, secs ago)`.
    async fn live_ps(&self) -> Result<Vec<(u64, u64)>> {
        let o = self
            .call(
                manager_rpc::MSG_GET_CLUSTER_OVERVIEW,
                rkyv_encode(&manager_rpc::GetClusterOverviewReq {}),
                |b| {
                    let r: manager_rpc::GetClusterOverviewResp = rkyv_decode(b).map_err(|e| anyhow!(e))?;
                    let (code, msg) = (r.code, r.message.clone());
                    Ok((r, code, msg))
                },
            )
            .await?;
        Ok(o.ps_servers
            .iter()
            .filter(|p| p.last_heartbeat_secs_ago < LIVE_PS_HEARTBEAT_SECS)
            .map(|p| (p.ps_id, p.last_heartbeat_secs_ago))
            .collect())
    }
}

async fn checkpoint_cmd(p: &ConvertParams) -> Result<()> {
    let Some(secret) = p.cluster_secret_file.get() else {
        bail!("--cluster-secret-file is required: every server refuses a peer without it");
    };
    autumn_rpc::peer_auth::ClusterSecret::from_file(&secret)
        .and_then(autumn_rpc::peer_auth::install)
        .map_err(|e| anyhow!("--cluster-secret-file: {e}"))?;
    let manager = p.manager.get();
    let (dry_run, parallel, parts, max_extent) =
        (p.dry_run.get(), p.parallel.get(), p.part.get(), p.max_extent_size_bytes.get());
    let mgr = Mgr {
        pool: Rc::new(ConnPool::new()),
        addrs: manager.split(',').map(|s| normalize_endpoint(s.trim())).collect(),
    };

    // A PS that reopens a partition takes its owner lock and fences this run.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let live = mgr.live_ps().await.context("cluster overview")?;
        if live.is_empty() {
            break;
        }
        if Instant::now() >= deadline {
            bail!("partition servers still heartbeating (ps_id, secs ago): {live:?}; stop every autumn-ps first");
        }
        compio::time::sleep(Duration::from_secs(2)).await;
    }

    let regions = mgr.regions().await.context("get regions")?;
    let mut todo: Vec<(u64, u64)> = regions
        .regions
        .iter()
        .filter(|(id, _)| parts.is_empty() || parts.contains(id))
        .map(|(id, r)| (*id, r.meta_stream))
        .collect();
    todo.sort_unstable();
    if !parts.is_empty() && todo.len() != parts.len() {
        bail!("some --part ids are not partitions of this cluster");
    }
    println!(
        "checkpoint: {} partitions{}",
        todo.len(),
        if dry_run { " (dry run: reads only)" } else { "" }
    );

    let (manager, pool) = (&manager, &mgr.pool);
    let mut results: Vec<(u64, Result<Outcome>)> = stream::iter(todo)
        .map(|(id, meta)| async move { (id, convert_partition(manager, pool.clone(), id, meta, max_extent, dry_run).await) })
        .buffer_unordered(parallel)
        .collect()
        .await;
    results.sort_by_key(|(id, _)| *id);

    let (mut converted, mut already, mut failed) = (0usize, 0usize, 0usize);
    for (id, r) in results {
        match r {
            Ok(Outcome::Converted) => {
                converted += 1;
                println!("part {id}: {}", if dry_run { "would be converted" } else { "converted" });
            }
            Ok(Outcome::Cut) => {
                converted += 1;
                println!("part {id}: {} the records before the converted one", if dry_run { "would cut" } else { "cut" });
            }
            Ok(Outcome::Already | Outcome::Empty) => already += 1,
            Err(e) => {
                failed += 1;
                println!("part {id}: FAILED: {e:#}");
            }
        }
    }
    println!(
        "checkpoint: {converted} {}, {already} already done or empty, {failed} failed",
        if dry_run { "to convert (dry run: nothing written)" } else { "converted" }
    );
    if failed > 0 {
        bail!("{failed} partitions failed; fix the cause and rerun (converted ones are skipped)");
    }
    Ok(())
}
