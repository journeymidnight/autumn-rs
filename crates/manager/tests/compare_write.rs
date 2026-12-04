//! `MSG_COMPARE_WRITE` — the fenced conditional put/delete the S3 gateway
//! publishes objects with.
//!
//! Through the SDK against a real partition server: create-if-absent,
//! replace-on-match, conditional delete, an epoch that is not the writer
//! slot's refused, and a writer slot that survives a partition-server crash
//! (its epoch still writes, another is refused).
//!
//! The PS runs as a real `autumn-ps` subprocess so it can be killed -9 and
//! restarted with the same psid (`bug_lease_2_phase2_persistence.rs` pattern).

mod support;

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use autumn_client::{AutumnError, ClusterClient, WriteLease};
use autumn_rpc::client::RpcClient;

use support::*;

fn ps_binary() -> PathBuf {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let workspace = manifest.parent().and_then(|p| p.parent()).expect("workspace root").to_path_buf();
    let target = std::env::var("CARGO_TARGET_DIR").map(PathBuf::from).unwrap_or_else(|_| workspace.join("target"));
    // The newest build across profiles: a stale binary would not know the opcode.
    let mut best: Option<(std::time::SystemTime, PathBuf)> = None;
    for profile in ["debug", "release"] {
        let p = target.join(profile).join("autumn-ps");
        if let Ok(meta) = std::fs::metadata(&p) {
            let mt = meta.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH);
            if best.as_ref().is_none_or(|(bt, _)| mt > *bt) {
                best = Some((mt, p));
            }
        }
    }
    best.map(|(_, p)| p).unwrap_or_else(|| panic!("autumn-ps not found under {}", target.display()))
}

fn spawn_ps(psid: u64, mgr: std::net::SocketAddr, ps: std::net::SocketAddr) -> Child {
    Command::new(ps_binary())
        .arg("--cluster-secret-file")
        .arg(support::cluster_secret_file())
        .args(["--psid", &psid.to_string(), "--port", &ps.port().to_string()])
        .args(["--manager", &mgr.to_string(), "--listen", "127.0.0.1", "--advertise", &ps.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn autumn-ps")
}

/// A writer slot on `name`, held by a fresh holder.
async fn writer(c: &ClusterClient, name: &[u8]) -> u64 {
    let holder = autumn_client::lease::LeaseHolder::new(autumn_rpc::lease_rpc::CLIENT_KIND_TOOL, "test");
    let want = autumn_client::lease::Want::new(name.to_vec(), autumn_rpc::lease_rpc::MODE_WRITE);
    match c.lease_acquire_waiting(&holder, &[want], Duration::from_secs(20)).await.pop().unwrap() {
        Ok(autumn_client::lease::Grant::Granted { version, .. }) => version,
        other => panic!("writer slot on {name:?}: {other:?}"),
    }
}

fn lease(name: &[u8], lease_epoch: u64) -> WriteLease {
    WriteLease::new(name.to_vec(), lease_epoch)
}

async fn get(c: &ClusterClient, k: &[u8]) -> Option<Vec<u8>> {
    c.get(k).await.expect("get")
}

#[test]
fn compare_write_conditions_and_fences_and_the_writer_slot_survives_a_crash() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let n1_addr = pick_addr();
    let n2_addr = pick_addr();
    start_extent_node(n1_addr, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2_addr, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.unwrap();
        register_two_nodes(&mgr, n1_addr, n2_addr, 171).await;
        let (log, row, meta) = create_three_streams(&mgr).await;
        upsert_partition(&mgr, 17101, log, row, meta, b"", b"\xff\xff\xff\xff").await;
        let ps_addr = pick_addr();
        let mut child = spawn_ps(171, mgr_addr, ps_addr);
        compio::time::sleep(Duration::from_millis(2500)).await;

        create_namespaces(mgr_addr, &["cw"]).await;
        let c = ClusterClient::connect_raw(&mgr_addr.to_string()).await.expect("connect");
        c.set_rpc_timeout(Duration::from_secs(30));
        let anon = WriteLease::ANON;

        // Create-if-absent, and only once.
        assert!(c.compare_put(b"cw/a", None, Some(bytes::Bytes::copy_from_slice(b"v1")), autumn_client::WriteOptions::fenced(anon.clone())).await.unwrap());
        assert!(!c.compare_put(b"cw/a", None, Some(bytes::Bytes::copy_from_slice(b"v2")), autumn_client::WriteOptions::fenced(anon.clone())).await.unwrap());
        assert_eq!(get(&c, b"cw/a").await.as_deref(), Some(&b"v1"[..]));

        // Replace only on an exact match.
        assert!(!c.compare_put(b"cw/a", Some(b"zz"), Some(bytes::Bytes::copy_from_slice(b"v3")), autumn_client::WriteOptions::fenced(anon.clone())).await.unwrap());
        assert!(c.compare_put(b"cw/a", Some(b"v1"), Some(bytes::Bytes::copy_from_slice(b"v3")), autumn_client::WriteOptions::fenced(anon.clone())).await.unwrap());
        assert_eq!(get(&c, b"cw/a").await.as_deref(), Some(&b"v3"[..]));

        // Conditional delete.
        assert!(!c.compare_put(b"cw/a", Some(b"v1"), None, autumn_client::WriteOptions::fenced(anon.clone())).await.unwrap());
        assert_eq!(get(&c, b"cw/a").await.as_deref(), Some(&b"v3"[..]));
        assert!(c.compare_put(b"cw/a", Some(b"v3"), None, autumn_client::WriteOptions::fenced(anon.clone())).await.unwrap());
        assert_eq!(get(&c, b"cw/a").await, None);
        // A tombstone reads as absent, so create-if-absent succeeds over it.
        assert!(c.compare_put(b"cw/a", None, Some(bytes::Bytes::copy_from_slice(b"v4")), autumn_client::WriteOptions::fenced(anon.clone())).await.unwrap());
        assert_eq!(get(&c, b"cw/a").await.as_deref(), Some(&b"v4"[..]));

        // An epoch that is not the writer slot's is refused before the
        // comparison is even looked at.
        let v = writer(&c, b"cw/lease").await;
        assert!(c.compare_put(b"cw/f", None, Some(bytes::Bytes::copy_from_slice(b"x")), autumn_client::WriteOptions::fenced(lease(b"cw/lease", v))).await.unwrap());
        match c.compare_put(b"cw/g", None, Some(bytes::Bytes::copy_from_slice(b"y")), autumn_client::WriteOptions::fenced(lease(b"cw/lease", v + 1))).await {
            Err(AutumnError::Fenced(_)) => {}
            other => panic!("another epoch must be fenced, got {other:?}"),
        }
        assert_eq!(get(&c, b"cw/g").await, None);

        // The writer slot is durable: after a crash the same epoch writes and
        // another is refused.
        child.kill().expect("kill -9 PS");
        let _ = child.wait();
        let mut child = spawn_ps(171, mgr_addr, ps_addr);
        compio::time::sleep(Duration::from_millis(3000)).await;

        match c.put(b"cw/i", b"late", autumn_client::WriteOptions::fenced(lease(b"cw/lease", v + 1))).await {
            Err(AutumnError::Fenced(_)) => {}
            other => panic!("another epoch must be fenced after the crash, got {other:?}"),
        }
        assert_eq!(get(&c, b"cw/i").await, None);
        c.put(b"cw/i", b"current", autumn_client::WriteOptions::fenced(lease(b"cw/lease", v))).await.expect("the writer's epoch writes");

        child.kill().ok();
        let _ = child.wait();
    });
}
