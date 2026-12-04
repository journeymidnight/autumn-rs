//! The fs tree's inode counter (`[0x04]next_inode`, `meta::take_inodes`):
//! allocators racing on it take disjoint ranges, a fresh tree starts after
//! the root, and a counter that is not 8 bytes is an error, never a guess.

mod support;

use std::time::Duration;

use autumn_client::{ClusterClient, WriteOptions};
use autumn_fs::schema::ROOT_INO;
use autumn_fs::{key, meta};
use autumn_rpc::client::RpcClient;

use support::*;

async fn boot(base: u16, part: u64) -> (String, (tempfile::TempDir, tempfile::TempDir)) {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let (n1, n2) = (pick_addr(), pick_addr());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    start_extent_node(n1, dirs.0.path().to_path_buf(), 1);
    start_extent_node(n2, dirs.1.path().to_path_buf(), 2);
    let mgr = RpcClient::connect(mgr_addr).await.unwrap();
    register_two_nodes(&mgr, n1, n2, base).await;
    let (log, row, meta_stream) = create_three_streams(&mgr).await;
    upsert_partition(&mgr, part, log, row, meta_stream, b"", b"\xff\xff\xff\xff").await;
    start_partition_server(base as u64, mgr_addr, pick_addr());
    compio::time::sleep(Duration::from_millis(1500)).await;
    create_namespaces(mgr_addr, &["fs", "fresh"]).await;
    (mgr_addr.to_string(), dirs)
}

#[test]
fn racing_allocators_take_disjoint_ranges() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (mgr, _dirs) = boot(241, 24101).await;
        let mut clients = Vec::new();
        for _ in 0..8 {
            clients.push(ClusterClient::connect(&mgr, "fs").await.expect("connect"));
        }
        assert_eq!(meta::take_inodes(&clients[0], 1).await.unwrap(), ROOT_INO + 1, "a fresh tree starts after the root");
        // The conversion's raise, on a tree with no counter and then below it.
        let fresh = ClusterClient::connect(&mgr, "fresh").await.expect("connect");
        assert_eq!(autumn_fs::convert_v7::raise_inode_counter(&fresh, 100, false).await.unwrap(), 100);
        assert_eq!(meta::take_inodes(&fresh, 1).await.unwrap(), 100);
        assert_eq!(autumn_fs::convert_v7::raise_inode_counter(&fresh, 50, false).await.unwrap(), 101, "lowered");

        let runs = clients.iter().enumerate().map(|(i, c)| async move {
            let n = 7 + i as u64;
            let mut got = Vec::new();
            for _ in 0..20 {
                got.push((meta::take_inodes(c, n).await.expect("take"), n));
            }
            got
        });
        let mut ranges: Vec<(u64, u64)> = futures::future::join_all(runs).await.into_iter().flatten().collect();
        ranges.sort();
        let mut next = ROOT_INO + 2;
        for (base, n) in &ranges {
            assert!(*base >= next, "range [{base}, {}) overlaps one ending at {next}", base + n);
            next = base + n;
        }
        let stored = clients[0].get(&key::next_inode_key()).await.unwrap().unwrap();
        assert_eq!(u64::from_be_bytes(stored.try_into().unwrap()), next, "the counter is not where the last range ends");

        clients[0].put(&key::next_inode_key(), vec![1, 2, 3], WriteOptions::default()).await.unwrap();
        let e = meta::take_inodes(&clients[0], 1).await.expect_err("took from a 3-byte counter");
        assert!(format!("{e:#}").contains("3 bytes"), "{e:#}");
    });
}
