//! A range scan whose `start` lies below its prefix still returns every key
//! under the prefix: the partition stops at the first key without the
//! prefix, so the scan must begin no lower than the prefix.

mod support;

use std::time::Duration;

use autumn_client::{ClusterClient, WriteOptions};
use autumn_rpc::client::RpcClient;

use support::*;

#[test]
fn a_start_below_the_prefix_still_finds_the_prefixed_keys() {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let n1_dir = tempfile::tempdir().expect("n1");
    let n2_dir = tempfile::tempdir().expect("n2");
    let (n1, n2) = (pick_addr(), pick_addr());
    start_extent_node(n1, n1_dir.path().to_path_buf(), 1);
    start_extent_node(n2, n2_dir.path().to_path_buf(), 2);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.unwrap();
        register_two_nodes(&mgr, n1, n2, 208).await;
        let (log, row, meta) = create_three_streams(&mgr).await;
        upsert_partition(&mgr, 20801, log, row, meta, b"", b"\xff\xff\xff\xff").await;
        start_partition_server(208, mgr_addr, pick_addr());
        create_namespaces(mgr_addr, &["fs"]).await;

        let client = ClusterClient::connect(&mgr_addr.to_string(), "fs").await.expect("connect");
        client.wait_for_cluster_ready(Duration::from_secs(30), Duration::from_millis(250)).await.expect("ready");
        for k in [&b"a/1"[..], b"b/1", b"b/2", b"c/1"] {
            client.put(k, b"x", WriteOptions::default()).await.expect("put");
        }

        let keys = |r: autumn_client::RangeResult| r.entries.into_iter().map(|e| e.key).collect::<Vec<_>>();
        let want = vec![b"b/1".to_vec(), b"b/2".to_vec()];
        assert_eq!(keys(client.range(b"b/", b"", 10).await.expect("range")), want);
        assert_eq!(keys(client.range(b"b/", b"a/", 10).await.expect("range from below")), want, "a start below the prefix skipped the prefixed keys");
        assert_eq!(keys(client.range(b"b/", b"b/2", 10).await.expect("range inside")), vec![b"b/2".to_vec()]);
        assert!(client.range(b"b/", b"c/", 10).await.expect("range past").entries.is_empty());
    });
}
