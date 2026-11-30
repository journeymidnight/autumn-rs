//! An undecodable `node_override/<id>` or `decommissioned/<id>` refuses the
//! manager's replay, like every other record: skipping it left memory saying
//! "none" while etcd held the key, and every later write of that node's
//! override, tombstone or removal compares with "none" and fails.
//!
//! Requires the `etcd` binary on `$PATH`.

mod support;

use autumn_manager::AutumnManager;

use support::start_etcd;

fn refuses_replay_of_an_undecodable(prefix: &'static str) {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd_guard, endpoint) = start_etcd().await;
        let aux = autumn_etcd::EtcdClient::connect(&endpoint).await.expect("etcd");
        let key = format!("{prefix}7");
        aux.put(key.as_bytes(), b"not-an-override".as_slice()).await.expect("seed");

        let res = AutumnManager::new_with_etcd(vec![endpoint.clone()], support::manager_identity()).await;
        let msg = format!("{:#}", res.err().expect("replay took an undecodable record"));
        assert!(msg.contains(&key), "the error names the key: {msg}");

        aux.delete(key.as_bytes()).await.expect("delete");
        AutumnManager::new_with_etcd(vec![endpoint], support::manager_identity())
            .await
            .expect("without the bad key the manager starts");
    });
}

#[test]
fn an_undecodable_override_refuses_replay() {
    refuses_replay_of_an_undecodable("node_override/");
}

#[test]
fn an_undecodable_tombstone_refuses_replay() {
    refuses_replay_of_an_undecodable("decommissioned/");
}
