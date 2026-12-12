//! A tail extent allocated after a takeover is born unfenced (floor 0), and a
//! thawed previous owner can write into it before the new owner does.
//!
//! PS A opens the partition and takes no write, so it has no log worker. A is
//! SIGSTOPped past the eviction window and the partition moves to PS B, whose
//! open fences and seals the log tail. B's first write rolls to a fresh tail
//! and is held before it is sent (`set_first_append_pause`). A is thawed and a
//! client still routed to it writes: A's new log worker loads the fresh tail,
//! and its length probe raises the floor to A's old epoch. Every write A
//! acknowledges must be readable from B once B's held write goes out.
//!
//! A runs as a child process (this test binary re-executed, `ChildPs`) so it
//! can be SIGSTOPped; B runs in-process, so the stream sync point applies to
//! it alone. A thawed PS races its own region sync, which drops the partition
//! it lost, against the requests waiting for it; the test holds A's region
//! sync (`region_sync_hold`) so the request wins, one outcome of that race.

mod support;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use autumn_rpc::client::RpcClient;
use autumn_rpc::partition_rpc;

use support::*;

const PART: u64 = 29001;
const PS_A: u64 = 291;
const PS_B: u64 = 292;

async fn put(cli: &RpcClient, key: &[u8]) -> Result<u8, String> {
    let req = partition_rpc::PutReq {
        part_id: PART,
        key: key.to_vec(),
        expires_at: 0,
        region_epoch: 0,
        lease_name: Vec::new(),
        lease_epoch: 0,
        evict_rank: 0,
    };
    match cli.call_put(req, b"v".to_vec()).await {
        Ok(resp) => partition_rpc::rkyv_decode::<partition_rpc::PutResp>(&resp)
            .map(|r| r.code)
            .map_err(|e| format!("decode PutResp: {e}")),
        Err(e) => Err(format!("call: {e}")),
    }
}

async fn owner_and_addr(mgr: &RpcClient) -> Option<(u64, SocketAddr)> {
    let regions = get_regions(mgr).await;
    let ps = regions.regions.iter().find(|(id, _)| *id == PART).map(|(_, r)| r.ps_id)?;
    let addr = regions.part_addrs.into_iter().find(|(id, _)| *id == PART).and_then(|(_, a)| a.parse().ok())?;
    Some((ps, addr))
}

async fn wait_owner(mgr: &RpcClient, ps: u64, not_at: Option<SocketAddr>) -> SocketAddr {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some((owner, addr)) = owner_and_addr(mgr).await {
            if owner == ps && Some(addr) != not_at && RpcClient::connect(addr).await.is_ok() {
                return addr;
            }
        }
        assert!(Instant::now() < deadline, "partition never opened on PS {ps}");
        compio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[test]
fn child_ps() {
    child_ps_main();
}

/// Removes the hold file when the test ends, however it ends.
struct Hold(std::path::PathBuf);
impl Drop for Hold {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[test]
fn a_thawed_owner_cannot_write_into_a_tail_rolled_after_the_takeover() {
    let rt = compio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mgr_addr = pick_addr();
        start_manager(mgr_addr);
        let mgr = RpcClient::connect(mgr_addr).await.unwrap();
        let (n1, n2) = (pick_addr(), pick_addr());
        let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        start_extent_node(n1, d1.path().to_path_buf(), 1);
        start_extent_node(n2, d2.path().to_path_buf(), 2);
        register_two_nodes(&mgr, n1, n2, 41).await;
        let (log, row, meta) = create_three_streams(&mgr).await;
        upsert_partition(&mgr, PART, log, row, meta, b"a", b"z").await;

        // A opens the partition and takes no write: it has no log worker.
        let a_addr = pick_addr();
        let hold = Hold(region_sync_hold_path(a_addr));
        let _ = std::fs::remove_file(&hold.0);
        let a = ChildPs::spawn(PS_A, mgr_addr, a_addr, ChildFailpoints { region_sync_hold: true, ..Default::default() });
        let a_part = wait_owner(&mgr, PS_A, None).await;
        // From here A does not learn it lost the partition until released.
        std::fs::write(&hold.0, b"").expect("create the hold file");
        let b_addr = pick_addr();
        // No partition yet, so nothing of B's listens: do not wait for it.
        spawn_partition_server(PS_B, mgr_addr, b_addr);

        // B's first log append of an extent is held before it is sent.
        autumn_stream::client::set_first_append_pause(log);
        let parked_before = autumn_stream::client::first_append_parked_count();

        // A frozen past eviction: the partition moves to B.
        a.signal("-STOP");
        let b_part = wait_owner(&mgr, PS_B, Some(a_part)).await;
        let b_cli = RpcClient::connect(b_part).await.expect("connect to B's partition");
        let b_write = compio::runtime::spawn(async move { put(&b_cli, b"k-from-b").await });
        let deadline = Instant::now() + Duration::from_secs(30);
        while autumn_stream::client::first_append_parked_count() == parked_before {
            assert!(Instant::now() < deadline, "B's first append never reached the sync point");
            compio::time::sleep(Duration::from_millis(20)).await;
        }

        // A client still routed to A connects while A is frozen (its connection
        // from before the freeze is gone: no answer for 10 s); the handshake
        // and the put complete once A is thawed, its region sync held.
        let a_write = compio::runtime::spawn(async move {
            let a_cli = RpcClient::connect(a_part).await.map_err(|e| format!("connect: {e}"))?;
            put(&a_cli, b"k-from-thawed-a").await
        });
        compio::time::sleep(Duration::from_millis(300)).await;
        a.signal("-CONT");
        let a_result = compio::time::timeout(Duration::from_secs(10), a_write)
            .await
            .map(|r| r.expect("A's write task"))
            .unwrap_or(Err("timed out".into()));
        eprintln!("thawed A answered the write: {a_result:?}");

        drop(hold);
        autumn_stream::client::set_first_append_pause(0);
        let b_result = b_write.await.expect("B's write task");
        assert_eq!(b_result, Ok(partition_rpc::CODE_OK), "B's write");

        // Whatever A acknowledged must be on B, the owner.
        let reader = RpcClient::connect(b_part).await.unwrap();
        let read = |key: &'static [u8]| {
            let reader = reader.clone();
            async move {
                let payload = partition_rpc::rkyv_encode(&partition_rpc::GetReq {
                    part_id: PART,
                    key: key.to_vec(),
                    offset: 0,
                    length: 0,
                    region_epoch: 0,
                    direct: false,
                    refused_extent_id: 0, refused_eversion: 0,
                });
                reader.call_into_pooled(partition_rpc::MSG_GET, payload).await.map(|r| r.code)
            }
        };
        assert_eq!(read(b"k-from-b").await.ok(), Some(partition_rpc::CODE_OK), "B's own write");
        if a_result == Ok(partition_rpc::CODE_OK) {
            assert_eq!(
                read(b"k-from-thawed-a").await.ok(),
                Some(partition_rpc::CODE_OK),
                "the thawed owner acknowledged a write the new owner does not have"
            );
        }
        // A took the request (its region sync held, only the fence closes the
        // partition) and refused it.
        assert!(
            matches!(&a_result, Err(e) if !e.starts_with("connect") && e != "timed out"),
            "A must have taken the write and refused it: {a_result:?}"
        );
        drop(a);
    });
}
