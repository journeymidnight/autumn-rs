//! A leader cut off from etcd steps down but, seeing no successor, keeps
//! answering routing reads (`ensure_routable`) from its memory for up to
//! `--routable-stale-ttl-secs`, while the successor changes that state. An
//! extent node or a stream writer that acts irreversibly on such an answer
//! must get it from the term that holds the key. Needs `etcd` on `PATH`.

mod support;

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_rpc::client::RpcClient;
use autumn_rpc::extent_rpc::{AppendReq, AppendResp, MSG_APPEND};
use autumn_rpc::manager_rpc::*;
use autumn_rpc::version_hello::{Role, Service};
use autumn_stream::{ConnPool, ExtentNode, ExtentNodeConfig, StreamClient};
use support::{pick_addr, start_etcd};

/// A TCP proxy to `upstream`; setting the flag tears its connections down and
/// refuses new ones.
fn spawn_cut_proxy(upstream: SocketAddr) -> (SocketAddr, Arc<AtomicBool>) {
    let cut = Arc::new(AtomicBool::new(false));
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let cut_accept = cut.clone();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(client) = conn else { continue };
            if cut_accept.load(Ordering::SeqCst) {
                let _ = client.shutdown(Shutdown::Both);
                continue;
            }
            let Ok(up) = TcpStream::connect(upstream) else {
                let _ = client.shutdown(Shutdown::Both);
                continue;
            };
            let (c1, u1) = (client.try_clone().unwrap(), up.try_clone().unwrap());
            let (cut_a, cut_b) = (cut_accept.clone(), cut_accept.clone());
            std::thread::spawn(move || pump(c1, u1, cut_a));
            std::thread::spawn(move || pump(up, client, cut_b));
        }
    });
    (addr, cut)
}

fn pump(mut from: TcpStream, mut to: TcpStream, cut: Arc<AtomicBool>) {
    from.set_read_timeout(Some(Duration::from_millis(100))).ok();
    let mut buf = [0u8; 32 * 1024];
    loop {
        if cut.load(Ordering::SeqCst) {
            let _ = from.shutdown(Shutdown::Both);
            let _ = to.shutdown(Shutdown::Both);
            return;
        }
        match from.read(&mut buf) {
            Ok(0) => {
                let _ = to.shutdown(Shutdown::Both);
                return;
            }
            Ok(n) => {
                if cut.load(Ordering::SeqCst) || to.write_all(&buf[..n]).is_err() {
                    let _ = from.shutdown(Shutdown::Both);
                    return;
                }
            }
            Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {}
            Err(_) => {
                let _ = to.shutdown(Shutdown::Both);
                return;
            }
        }
    }
}

fn start_manager(addr: SocketAddr, etcd: String) {
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let params = autumn_params::manager::ManagerParams::default();
            params.leader_lease_ttl_secs.set(6);
            let m = autumn_manager::AutumnManager::new_with_etcd_params(vec![etcd], support::manager_identity(), params)
                .await
                .expect("manager");
            if let Err(e) = m.serve(addr).await {
                eprintln!("manager serve: {e:#}");
            }
        });
    });
    support::wait_accepting(addr, "manager");
}

fn start_extent_node(addr: SocketAddr, dir: std::path::PathBuf, managers: String) {
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let cfg = ExtentNodeConfig::new(dir, 1).with_manager_endpoint(managers);
            let n = ExtentNode::new(cfg).await.expect("extent node");
            if let Err(e) = n.serve(addr).await {
                panic!("extent node serve: {e:#}");
            }
        });
    });
    support::wait_accepting(addr, "extent node");
}

async fn leads(mgr: SocketAddr) -> bool {
    match RpcClient::connect(mgr).await {
        Ok(c) => {
            let r = c.call(MSG_ACQUIRE_OWNER_LOCK, rkyv_encode(&AcquireOwnerLockReq { owner_key: "probe".into() })).await;
            r.ok().and_then(|b| rkyv_decode::<AcquireOwnerLockResp>(&b).ok()).is_some_and(|r| r.code == CODE_OK)
        }
        Err(_) => false,
    }
}

async fn wait_leader(mgr: SocketAddr, within: Duration) {
    let t0 = Instant::now();
    while !leads(mgr).await {
        assert!(t0.elapsed() < within, "{mgr} did not lead within {within:?}");
        compio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn admin(mgr: SocketAddr) -> Rc<RpcClient> {
    RpcClient::connect_as(mgr, Role::Admin, Some(Service::Manager)).await.unwrap()
}

async fn extent_info(mgr: SocketAddr, extent_id: u64) -> MgrExtentInfo {
    let c = RpcClient::connect(mgr).await.unwrap();
    let r: ExtentInfoResp =
        rkyv_decode(&c.call(MSG_EXTENT_INFO, rkyv_encode(&ExtentInfoReq { extent_id })).await.unwrap()).unwrap();
    r.extent.unwrap_or_else(|| panic!("extent {extent_id} on {mgr}: {}", r.message))
}

async fn tail_of(mgr: SocketAddr, stream_id: u64) -> u64 {
    let c = RpcClient::connect(mgr).await.unwrap();
    let r: StreamInfoResp =
        rkyv_decode(&c.call(MSG_STREAM_INFO, rkyv_encode(&StreamInfoReq { stream_ids: vec![stream_id] })).await.unwrap())
            .unwrap();
    *r.streams[0].1.extent_ids.last().unwrap()
}

async fn owner_epoch(mgr: SocketAddr, key: &str) -> i64 {
    let c = RpcClient::connect(mgr).await.unwrap();
    let r: AcquireOwnerLockResp =
        rkyv_decode(&c.call(MSG_ACQUIRE_OWNER_LOCK, rkyv_encode(&AcquireOwnerLockReq { owner_key: key.into() })).await.unwrap())
            .unwrap();
    assert_eq!(r.code, CODE_OK, "{}", r.message);
    r.owner_epoch
}

/// Seals the stream's tail under `epoch`, as a split seals its partition's
/// tails under the owner's own epoch.
async fn seal_tail(mgr: SocketAddr, stream_id: u64, key: &str, epoch: i64) -> u64 {
    let c = RpcClient::connect(mgr).await.unwrap();
    let req = CheckCommitLengthReq { stream_id, owner_key: key.into(), owner_epoch: epoch };
    let r: CheckCommitLengthResp = rkyv_decode(&c.call(MSG_SEAL_TAIL, rkyv_encode(&req)).await.unwrap()).unwrap();
    assert_eq!(r.code, CODE_OK, "seal: {}", r.message);
    r.end as u64
}

/// The append's code; a refusal sent as a status frame is `Err`.
async fn append(node: &RpcClient, extent: &MgrExtentInfo, commit: u64, epoch: i64, fill: u8) -> Result<u8, String> {
    let req = AppendReq {
        extent_id: extent.extent_id,
        eversion: extent.eversion,
        commit,
        owner_epoch: epoch,
        payload: bytes::Bytes::from(vec![fill; 4096]).into(),
    };
    match node.call_prepared(MSG_APPEND, &req.prepared()).await {
        Ok(b) => Ok(AppendResp::decode(b).unwrap().code),
        Err(e) => Err(e.to_string()),
    }
}

/// A leads with its etcd link behind a proxy; B stands by on a direct link.
async fn two_managers() -> (support::EtcdGuard, SocketAddr, SocketAddr, Arc<AtomicBool>) {
    let (etcd, endpoint) = start_etcd().await;
    let etcd_addr: SocketAddr = endpoint.trim_start_matches("http://").parse().unwrap();
    let (proxy, cut) = spawn_cut_proxy(etcd_addr);
    let (a, b) = (pick_addr(), pick_addr());
    start_manager(a, format!("http://{proxy}"));
    wait_leader(a, Duration::from_secs(20)).await;
    start_manager(b, endpoint);
    (etcd, a, b, cut)
}

/// A replica longer than the writer's commit asks the manager whether the
/// extent is sealed before it truncates to the commit. A sealed range must
/// not be cut and written over on a stale answer.
#[test]
fn an_extent_node_does_not_cut_a_sealed_extent_on_an_ex_leader_s_word() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd, a, b, cut) = two_managers().await;
        let x = pick_addr();
        let dir = tempfile::tempdir().unwrap();
        start_extent_node(x, dir.path().to_path_buf(), format!("{a},{b}"));
        let a_admin = admin(a).await;
        support::register_node(&a_admin, &x.to_string(), "uuid-r1").await;
        let stream = support::create_stream(&a_admin, 1).await;
        let epoch = owner_epoch(a, "r1").await;
        let ex = extent_info(a, tail_of(a, stream).await).await;
        let node = RpcClient::connect(x).await.unwrap();
        assert_eq!(append(&node, &ex, 0, epoch, b'a').await, Ok(autumn_rpc::extent_rpc::CODE_OK));
        assert_eq!(append(&node, &ex, 4096, epoch, b'b').await, Ok(autumn_rpc::extent_rpc::CODE_OK));

        cut.store(true, Ordering::SeqCst);
        wait_leader(b, Duration::from_secs(40)).await;
        assert_eq!(seal_tail(b, stream, "r1", epoch).await, 8192);
        assert!(!extent_info(a, ex.extent_id).await.sealed, "A answers from its memory");

        let r = append(&node, &ex, 4096, epoch, b'c').await;
        assert_eq!(r, Ok(autumn_rpc::extent_rpc::CODE_PRECONDITION), "extent {} sealed at 8192 must refuse the cut", ex.extent_id);
    });
}

/// Same, with no manager reachable: no answer is not "not sealed".
#[test]
fn an_extent_node_does_not_cut_an_extent_it_cannot_ask_about() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let m = pick_addr();
        support::start_manager(m);
        let (proxy, cut) = spawn_cut_proxy(m);
        let x = pick_addr();
        let dir = tempfile::tempdir().unwrap();
        start_extent_node(x, dir.path().to_path_buf(), proxy.to_string());
        let m_admin = admin(m).await;
        support::register_node(&m_admin, &x.to_string(), "uuid-r2").await;
        let stream = support::create_stream(&m_admin, 1).await;
        let epoch = owner_epoch(m, "r2").await;
        let ex = extent_info(m, tail_of(m, stream).await).await;
        let node = RpcClient::connect(x).await.unwrap();
        assert_eq!(append(&node, &ex, 0, epoch, b'a').await, Ok(autumn_rpc::extent_rpc::CODE_OK));
        assert_eq!(append(&node, &ex, 4096, epoch, b'b').await, Ok(autumn_rpc::extent_rpc::CODE_OK));
        assert_eq!(seal_tail(m, stream, "r2", epoch).await, 8192);

        cut.store(true, Ordering::SeqCst);
        let r = append(&node, &ex, 4096, epoch, b'c').await;
        let refused = r.as_ref().is_err_and(|e| e.contains("cannot confirm extent"));
        assert!(refused, "extent {} cut with no manager to ask: {r:?}", ex.extent_id);
    });
}

/// A writer reloading its tail must not take an extent the successor sealed
/// for open: its appends would be acked past the seal and lost to replay.
#[test]
fn a_writer_does_not_append_past_a_seal_on_an_ex_leader_s_word() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd, a, b, cut) = two_managers().await;
        let x = pick_addr();
        let dir = tempfile::tempdir().unwrap();
        start_extent_node(x, dir.path().to_path_buf(), format!("{a},{b}"));
        let a_admin = admin(a).await;
        support::register_node(&a_admin, &x.to_string(), "uuid-r3").await;
        let stream = support::create_stream(&a_admin, 1).await;
        let sc = StreamClient::connect(&format!("{a},{b}"), "r3".into(), 64 << 20, Rc::new(ConnPool::new()))
            .await
            .unwrap();
        sc.append(stream, &[1u8; 4096]).await.unwrap();

        cut.store(true, Ordering::SeqCst);
        wait_leader(b, Duration::from_secs(40)).await;
        let sealed_at = seal_tail(b, stream, "r3", sc.owner_epoch()).await;
        sc.invalidate_stream(stream);

        let r = sc.append(stream, &[2u8; 4096]).await.unwrap();
        let on_b = extent_info(b, r.extent_id).await;
        assert!(
            !(on_b.sealed && r.end as u64 > on_b.sealed_length),
            "acked [{}, {}) on extent {} past its seal at {} (sealed at {sealed_at})",
            r.offset,
            r.end,
            r.extent_id,
            on_b.sealed_length
        );
    });
}
