//! An append frame delayed on a connection that was since replaced reaches its
//! replica after later appends did. It must not cut bytes acked on that
//! replica: every acked append reads back from every replica of its extent.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use autumn_manager::AutumnManager;
use autumn_rpc::client::RpcClient;
use autumn_rpc::extent_rpc::MSG_DF;
use autumn_rpc::manager_rpc::*;
use autumn_stream::client::{read_extent_value_direct, StreamClientConfig};
use autumn_stream::{is_append_outcome_unknown, AppendResult, ConnPool, ExtentNode, ExtentNodeConfig, StreamClient};

const PAYLOAD: usize = 256;

/// Holds what clients send on the connections open when `hold` is called and
/// delivers it on `release`, even after the client closed. Later connections
/// pass through.
struct Hold {
    on: AtomicBool,
    below: AtomicUsize,
    next: AtomicUsize,
    /// Held bytes delivered on release.
    released: AtomicUsize,
}

impl Hold {
    fn hold(&self) {
        self.below.store(self.next.load(Ordering::SeqCst), Ordering::SeqCst);
        self.on.store(true, Ordering::SeqCst);
    }
    fn release(&self) {
        self.on.store(false, Ordering::SeqCst);
    }
    fn holds(&self, id: usize) -> bool {
        self.on.load(Ordering::SeqCst) && id < self.below.load(Ordering::SeqCst)
    }
}

fn spawn_hold_proxy(upstream: SocketAddr) -> (SocketAddr, Arc<Hold>) {
    let hold = Arc::new(Hold { on: AtomicBool::new(false), below: AtomicUsize::new(0), next: AtomicUsize::new(0), released: AtomicUsize::new(0) });
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind proxy");
    let addr = listener.local_addr().unwrap();
    let h = hold.clone();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(client) = conn else { continue };
            let Ok(up) = TcpStream::connect_timeout(&upstream, Duration::from_secs(2)) else { continue };
            let id = h.next.fetch_add(1, Ordering::SeqCst);
            let _ = client.set_nodelay(true);
            let _ = up.set_nodelay(true);
            let (c2, u2) = (client.try_clone().unwrap(), up.try_clone().unwrap());
            let h2 = h.clone();
            std::thread::spawn(move || pump_held(id, c2, u2, h2));
            std::thread::spawn(move || pump(up, client));
        }
    });
    (addr, hold)
}

/// client -> upstream, buffering while this connection is held.
fn pump_held(id: usize, mut from: TcpStream, mut to: TcpStream, hold: Arc<Hold>) {
    from.set_read_timeout(Some(Duration::from_millis(10))).ok();
    let mut held: Vec<u8> = Vec::new();
    let mut eof = false;
    let mut buf = [0u8; 64 * 1024];
    loop {
        if !held.is_empty() && !hold.holds(id) {
            if to.write_all(&held).is_err() {
                return;
            }
            hold.released.fetch_add(held.len(), Ordering::SeqCst);
            held.clear();
        }
        if eof {
            if held.is_empty() {
                let _ = to.shutdown(Shutdown::Write);
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
            continue;
        }
        match from.read(&mut buf) {
            Ok(0) => eof = true,
            Ok(n) if hold.holds(id) || !held.is_empty() => held.extend_from_slice(&buf[..n]),
            Ok(n) => {
                if to.write_all(&buf[..n]).is_err() {
                    return;
                }
            }
            Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {}
            Err(_) => eof = true,
        }
    }
}

fn pump(mut from: TcpStream, mut to: TcpStream) {
    let mut buf = [0u8; 64 * 1024];
    loop {
        match from.read(&mut buf) {
            Ok(0) | Err(_) => {
                let _ = to.shutdown(Shutdown::Both);
                return;
            }
            Ok(n) => {
                if to.write_all(&buf[..n]).is_err() {
                    return;
                }
            }
        }
    }
}

fn spawn_manager() -> SocketAddr {
    let addr = autumn_test_ports::addr();
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let _ = AutumnManager::new().serve(addr).await;
        });
    });
    std::thread::sleep(Duration::from_millis(150));
    addr
}

fn spawn_node(mgr: SocketAddr) -> SocketAddr {
    let addr = autumn_test_ports::addr();
    let dir = {
        let td = tempfile::tempdir().expect("node tempdir");
        let p = td.path().to_path_buf();
        std::mem::forget(td);
        p
    };
    std::thread::spawn(move || {
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let n = ExtentNode::new(ExtentNodeConfig::new(dir, 1).with_manager_endpoint(mgr.to_string()))
                .await
                .expect("node");
            let _ = n.serve(addr).await;
        });
    });
    std::thread::sleep(Duration::from_millis(150));
    addr
}

async fn register(mgr: &RpcClient, addr: SocketAddr, i: usize) -> u64 {
    let resp = mgr
        .call_timeout(
            MSG_REGISTER_NODE,
            rkyv_encode(&RegisterNodeReq {
                addr: addr.to_string(),
                disk_uuids: vec![format!("disk-late-{i}")],
                shard_ports: vec![],
                control_address: String::new(),
                node_uuid: String::new(),
            }),
            Duration::from_secs(5),
        )
        .await
        .expect("register node");
    let r: RegisterNodeResp = rkyv_decode(&resp).expect("decode RegisterNodeResp");
    r.node_id
}

/// A frame for append A waits on R1's connection; that connection is evicted
/// (another caller's timeout), A times out, later appends are acked, and only
/// then does A's frame reach R1.
#[test]
fn a_late_frame_on_a_replaced_connection_cuts_nothing_acked() {
    let mgr_addr = spawn_manager();
    let real: Vec<SocketAddr> = (0..4).map(|_| spawn_node(mgr_addr)).collect();
    let (r1_proxy, hold) = spawn_hold_proxy(real[0]);

    compio::runtime::Runtime::new().unwrap().block_on(async move {
        let mgr = RpcClient::connect_as(mgr_addr, autumn_rpc::version_hello::Role::Admin, None).await.expect("mgr");
        // R1 is reached through the proxy; the first extent lands on R1..R3
        // because R4 registers only after the stream exists, and is there
        // for the extent that replaces it.
        let mut node_addr: HashMap<u64, SocketAddr> = HashMap::new();
        let r1_id = register(&mgr, r1_proxy, 0).await;
        node_addr.insert(r1_id, real[0]);
        for i in 1..3 {
            node_addr.insert(register(&mgr, real[i], i).await, real[i]);
        }
        let resp = mgr
            .call_timeout(
                MSG_CREATE_STREAM,
                rkyv_encode(&CreateStreamReq { replicates: 3, ec_data_shard: 3, ec_parity_shard: 0 }),
                Duration::from_secs(5),
            )
            .await
            .expect("create stream");
        let created: CreateStreamResp = rkyv_decode(&resp).expect("decode");
        let stream_id = created.stream.expect("stream").stream_id;

        let pool = Rc::new(ConnPool::new());
        let config = StreamClientConfig::default().with_append_fanout_timeout(Duration::from_secs(1));
        let client = StreamClient::connect_with_config(
            &mgr_addr.to_string(),
            "owner/late-frame".to_string(),
            1 << 30,
            pool.clone(),
            config,
        )
        .await
        .expect("stream client");

        let mut acked: Vec<(u8, AppendResult)> = Vec::new();
        for i in 0..10u8 {
            acked.push((i, client.append(stream_id, &[i; PAYLOAD]).await.expect("warm-up append")));
        }
        let first = acked[0].1.extent_id;
        let info = client.get_extent_info(first).await.expect("first extent");
        assert!(info.replicates.contains(&r1_id), "the first extent must have R1: {:?}", info.replicates);
        node_addr.insert(register(&mgr, real[3], 3).await, real[3]);

        // A: its frame to R1 waits in the proxy.
        hold.hold();
        let a = {
            let client = client.clone();
            compio::runtime::spawn(async move { client.append(stream_id, &[200; PAYLOAD]).await })
        };
        compio::time::sleep(Duration::from_millis(100)).await;
        // Another caller's timeout on the same connection evicts it.
        let probe = pool.call_timeout(&r1_proxy.to_string(), MSG_DF, bytes::Bytes::new(), Duration::from_millis(200)).await;
        assert!(probe.is_err(), "the held connection must not answer");
        let mut outcomes = Vec::new();
        let r = compio::time::timeout(Duration::from_secs(20), a)
            .await
            .expect("append A did not return")
            .expect("append task");
        match r {
            Ok(r) => acked.push((200, r)),
            Err(e) => outcomes.push((200u8, format!("{e:#}"), is_append_outcome_unknown(&e))),
        }
        // A same-extent retry sends these to R1 on a fresh connection; a roll
        // sends them to a new extent.
        for i in 10..30u8 {
            acked.push((i, client.append(stream_id, &[i; PAYLOAD]).await.expect("append after A")));
        }

        // A's frame reaches R1 now, after everything above.
        hold.release();
        compio::time::sleep(Duration::from_secs(1)).await;
        assert!(hold.released.load(Ordering::SeqCst) >= PAYLOAD, "A's frame must have been held and delivered");
        for i in 30..40u8 {
            if let Ok(r) = client.append(stream_id, &[i; PAYLOAD]).await {
                acked.push((i, r));
            }
        }
        // Let any roll the late frame caused settle.
        compio::time::sleep(Duration::from_secs(2)).await;

        let mut extents: HashMap<u64, autumn_rpc::extent_rpc::ExtentInfo> = HashMap::new();
        for (_, r) in &acked {
            if !extents.contains_key(&r.extent_id) {
                extents.insert(r.extent_id, client.get_extent_info(r.extent_id).await.expect("extent info"));
            }
        }
        let reader = ConnPool::new();
        for (tag, r) in &acked {
            let ex = &extents[&r.extent_id];
            if ex.sealed {
                assert!(r.end <= ex.sealed_length, "append {tag} acked at {}..{} past the seal at {}", r.offset, r.end, ex.sealed_length);
            }
            for node in &ex.replicates {
                let addr = node_addr[node].to_string();
                let got = read_extent_value_direct(&reader, &addr, r.extent_id, ex.eversion, r.offset, PAYLOAD as u64).await;
                match got {
                    Ok(b) => assert_eq!(b.as_ref(), &[*tag; PAYLOAD][..], "append {tag} on node {node} reads other bytes"),
                    Err(e) => panic!("append {tag} (extent {} at {}) is gone from node {node}: {e:#}", r.extent_id, r.offset),
                }
            }
        }

        // A's frame landed on R1 where A was leased; the seal is below it.
        let x = &extents[&first];
        let end_before_a = acked[9].1.end;
        assert!(x.sealed && x.sealed_length == end_before_a, "extent {first} must be sealed at {end_before_a}: sealed={} at {}", x.sealed, x.sealed_length);
        let late = read_extent_value_direct(&reader, &real[0].to_string(), first, x.eversion, end_before_a, PAYLOAD as u64)
            .await
            .expect("A's late frame must have landed on R1");
        assert_eq!(late.as_ref(), &[200u8; PAYLOAD][..], "R1 holds other bytes where A was leased");

        assert_eq!(outcomes.len(), 1, "A must not be acked");
        for (tag, msg, unknown) in &outcomes {
            assert!(!unknown && msg.contains("not applied"), "append {tag} must read as not applied, got: {msg}");
        }
    });
}
