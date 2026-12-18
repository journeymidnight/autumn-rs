//! `autumn-s3` at the HTTP level, against the real binary
//! (`target/debug/autumn-s3`) and an in-process cluster:
//! - a bucket addressed as `/{bucket}/`, the form minio-go (warp, mc) sends,
//!   is the bucket;
//! - small responses are not held back by Nagle: sequential GETs on one
//!   keep-alive connection do not each wait for the client's delayed ACK;
//! - a GET of an inline object reads it whole and takes no lease, while a
//!   larger object is pinned for its body;
//! - a GET that TAKES a pin gets the inode with the grant, so it reads no more
//!   keys than one that shares this worker's pin;
//! - a GET whose pin the partition no longer holds does not serve the zeros a
//!   reclaimed extent reads back as;
//! - a tree of another fs schema is refused at start.

mod support;

use std::ffi::OsStr;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use autumn_fs::state::FsState;
use autumn_fs::ino_lease::{self as lease, AcquireResult, LeaseHolder};
use autumn_fs::{dir, meta};
use autumn_rpc::client::RpcClient;
use autumn_rpc::lease_rpc::MODE_EXCLUSIVE as LEASE_MODE_EXCLUSIVE;

use support::*;

struct Gateway(std::process::Child);

impl Drop for Gateway {
    fn drop(&mut self) {
        let _killed = self.0.kill();
        let _reaped = self.0.wait();
    }
}

/// A cluster whose `fs/` namespace holds only the root and an empty bucket `b`.
fn fs_cluster(base: u16) -> (SocketAddr, (tempfile::TempDir, tempfile::TempDir)) {
    let (mgr_addr, dirs, ps) = fs_cluster_with_ps(base, &[]);
    assert!(ps.is_none(), "no flags, so the in-process partition server");
    (mgr_addr, dirs)
}

/// `fs_cluster`, with the partition server run as the real `autumn-ps` when
/// `ps_flags` names any — the in-process one takes no parameters — kept alive
/// by the returned handle.
fn fs_cluster_with_ps(
    base: u16,
    ps_flags: &[&str],
) -> (SocketAddr, (tempfile::TempDir, tempfile::TempDir), Option<KillablePs>) {
    let mgr_addr = pick_addr();
    start_manager(mgr_addr);
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (n1, n2) = (pick_addr(), pick_addr());
    start_extent_node(n1, dirs.0.path().to_path_buf(), 1);
    start_extent_node(n2, dirs.1.path().to_path_buf(), 2);
    let ps = compio::runtime::Runtime::new().unwrap().block_on(async {
        let mgr = RpcClient::connect(mgr_addr).await.unwrap();
        register_two_nodes(&mgr, n1, n2, base).await;
        let (log, row, meta_stream) = create_three_streams(&mgr).await;
        upsert_partition(&mgr, base as u64 * 100 + 1, log, row, meta_stream, b"", b"\xff\xff\xff\xff").await;
        let ps_addr = pick_addr();
        let ps = match ps_flags.is_empty() {
            true => {
                start_partition_server(base as u64, mgr_addr, ps_addr);
                None
            }
            false => Some(start_partition_server_killable_with(base as u64, mgr_addr, ps_addr, ps_flags)),
        };
        compio::time::sleep(Duration::from_millis(1500)).await;
        create_namespaces(mgr_addr, &["fs"]).await;
        let mut st = FsState::new(&mgr_addr.to_string()).await.unwrap();
        meta::ensure_root(&mut st).await.unwrap();
        dir::mkdir(&mut st, 1, OsStr::new("b"), 0o755).await.unwrap();
        ps
    });
    (mgr_addr, dirs, ps)
}

fn spawn_gateway(mgr_addr: SocketAddr, addr: SocketAddr, stderr: std::process::Stdio) -> Gateway {
    spawn_gateway_with(mgr_addr, addr, std::process::Stdio::null(), stderr, &[])
}

/// `spawn_gateway` with extra `autumn-s3` flags. Both streams are the
/// caller's: a panic goes to stderr, `tracing_subscriber::fmt` to stdout, so a
/// test that reads the gateway's own account of a request wants the second.
fn spawn_gateway_with(
    mgr_addr: SocketAddr,
    addr: SocketAddr,
    stdout: std::process::Stdio,
    stderr: std::process::Stdio,
    extra: &[&str],
) -> Gateway {
    Gateway(
        std::process::Command::new(support_binary_path("autumn-s3"))
            .args(["--manager", &mgr_addr.to_string(), "--listen", "127.0.0.1", "--port", &addr.port().to_string(), "--workers", "1"])
            .args(extra)
            .stdout(stdout)
            .stderr(stderr)
            .spawn()
            .expect("spawn autumn-s3"),
    )
}

/// Wait until the gateway accepts.
fn wait_listening(addr: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while TcpStream::connect(addr).is_err() {
        assert!(Instant::now() < deadline, "autumn-s3 never listened");
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A cluster with an empty bucket `b`, and the gateway serving it.
fn gateway(base: u16) -> (Gateway, SocketAddr, SocketAddr, (tempfile::TempDir, tempfile::TempDir)) {
    let (mgr_addr, dirs) = fs_cluster(base);
    let addr = pick_addr();
    let gw = spawn_gateway(mgr_addr, addr, std::process::Stdio::null());
    wait_listening(addr);
    (gw, addr, mgr_addr, dirs)
}

/// One request on a fresh connection; the status code and the raw response.
fn http(addr: SocketAddr, method: &str, path: &str) -> (u16, String) {
    let mut c = TcpStream::connect(addr).unwrap();
    write!(c, "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
    let mut raw = Vec::new();
    c.read_to_end(&mut raw).unwrap();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let code = text.split_whitespace().nth(1).unwrap().parse().unwrap();
    (code, text)
}

/// One request on a kept-alive connection; the status code and the body
/// (read by its `Content-Length`).
fn keep_alive(c: &mut TcpStream, head: &str, body: &[u8]) -> (u16, Vec<u8>) {
    c.write_all(head.as_bytes()).unwrap();
    c.write_all(body).unwrap();
    let (code, len) = read_head(c);
    let mut out = vec![0u8; len];
    c.read_exact(&mut out).unwrap();
    (code, out)
}

/// A connection whose receive buffer is set BEFORE the connect, so the window
/// it advertises is small from the first segment and a body the test stops
/// reading blocks the gateway instead of landing in kernel buffers.
fn connect_throttled(addr: SocketAddr) -> TcpStream {
    use std::os::unix::io::FromRawFd;
    let size: libc::c_int = 16 << 10;
    unsafe {
        let fd = libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0);
        assert!(fd >= 0, "socket: {}", std::io::Error::last_os_error());
        let rc = libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            std::ptr::addr_of!(size).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
        assert_eq!(rc, 0, "SO_RCVBUF: {}", std::io::Error::last_os_error());
        let sa = libc::sockaddr_in {
            sin_family: libc::AF_INET as libc::sa_family_t,
            sin_port: addr.port().to_be(),
            sin_addr: libc::in_addr { s_addr: u32::from_ne_bytes([127, 0, 0, 1]) },
            sin_zero: [0; 8],
        };
        let rc = libc::connect(fd, std::ptr::addr_of!(sa).cast(), std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t);
        assert_eq!(rc, 0, "connect: {}", std::io::Error::last_os_error());
        TcpStream::from_raw_fd(fd)
    }
}

/// The response head alone: its status code and `Content-Length`. The body is
/// left in the socket for the caller to read as it likes.
fn read_head(c: &mut TcpStream) -> (u16, usize) {
    let mut raw = Vec::new();
    let mut byte = [0u8; 1];
    while !raw.ends_with(b"\r\n\r\n") {
        c.read_exact(&mut byte).unwrap();
        raw.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&raw).to_ascii_lowercase();
    let code = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    let len = head
        .lines()
        .find_map(|l| l.strip_prefix("content-length:"))
        .map_or(0, |v| v.trim().parse().unwrap());
    (code, len)
}

#[test]
fn a_bucket_with_a_trailing_slash_is_the_bucket() {
    let (_gw, addr, _mgr, _dirs) = gateway(266);
    for path in ["/b", "/b/"] {
        assert_eq!(http(addr, "HEAD", path).0, 200, "HEAD {path}");
        let (code, text) = http(addr, "GET", &format!("{path}?list-type=2"));
        assert_eq!(code, 200, "GET {path}: {text}");
        assert!(text.contains("<ListBucketResult"), "GET {path}: {text}");
    }
    assert_eq!(http(addr, "HEAD", "/missing/").0, 404);
    // A bucket subresource is refused, not answered with a listing.
    for q in ["location=", "versioning=", "uploads=", "marker=a", "list-type=1"] {
        let (code, text) = http(addr, "GET", &format!("/b/?{q}"));
        assert_eq!(code, 501, "GET /b/?{q}: {text}");
    }
}

/// With Nagle on, each small GET's response waited ~40 ms for the client's
/// delayed ACK. The median of 20 stays far below that floor.
#[test]
fn small_gets_on_one_connection_are_not_delayed() {
    let (_gw, addr, _mgr, _dirs) = gateway(267);
    let mut c = TcpStream::connect(addr).unwrap();
    let body: Vec<u8> = (0..4096u32).map(|i| i as u8).collect();
    let put = format!("PUT /b/small HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n", body.len());
    assert_eq!(keep_alive(&mut c, &put, &body).0, 200);

    let get = "GET /b/small HTTP/1.1\r\nHost: x\r\n\r\n";
    assert_eq!(keep_alive(&mut c, get, b""), (200, body.clone()));
    let mut took: Vec<Duration> = (0..20)
        .map(|_| {
            let started = Instant::now();
            assert_eq!(keep_alive(&mut c, get, b""), (200, body.clone()));
            started.elapsed()
        })
        .collect();
    took.sort();
    assert!(took[10] < Duration::from_millis(25), "median small GET took {:?} ({took:?})", took[10]);
}

/// An object of at most 4096 bytes lives in its inode: the GET reads it whole
/// in one get and pins nothing, so another client can take the file at once.
/// One byte larger, the body is streamed under a STABLE pin that lingers
/// after the GET (`--pin-linger-ms`, 2 s), and the same acquire is refused.
#[test]
fn an_inline_get_takes_no_lease() {
    let (_gw, addr, mgr, _dirs) = gateway(268);
    let mut c = TcpStream::connect(addr).unwrap();
    for (name, n) in [("small", 4096usize), ("big", 4097)] {
        let body: Vec<u8> = (0..n).map(|i| (i * 7) as u8).collect();
        let put = format!("PUT /b/{name} HTTP/1.1\r\nHost: x\r\nContent-Length: {n}\r\n\r\n");
        assert_eq!(keep_alive(&mut c, &put, &body).0, 200, "PUT {name}");
        let get = format!("GET /b/{name} HTTP/1.1\r\nHost: x\r\n\r\n");
        assert_eq!(keep_alive(&mut c, &get, b""), (200, body.clone()), "GET {name}");
        let ranged = format!("GET /b/{name} HTTP/1.1\r\nHost: x\r\nRange: bytes=4090-\r\n\r\n");
        assert_eq!(keep_alive(&mut c, &ranged, b""), (206, body[4090..].to_vec()), "ranged GET {name}");
        let suffix = format!("GET /b/{name} HTTP/1.1\r\nHost: x\r\nRange: bytes=-5\r\n\r\n");
        assert_eq!(keep_alive(&mut c, &suffix, b""), (206, body[n - 5..].to_vec()), "suffix GET {name}");
        let past = format!("GET /b/{name} HTTP/1.1\r\nHost: x\r\nRange: bytes={n}-\r\n\r\n");
        assert_eq!(keep_alive(&mut c, &past, b"").0, 416, "unsatisfiable GET {name}");
    }

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mut st = FsState::new(&mgr.to_string()).await.unwrap();
        let other = LeaseHolder::new(autumn_rpc::lease_rpc::CLIENT_KIND_TOOL, "other");
        for (name, free) in [("small", true), ("big", false)] {
            let get = format!("GET /b/{name} HTTP/1.1\r\nHost: x\r\n\r\n");
            assert_eq!(keep_alive(&mut c, &get, b"").0, 200);
            let ino = dir::resolve(&mut st, &format!("/b/{name}")).await.unwrap().unwrap();
            let granted = match lease::acquire(&st.client, &other, ino, LEASE_MODE_EXCLUSIVE).await.unwrap() {
                AcquireResult::Granted(_) => true,
                AcquireResult::Conflict { .. } | AcquireResult::RevokePending { .. } | AcquireResult::NotFound => false,
            };
            assert_eq!(granted, free, "EXCLUSIVE on {name} right after its GET");
            if granted {
                lease::release(&st.client, &other, ino).await.unwrap();
            }
        }
    });
}

/// The worker caches the directories a GET walks through and never
/// invalidates them; a lookup under a cached directory that finds nothing is
/// redone reading every entry. A prefix directory removed and created again
/// behind the gateway (a new inode under the same name) is therefore found
/// on the first GET after it.
#[test]
fn a_directory_replaced_behind_the_gateway_is_found_again() {
    let (_gw, addr, mgr, _dirs) = gateway(269);
    let mut c = TcpStream::connect(addr).unwrap();
    let put = |c: &mut TcpStream, key: &str, body: &[u8]| {
        let head = format!("PUT /b/{key} HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n", body.len());
        assert_eq!(keep_alive(c, &head, body).0, 200, "PUT {key}");
    };
    let get = |c: &mut TcpStream, key: &str| keep_alive(c, &format!("GET /b/{key} HTTP/1.1\r\nHost: x\r\n\r\n"), b"");

    put(&mut c, "d/x", b"old");
    assert_eq!(get(&mut c, "d/x"), (200, b"old".to_vec()), "caches b/ and d/");
    assert_eq!(keep_alive(&mut c, "DELETE /b/d/x HTTP/1.1\r\nHost: x\r\n\r\n", b"").0, 204);

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mut st = FsState::new(&mgr.to_string()).await.unwrap();
        let b = dir::resolve(&mut st, "/b").await.unwrap().unwrap();
        dir::rmdir(&mut st, b, OsStr::new("d")).await.unwrap();
    });
    put(&mut c, "d/y", b"new");
    assert_eq!(get(&mut c, "d/y"), (200, b"new".to_vec()), "found under the new d/");
    assert_eq!(http(addr, "HEAD", "/b/d/y").0, 200, "HEAD too");
}

/// A cached directory's name taken over by a file: the directory renamed
/// away behind the gateway (it still exists), then a file put under the old
/// name. The last component is never taken from the cache, so the key is the
/// file — it used to resolve to the renamed directory and answer 404 for
/// good, since a directory is no object and nothing ever refreshed it.
#[test]
fn a_cached_directory_name_taken_by_a_file_is_the_file() {
    let (_gw, addr, mgr, _dirs) = gateway(270);
    let mut c = TcpStream::connect(addr).unwrap();
    let put = |c: &mut TcpStream, key: &str, body: &[u8]| {
        let head = format!("PUT /b/{key} HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n", body.len());
        assert_eq!(keep_alive(c, &head, body).0, 200, "PUT {key}");
    };
    let get = |c: &mut TcpStream, key: &str| keep_alive(c, &format!("GET /b/{key} HTTP/1.1\r\nHost: x\r\n\r\n"), b"");

    put(&mut c, "d/x", b"in d");
    assert_eq!(get(&mut c, "d/x").0, 200, "caches b/ and d/");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mut st = FsState::new(&mgr.to_string()).await.unwrap();
        let b = dir::resolve(&mut st, "/b").await.unwrap().unwrap();
        dir::rename(&mut st, b, OsStr::new("d"), b, OsStr::new("old")).await.unwrap();
    });
    put(&mut c, "d", b"a file");
    for _ in 0..2 {
        assert_eq!(get(&mut c, "d"), (200, b"a file".to_vec()));
    }
    assert_eq!(http(addr, "HEAD", "/b/d").0, 200);
    assert_eq!(get(&mut c, "old/x"), (200, b"in d".to_vec()), "the renamed directory");
}

/// The gateway checks the fs schema stamp at start, as every fs client does:
/// a tree stamped with another version is refused before anything serves.
#[test]
fn the_gateway_refuses_a_tree_of_another_schema() {
    let (mgr_addr, _dirs) = fs_cluster(271);
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mut st = FsState::new(&mgr_addr.to_string()).await.unwrap();
        let other = (autumn_fs::schema::SCHEMA_VERSION - 1).to_be_bytes();
        st.kv_put(&autumn_fs::key::schema_version_key(), &other).await.unwrap();
    });
    let addr = pick_addr();
    let mut gw = spawn_gateway(mgr_addr, addr, std::process::Stdio::piped());
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(s) = gw.0.try_wait().unwrap() {
            break s;
        }
        assert!(TcpStream::connect(addr).is_err(), "autumn-s3 serves a tree of another schema");
        assert!(Instant::now() < deadline, "autumn-s3 neither exited nor listened");
        std::thread::sleep(Duration::from_millis(200));
    };
    let mut err = String::new();
    gw.0.stderr.take().unwrap().read_to_string(&mut err).unwrap();
    assert!(!status.success(), "{err}");
    assert!(err.contains("!= supported"), "{err}");
}

/// A page on another site can post a form (`text/plain`, no preflight) to a
/// gateway the operator's browser reaches; the browser adds `Origin`, and no
/// S3 client sends one. Such a change is refused; the same request without
/// `Origin` is the control and goes through.
#[test]
fn a_change_sent_by_another_site_s_page_is_refused() {
    let (_gw, addr, _mgr, _dirs) = gateway(272);
    let mut c = TcpStream::connect(addr).unwrap();
    let put = "PUT /b/k HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\n\r\n";
    assert_eq!(keep_alive(&mut c, put, b"x").0, 200);
    let xml = b"<Delete><Object><Key>k</Key></Object></Delete>";
    let post = |origin: &str| {
        format!(
            "POST /b?delete HTTP/1.1\r\nHost: x\r\nContent-Type: text/plain\r\n{origin}Content-Length: {}\r\n\r\n",
            xml.len()
        )
    };
    let (code, body) = keep_alive(&mut c, &post("Origin: http://evil.example\r\n"), xml);
    assert_eq!(code, 403, "{}", String::from_utf8_lossy(&body));
    assert_eq!(http(addr, "GET", "/b/k").0, 200, "the object went");
    for (method, path) in [("PUT", "/b/k2"), ("POST", "/b/k3?uploads"), ("DELETE", "/b/k")] {
        let head = format!("{method} {path} HTTP/1.1\r\nHost: x\r\nOrigin: http://evil.example\r\nContent-Length: 0\r\n\r\n");
        assert_eq!(keep_alive(&mut c, &head, b"").0, 403, "{method} {path}");
    }
    assert_eq!(http(addr, "GET", "/b/k").0, 200);
    assert_eq!(keep_alive(&mut c, &post(""), xml).0, 200);
    assert_eq!(http(addr, "GET", "/b/k").0, 404, "the control did not delete");
}

/// A GET arriving after the partition has forgotten its lease streams under a
/// pin that protects nothing — `pin_locked` shares a slot without asking the
/// partition, and `Pin::alive` reads only that slot — while the reclaimer is
/// granted EXCLUSIVE and deletes the data. A plain file's deleted extent
/// reads back as a hole, so the body ran to its full `Content-Length`: a 200
/// whose every byte is zeros. `crates/server/CLAUDE.md` has the rest.
///
/// The file is written as the mount writes (the shape a weight read back
/// through S3 has; a gateway-written object is segmented and fails loudly).
/// The window is installed, not raced: a short lease TTL with a heartbeat too
/// slow to renew or notice it, and the test deletes the extents itself, which
/// is `reclaim_unreachable`'s second phase (the inode key goes in its third).
#[test]
fn a_get_does_not_serve_zeros_for_data_reclaimed_under_its_pin() {
    const SIZE: usize = 1 << 20;
    // The lease TTL has to stay above twice the validate TTL (`PsParams`).
    let ps_flags = ["--lease-ttl-secs", "4", "--lease-validate-ttl-ms", "1000", "--lease-validate-timeout-ms", "500"];
    let (mgr_addr, _dirs, _ps) = fs_cluster_with_ps(273, &ps_flags);
    let addr = pick_addr();
    // The first GET's pin is kept by the linger, no heartbeat renews it, and
    // no sweep reclaims behind the test: the deletes below are the test's.
    let flags = ["--lease-heartbeat-secs", "600", "--sweep-interval-secs", "0", "--pin-linger-ms", "600000"];
    let _gw = spawn_gateway_with(mgr_addr, addr, std::process::Stdio::null(), std::process::Stdio::null(), &flags);
    wait_listening(addr);

    let body: Vec<u8> = (0..SIZE).map(|i| (i % 255 + 1) as u8).collect();
    let ino = compio::runtime::Runtime::new().unwrap().block_on(async {
        let mut st = FsState::new(&mgr_addr.to_string()).await.unwrap();
        let bucket = dir::resolve(&mut st, "/b").await.unwrap().expect("the bucket");
        let (ino, _) = dir::create(&mut st, bucket, OsStr::new("big"), 0o644).await.unwrap();
        autumn_fs::write::write(&mut st, ino, 0, &body).await.unwrap();
        autumn_fs::write::flush_inode(&mut st, ino, autumn_fs::write::FlushReport::ToApplication).await.unwrap();
        // The writer's own lease would refuse the gateway's pin outright.
        lease::release(&st.client, &st.client_id, ino).await.unwrap();
        ino
    });

    // The first GET takes the pin, and the linger keeps its slot afterwards.
    let mut c = TcpStream::connect(addr).unwrap();
    let get = "GET /b/big HTTP/1.1\r\nHost: x\r\n\r\n";
    assert_eq!(keep_alive(&mut c, get, b""), (200, body.clone()), "the first GET");

    // The partition's lease lapses, unrenewed; the gateway's slot stays.
    std::thread::sleep(Duration::from_secs(6));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mut st = FsState::new(&mgr_addr.to_string()).await.unwrap();
        autumn_fs::extent::delete_all_extents(&mut st, ino).await.unwrap();
    });

    // What arrives has to be the file; the transfer may instead end short or
    // fail, which is the honest answer once the pin cannot be proved.
    let mut g = TcpStream::connect(addr).unwrap();
    write!(g, "GET /b/big HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
    // The headers went out before the body could know: what must not happen
    // is that the body then satisfies them.
    assert_eq!(read_head(&mut g), (200, SIZE), "the second GET's head");
    let mut got = Vec::new();
    let read = g.read_to_end(&mut got);
    let good = got.iter().zip(&body).take_while(|(a, b)| a == b).count();
    assert_eq!(
        good,
        got.len(),
        "{} bytes arrived ({read:?}), the first {good} of them the file",
        got.len()
    );
    // And it has to be visibly unfinished, not an empty-looking success: the
    // file's data is gone, so no complete body can be the file.
    assert!(got.len() < SIZE, "a complete body arrived for a file whose data was reclaimed");
}

/// An overwrite retires the replaced inode and gives up the REPLACE it took
/// on it, so the reclaimer — another client — is not refused. A release names
/// a client and a name, NOT a mode, so that used to give up the STABLE pin a
/// GET of that inode is streaming under, on the very worker streaming it —
/// failing a GET nothing is wrong with, over the one thing a GET is meant to
/// survive.
#[test]
fn an_overwrite_keeps_the_pin_a_get_of_the_replaced_inode_holds() {
    let (mgr, _dirs) = fs_cluster(274);
    let addr = pick_addr();
    // The linger keeps the GET's slot, as a body in flight would.
    let _gw = spawn_gateway_with(mgr, addr, std::process::Stdio::null(), std::process::Stdio::null(), &["--pin-linger-ms", "600000"]);
    wait_listening(addr);
    let body = vec![7u8; 8 << 10];
    let mut c = TcpStream::connect(addr).unwrap();
    let put = format!("PUT /b/k HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n", body.len());
    assert_eq!(keep_alive(&mut c, &put, &body).0, 200, "the first PUT");

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mut st = FsState::new(&mgr.to_string()).await.unwrap();
        let old = dir::resolve(&mut st, "/b/k").await.unwrap().expect("the object");
        // The GET's pin lingers on the worker, as it does mid-body.
        assert_eq!(keep_alive(&mut c, "GET /b/k HTTP/1.1\r\nHost: x\r\n\r\n", b""), (200, body.clone()));
        assert_eq!(keep_alive(&mut c, &put, &body).0, 200, "the overwrite");

        // The pin still refuses the reclaimer's EXCLUSIVE on the old inode.
        let other = LeaseHolder::new(autumn_rpc::lease_rpc::CLIENT_KIND_TOOL, "reclaimer");
        // WHO refuses is the point: the pin, not a reclaimer the release let
        // in (`registry::held_by`).
        let refused_by = match lease::acquire(&st.client, &other, old, LEASE_MODE_EXCLUSIVE).await.unwrap() {
            AcquireResult::Conflict { message } => message,
            other => format!("{} on the replaced inode {old}", match other {
                AcquireResult::Granted(_) => "granted",
                AcquireResult::RevokePending { .. } => "a revoke is pending",
                _ => "no inode",
            }),
        };
        // Either mode this worker kept says the inode is still ITS own; an
        // exclusive holder or a grant says the release let the reclaimer in.
        let kept = refused_by.contains("stable reader") || refused_by.contains("replacing writer");
        assert!(kept, "the overwrite gave up the GET's pin: {refused_by}");
    });
}


/// The other half of the release rule. A swap that does NOT land — a stale
/// `If-Match`, a lost CAS, an unknown outcome — leaves the name on the inode
/// it was going to replace, and there another client's overwrite is refused by
/// a REPLACE and never was by a pin. So that release must still happen, pin or
/// no pin, and the slot it leaves behind must not be served to the next GET as
/// a live pin.
#[test]
fn a_swap_that_did_not_land_gives_the_replace_back() {
    let (mgr, _dirs) = fs_cluster(275);
    let addr = pick_addr();
    let _gw = spawn_gateway_with(mgr, addr, std::process::Stdio::null(), std::process::Stdio::null(), &["--pin-linger-ms", "600000"]);
    wait_listening(addr);

    // Over the inline threshold, so the GET below pins it.
    let body = vec![3u8; 8 << 10];
    let mut c = TcpStream::connect(addr).unwrap();
    let put = format!("PUT /b/k HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n", body.len());
    assert_eq!(keep_alive(&mut c, &put, &body).0, 200, "the first PUT");

    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mut st = FsState::new(&mgr.to_string()).await.unwrap();
        let ino = dir::resolve(&mut st, "/b/k").await.unwrap().expect("the object");
        assert_eq!(keep_alive(&mut c, "GET /b/k HTTP/1.1\r\nHost: x\r\n\r\n", b"").0, 200, "the GET pins it");

        let stale = format!(
            "PUT /b/k HTTP/1.1\r\nHost: x\r\nIf-Match: \"0-0\"\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        assert_eq!(keep_alive(&mut c, &stale, &body).0, 412, "the swap must not land");

        // The name still leads here, so the inode must be another client's to
        // replace — the pin never stood in the way of that.
        let other = LeaseHolder::new(autumn_rpc::lease_rpc::CLIENT_KIND_TOOL, "publisher");
        let granted = matches!(
            lease::acquire(&st.client, &other, ino, autumn_rpc::lease_rpc::MODE_REPLACE).await.unwrap(),
            AcquireResult::Granted(_)
        );
        assert!(granted, "a swap that did not land kept its REPLACE on the inode the name still leads to");
        lease::release(&st.client, &other, ino).await.unwrap();

        // And the slot it left is not served as a live pin: this GET takes the
        // lease again rather than waiting out the linger.
        assert_eq!(keep_alive(&mut c, "GET /b/k HTTP/1.1\r\nHost: x\r\n\r\n", b""), (200, body.clone()));
    });
}

/// One `autumn_ps_*` series off the partition server's own `/metrics`.
fn ps_metric(addr: SocketAddr, name: &str) -> u64 {
    let (code, text) = http(addr, "GET", "/metrics");
    assert_eq!(code, 200, "metrics on {addr}");
    let line = text.lines().find(|l| l.split_whitespace().next() == Some(name)).unwrap_or_else(|| panic!("{name} missing"));
    line.split_whitespace().nth(1).unwrap().parse::<f64>().unwrap() as u64
}

/// A pin's grant carries the inode the partition read AFTER installing it
/// (`acquire_with_value`), which is the one thing the read after the pin was
/// for, so a GET that TAKES a pin reads the inode once: for its inline check.
/// A GET that SHARES this worker's slot skips that check and reads the inode
/// under the pin instead — also once.
///
/// So the two cost the SAME, and that equality is the assertion: with the
/// grant carrying no value the taking GET reads the inode twice and the
/// sharing one still once. Counted on the partition server's own reads
/// (`autumn_ps_get_duration_seconds_count`, one per served read request).
/// Two objects of one size in one warm bucket, so the walk and the body
/// cancel and only the inode is left — a relative count, because what the
/// body costs is not what this is about.
///
/// The first GET of an object can only take a fresh pin, and a second GET of
/// the object just read shares one for as long as the linger holds its slot —
/// so the linger is set to TEN MINUTES, not to the 2 s default. Both halves
/// matter: waiting a pin out instead of using a fresh name would make a
/// slipped linger read as two fresh pins (4 == 4 with the change, 5 == 5
/// without), and a 2 s linger under a loaded full suite could lapse between
/// the two GETs and read the same way. Either slip leaves the equality true
/// on both builds, so the test would pass green with the grant's value
/// dropped.
#[test]
fn a_get_that_takes_a_pin_reads_the_inode_with_its_grant() {
    let mport = pick_addr().port().to_string();
    let ps_flags = ["--metrics-port", &mport];
    let (mgr_addr, _dirs, _ps) = fs_cluster_with_ps(282, &ps_flags);
    let metrics: SocketAddr = format!("127.0.0.1:{mport}").parse().unwrap();
    let addr = pick_addr();
    // No sweep reads a key behind the test, and no linger can lapse between
    // the two GETs that are counted (see the comment above).
    let flags = ["--sweep-interval-secs", "0", "--pin-linger-ms", "600000"];
    let _gw = spawn_gateway_with(mgr_addr, addr, std::process::Stdio::null(), std::process::Stdio::null(), &flags);
    wait_listening(addr);

    let n = 64 << 10;
    let body: Vec<u8> = (0..n).map(|i| (i * 7) as u8).collect();
    let mut c = TcpStream::connect(addr).unwrap();
    for name in ["one", "two"] {
        let put = format!("PUT /b/{name} HTTP/1.1\r\nHost: x\r\nContent-Length: {n}\r\n\r\n");
        assert_eq!(keep_alive(&mut c, &put, &body).0, 200, "PUT {name}");
    }

    // The first GET caches the bucket directory, so what is counted below is
    // a warm walk; it also leaves `one` pinned for the linger.
    let (one, two) = ("GET /b/one HTTP/1.1\r\nHost: x\r\n\r\n", "GET /b/two HTTP/1.1\r\nHost: x\r\n\r\n");
    assert_eq!(keep_alive(&mut c, one, b"").0, 200, "the warming GET");

    let before = ps_metric(metrics, "autumn_ps_get_duration_seconds_count");
    assert_eq!(keep_alive(&mut c, one, b""), (200, body.clone()), "the GET that shares the pin");
    let shared_at = ps_metric(metrics, "autumn_ps_get_duration_seconds_count");
    assert_eq!(keep_alive(&mut c, two, b""), (200, body), "the GET that takes one");
    let fresh_at = ps_metric(metrics, "autumn_ps_get_duration_seconds_count");

    let (shared, fresh) = (shared_at - before, fresh_at - shared_at);
    assert_eq!(fresh, shared, "taking a pin read {fresh} keys, sharing one {shared}");
    // The absolute count as well, so a read added to BOTH legs cannot pass
    // the equality: the name, the inode, and two of a 64 KiB body.
    assert_eq!(fresh, 4, "a 64 KiB GET is its name, its inode and two body reads, not {fresh}");
}

/// The proof reached with earlier chunks ALREADY ON THE WIRE, which is what
/// the other tests cannot do. The client sets its receive window before its
/// connect, so the worker's read-ahead blocks on the socket.
///
/// What a completed body may never carry is a byte that is not the file. It
/// does not undo the holes already sent: the chunks read before the data went
/// are the file, the ones read after it are zeros and are gone, and the last
/// chunk is where the pin is asked for. So the honest outcome is a body cut
/// short of its declared length, and the gateway's own line for that cut is
/// what this asserts — a body can end short for half a dozen other reasons.
#[test]
fn a_get_cut_mid_body_never_completes_one_that_carries_holes() {
    const SIZE: usize = 64 << 20;
    const RCVBUF: usize = 16 << 10;
    // `autumn_s3::CHUNK`, which a binary does not export.
    const CHUNK: usize = 8 << 20;
    // The worker must not get the WHOLE body away before the data goes, and
    // what lets it run ahead is the sockets, not the gateway: its send queue
    // grows to tcp_wmem's max and the client's window to twice SO_RCVBUF.
    let wmem_max: usize = std::fs::read_to_string("/proc/sys/net/ipv4/tcp_wmem")
        .expect("tcp_wmem")
        .split_whitespace()
        .nth(2)
        .and_then(|v| v.parse().ok())
        .expect("tcp_wmem max");
    let queued = wmem_max + 2 * RCVBUF + CHUNK;
    assert!(queued < SIZE, "this host queues up to {queued} bytes, so raise SIZE above it (tcp_wmem max {wmem_max})");

    let ps_flags = ["--lease-ttl-secs", "4", "--lease-validate-ttl-ms", "1000", "--lease-validate-timeout-ms", "500"];
    let (mgr_addr, _dirs, _ps) = fs_cluster_with_ps(281, &ps_flags);
    let addr = pick_addr();
    let logs = tempfile::tempdir().unwrap();
    let log = logs.path().join("autumn-s3.log");
    let flags = ["--lease-heartbeat-secs", "600", "--sweep-interval-secs", "0", "--pin-linger-ms", "600000"];
    let _gw = spawn_gateway_with(
        mgr_addr,
        addr,
        std::fs::File::create(&log).unwrap().into(),
        std::fs::OpenOptions::new().append(true).open(&log).unwrap().into(),
        &flags,
    );
    wait_listening(addr);

    let body: Vec<u8> = (0..SIZE).map(|i| (i % 255 + 1) as u8).collect();
    let ino = compio::runtime::Runtime::new().unwrap().block_on(async {
        let mut st = FsState::new(&mgr_addr.to_string()).await.unwrap();
        let bucket = dir::resolve(&mut st, "/b").await.unwrap().expect("the bucket");
        let (ino, _) = dir::create(&mut st, bucket, OsStr::new("big"), 0o644).await.unwrap();
        autumn_fs::write::write(&mut st, ino, 0, &body).await.unwrap();
        autumn_fs::write::flush_inode(&mut st, ino, autumn_fs::write::FlushReport::ToApplication).await.unwrap();
        lease::release(&st.client, &st.client_id, ino).await.unwrap();
        ino
    });

    let mut g = connect_throttled(addr);
    write!(g, "GET /b/big HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
    assert_eq!(read_head(&mut g), (200, SIZE), "the GET's head");
    let mut got = vec![0u8; 64 << 10];
    g.read_exact(&mut got).unwrap();

    // In the order production reaches it: the pin lapses unrenewed, and only
    // then is the reclaimer granted the EXCLUSIVE it deletes under — a grant
    // that is itself the proof the pin is gone.
    std::thread::sleep(Duration::from_secs(6));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let mut st = FsState::new(&mgr_addr.to_string()).await.unwrap();
        let reclaimer = LeaseHolder::new(autumn_rpc::lease_rpc::CLIENT_KIND_TOOL, "reclaimer");
        let held = match lease::acquire(&st.client, &reclaimer, ino, LEASE_MODE_EXCLUSIVE).await.unwrap() {
            AcquireResult::Granted(g) => autumn_fs::ino_lease::InoLease { ino, lease_epoch: g.version },
            other => panic!("the pin did not lapse, so nothing could reclaim under it: {}", match other {
                AcquireResult::Conflict { message } => message,
                AcquireResult::RevokePending { .. } => "a revoke is pending".to_string(),
                _ => "no inode".to_string(),
            }),
        };
        autumn_fs::extent::delete_all_extents_with(&mut st, ino, held).await.unwrap();
    });

    let mut buf = [0u8; 64 << 10];
    let ended = loop {
        match g.read(&mut buf) {
            Ok(0) => break Ok(()),
            Ok(n) => got.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => break Err(e),
        }
    };
    let good = got.iter().zip(&body).take_while(|(a, b)| a == b).count();
    let said = std::fs::read_to_string(&log).unwrap_or_default();
    assert!(
        got.len() < SIZE,
        "a body of {} bytes arrived whole, {good} of it the file ({ended:?})",
        got.len()
    );
    // And it was cut by the proof, not by one of the other ways a body ends.
    assert!(
        said.contains("could not prove its pin"),
        "the body was cut after {} bytes ({ended:?}) but the gateway does not say the pin was why:\n{said}",
        got.len()
    );
}
