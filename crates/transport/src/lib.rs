//! autumn-transport — pluggable transport for autumn-rs (TCP today, UCX optional).
//!
//! ## Why enum dispatch instead of trait objects
//!
//! Spec §3 originally drafted `Box<dyn AutumnConn>` for runtime polymorphism.
//! That doesn't compile against compio: `compio::io::AsyncRead::read` and
//! `AsyncWrite::write` are generic over the buffer type (`B: IoBufMut`,
//! `T: IoBuf`), and a trait with generic methods is not `dyn`-compatible.
//!
//! Instead we expose concrete `enum Conn { Tcp(...), Ucx(...) }` /
//! `enum Listener` / `enum ReadHalf` / `enum WriteHalf`. The `AutumnTransport`
//! trait stays `dyn`-safe (its methods are non-generic, returning the concrete
//! enums) so `&'static dyn AutumnTransport` from `init()` still gives runtime
//! transport selection. Hot-path I/O dispatches via enum match — strictly
//! cheaper than the vtable hop §12 Q2 originally analysed.
//!
//! TCP variants carry `compio::net` types directly; UCX variants (Phase 3)
//! will carry the custom `UcxConn` / `UcxListener` types from `crate::ucx`.

use std::io;
use std::net::SocketAddr;
use std::sync::OnceLock;

mod lend;
mod recv_dest;
mod tcp;
mod zerocopy;
#[cfg(feature = "ucx")]
mod ucx;

// the registered-buffer pool is transport-agnostic (compiles with and
// without `ucx`); only the `ibv_reg_mr` call inside is `cfg(ucx)`. Declared at
// top level (file lives under ucx/ for history) so autumn-rpc/stream can use
// `PooledBuf` with no `cfg` — preserving the "only the transport leaf is
// cfg-gated" pattern.
#[path = "ucx/regpool.rs"]
mod regpool;

pub use regpool::{
    acquire as regpool_acquire, set_regpool_cap_bytes,
    acquire_for as regpool_acquire_for, acquire_many_for as regpool_acquire_many_for, acquire_charged_if_room as regpool_acquire_charged_if_room, snapshot as regpool_snapshot, log_snapshot as regpool_log, render_prometheus as render_regpool_metrics, try_acquire_for as regpool_try_acquire_for,
    thread_share_of as regpool_thread_share_of, thread_held as regpool_thread_held, Arena, PoolError, PooledBuf, RegBytes, RegpoolStats, Use as PoolUse,
    UseStats as PoolUseStats,
};
pub use lend::{lend, with_lent_pages, Region, Returned};
/// The largest buffer the pool hands out; a larger value is not sent or
/// received over UCX as one piece.
pub use regpool::MAX_CHUNK_BYTES as POOL_MAX_BUFFER_BYTES;
pub use recv_dest::{OwnedRecv, RecvDest, Released};

/// Values at least this long take the bulk paths: the SDK's bulk reads and
/// writes (`bulk_worthwhile`), the TCP receive into a pool buffer, and over UCX
/// an active message by rendezvous (below it, eager). One value, measured on
/// the bulk read/write paths (autumn-client `BULK_MIN_BYTES`).
pub const BULK_MIN_BYTES: usize = 64 * 1024;

/// Large values as UCX active messages, received by rendezvous straight into
/// the receiver's memory (`ucx/am.rs`). UCX only: elsewhere `expect` fails and
/// `WriteHalf::am_sender` is `None`.
pub mod am {
    use std::io;

    /// Largest piece an unregistered frame value is sent in: each is copied
    /// into the pool on its own, just before its send.
    pub const STAGED_PIECE_BYTES: usize = 4 << 20;
    /// Staged pieces of one frame in flight at once.
    pub const STAGED_WINDOW: usize = 4;

    pub enum Arrival {
        /// The value (this many bytes) is in the memory.
        Received(usize),
        /// The value (this many bytes) is longer than the memory: not received.
        TooLong(usize),
    }

    /// Where the value with one tag goes; see `ucx::am::Expected`.
    pub struct Expected {
        #[cfg(feature = "ucx")]
        inner: crate::ucx::am::Expected,
    }

    /// This thread's values received as active messages: (eager, rendezvous).
    pub fn received_counts() -> (u64, u64) {
        #[cfg(feature = "ucx")]
        return crate::ucx::am::received_counts();
        #[cfg(not(feature = "ucx"))]
        (0, 0)
    }

    /// This thread's values sent: (with their slab's memh, without).
    pub fn sent_counts() -> (u64, u64) {
        #[cfg(feature = "ucx")]
        return crate::ucx::am::sent_counts();
        #[cfg(not(feature = "ucx"))]
        (0, 0)
    }

    /// Bytes this process sent as active messages: (with a memh, without).
    pub fn sent_bytes() -> (u64, u64) {
        #[cfg(feature = "ucx")]
        return crate::ucx::am::sent_bytes();
        #[cfg(not(feature = "ucx"))]
        (0, 0)
    }

    /// Bytes this process copied into a pool buffer before sending them,
    /// because they came without a memh.
    pub fn staged_bytes() -> u64 {
        #[cfg(feature = "ucx")]
        return crate::ucx::am::staged_bytes();
        #[cfg(not(feature = "ucx"))]
        0
    }

    /// Bytes of asked-for values this thread received into a pool buffer and
    /// copied into the caller's memory, which had no registration.
    pub fn landed_bytes() -> u64 {
        #[cfg(feature = "ucx")]
        return crate::ucx::am::landed_bytes();
        #[cfg(not(feature = "ucx"))]
        0
    }

    /// Bytes of asked-for values this thread received straight into the
    /// caller's registered memory (no copy).
    pub fn in_place_bytes() -> u64 {
        #[cfg(feature = "ucx")]
        return crate::ucx::am::in_place_bytes();
        #[cfg(not(feature = "ucx"))]
        0
    }

    /// `in_place_bytes` of the whole process.
    pub fn in_place_bytes_total() -> u64 {
        #[cfg(feature = "ucx")]
        return crate::ucx::am::in_place_bytes_total();
        #[cfg(not(feature = "ucx"))]
        0
    }

    /// This thread's rendezvous receives posted with a memh, and without one
    /// (memory UCX had to register itself).
    pub fn received_memh_counts() -> (u64, u64) {
        #[cfg(feature = "ucx")]
        return crate::ucx::am::received_memh_counts();
        #[cfg(not(feature = "ucx"))]
        (0, 0)
    }

    /// `landed_bytes` of the whole process.
    pub fn landed_bytes_total() -> u64 {
        #[cfg(feature = "ucx")]
        return crate::ucx::am::landed_bytes_total();
        #[cfg(not(feature = "ucx"))]
        0
    }

    /// This thread's values copied into a pool buffer to be sent.
    pub fn staged_count() -> u64 {
        #[cfg(feature = "ucx")]
        return crate::ucx::am::staged_count();
        #[cfg(not(feature = "ucx"))]
        0
    }

    /// A tag no other value expected on this thread carries.
    pub fn next_tag() -> u64 {
        #[cfg(feature = "ucx")]
        return crate::ucx::am::next_tag();
        #[cfg(not(feature = "ucx"))]
        0
    }

    /// Register `dest` for the value tagged `tag`, before it can be sent.
    /// Inside `region` the value is received straight into `dest`; anywhere
    /// else into a pool buffer and copied into `dest` once in (UCX is never
    /// handed memory to register itself). `Unsupported` for an unregistered
    /// `dest` over 256 MiB (no pool buffer that large).
    pub fn expect(
        tag: u64,
        dest: crate::RecvDest,
        region: Option<&std::sync::Arc<crate::Region>>,
    ) -> io::Result<Expected> {
        #[cfg(feature = "ucx")]
        if crate::runtime_transport_is_ucx() {
            return Ok(Expected { inner: crate::ucx::am::expect(tag, dest, region)? });
        }
        let _ = (tag, dest, region);
        Err(io::Error::new(io::ErrorKind::Unsupported, "AM values need the UCX transport"))
    }

    impl Expected {
        pub async fn arrived(&self) -> io::Result<Arrival> {
            #[cfg(feature = "ucx")]
            return self.inner.arrived().await.map(|a| match a {
                crate::ucx::am::Arrival::Received(n) => Arrival::Received(n),
                crate::ucx::am::Arrival::TooLong(n) => Arrival::TooLong(n),
            });
            #[cfg(not(feature = "ucx"))]
            unreachable!("no Expected without UCX")
        }

        /// Stop waiting; returns once nothing writes the memory any more.
        pub async fn finish(self) {
            #[cfg(feature = "ucx")]
            self.inner.finish().await;
        }
    }

    /// Sends tagged values on one UCX connection. Each send has `timeout()`
    /// for the receiver to take its value; past it the connection is closed,
    /// which lets go of that value and of every other send on it.
    #[derive(Clone)]
    pub struct Sender {
        #[cfg(feature = "ucx")]
        pub(crate) ep: std::rc::Rc<crate::ucx::endpoint::UcxEp>,
        #[cfg_attr(not(feature = "ucx"), allow(dead_code))]
        pub(crate) timeout: fn() -> std::time::Duration,
    }

    impl Sender {
        /// Completes once the receiver fetched or dropped `value`, or with
        /// `TimedOut` (the connection closed) when it did neither in time.
        pub async fn send(&self, tag: u64, value: impl Into<crate::RegBytes>) -> io::Result<()> {
            #[cfg(feature = "ucx")]
            return crate::ucx::am::send(&self.ep, tag, value.into(), (self.timeout)()).await;
            #[cfg(not(feature = "ucx"))]
            {
                let _ = (tag, value);
                unreachable!("no Sender without UCX")
            }
        }

        /// Send a frame's values (`(tag, value)`) and return at once. Values
        /// with a memh go each on its own task, as `post_frame_value`; the
        /// others are copied into the pool to be sent, so they go on one task
        /// with at most `STAGED_WINDOW` in flight: a large unregistered value
        /// (an SST, cut into `STAGED_PIECE_BYTES` pieces) never takes more
        /// pool than that.
        pub fn post_frame_values(&self, values: Vec<(u64, crate::RegBytes)>) {
            #[cfg(feature = "ucx")]
            {
                use futures::StreamExt;
                let (direct, staged): (Vec<_>, Vec<_>) =
                    values.into_iter().partition(|(_, v)| v.is_registered() || v.is_empty());
                for (tag, v) in direct {
                    self.post_frame_value(tag, v);
                }
                if staged.is_empty() {
                    return;
                }
                let ep = self.ep.clone();
                let timeout = self.timeout;
                compio::runtime::spawn(async move {
                    let send = |(tag, value): (u64, crate::RegBytes)| {
                        let ep = ep.clone();
                        async move {
                            // A send on a connection a timeout closed (logged
                            // there) is one of its casualties.
                            let sent = crate::ucx::am::send_frame_value(&ep, tag, value, timeout()).await;
                            if let (Err(e), true) = (sent, ep.ptr().is_ok()) {
                                tracing::warn!(tag, error = %e, "frame value send failed");
                            }
                        }
                    };
                    let mut rest = staged.into_iter();
                    let mut running = futures::stream::FuturesUnordered::new();
                    loop {
                        while running.len() < STAGED_WINDOW {
                            match rest.next() {
                                Some(v) => running.push(send(v)),
                                None => break,
                            }
                        }
                        if running.next().await.is_none() {
                            break;
                        }
                    }
                })
                .detach();
            }
            #[cfg(not(feature = "ucx"))]
            {
                let _ = values;
                unreachable!("no Sender without UCX")
            }
        }

        /// Send `value` as the frame value tagged `tag` (unique on this
        /// connection) and return at once; the send runs on its own task,
        /// holding `value` until the receiver fetched it. The frame that names
        /// the tag may go before or after it.
        pub fn post_frame_value(&self, tag: u64, value: impl Into<crate::RegBytes>) {
            #[cfg(feature = "ucx")]
            {
                let value = value.into();
                let ep = self.ep.clone();
                let timeout = (self.timeout)();
                compio::runtime::spawn(async move {
                    let sent = crate::ucx::am::send_frame_value(&ep, tag, value, timeout).await;
                    // A send on a connection a timeout closed (logged there)
                    // is one of its casualties.
                    if let (Err(e), true) = (sent, ep.ptr().is_ok()) {
                        // The receiver waits for this value until the connection goes.
                        tracing::warn!(tag, error = %e, "frame value send failed");
                    }
                })
                .detach();
            }
            #[cfg(not(feature = "ucx"))]
            {
                let _ = (tag, value);
                unreachable!("no Sender without UCX")
            }
        }
    }

    /// A frame's value being received (`start_frame_value`).
    pub struct FrameValue {
        #[cfg(feature = "ucx")]
        inner: crate::ucx::am::FrameValue,
    }

    /// Start receiving a frame's value into `pb`, a pool buffer of the
    /// value's whole length: `segments` are its pieces in order, `(len, tag)`,
    /// where tag 0 is the next piece of `inline` (bytes that came on the
    /// stream) and any other tag a frame value on this connection. Every piece
    /// is registered now, so values started before any is waited for are
    /// received together. Dropped before `wait` ends, a receive under way keeps
    /// the buffer until it ends. UCX only.
    pub fn start_frame_value(
        reader: &crate::ReadHalf,
        segments: &[(usize, u64)],
        inline: &[u8],
        pb: crate::PooledBuf,
    ) -> io::Result<FrameValue> {
        match reader {
            #[cfg(feature = "ucx")]
            crate::ReadHalf::Ucx(r) => {
                Ok(FrameValue { inner: crate::ucx::am::start_value(r.ep(), segments, inline, pb)? })
            }
            crate::ReadHalf::Tcp(_) => {
                let _ = (segments, inline, pb);
                Err(io::Error::new(io::ErrorKind::Unsupported, "frame values need the UCX transport"))
            }
        }
    }

    /// `start_frame_value` into one pool buffer per piece (charged to `u` when
    /// there is room), for a value too large for one: `wait` gives the parts
    /// in order. UCX only.
    pub fn start_frame_value_parts(
        reader: &crate::ReadHalf,
        segments: &[(usize, u64)],
        inline: &[u8],
        u: crate::PoolUse,
    ) -> io::Result<FrameValueParts> {
        match reader {
            #[cfg(feature = "ucx")]
            crate::ReadHalf::Ucx(r) => {
                Ok(FrameValueParts { inner: crate::ucx::am::start_value_parts(r.ep(), segments, inline, u)? })
            }
            crate::ReadHalf::Tcp(_) => {
                let _ = (segments, inline, u);
                Err(io::Error::new(io::ErrorKind::Unsupported, "frame values need the UCX transport"))
            }
        }
    }

    /// A frame's value being received in parts (`start_frame_value_parts`).
    pub struct FrameValueParts {
        #[cfg(feature = "ucx")]
        inner: crate::ucx::am::FrameValueParts,
    }

    impl FrameValueParts {
        /// The value's parts, in order, once every piece is in.
        pub async fn wait(self) -> io::Result<Vec<crate::RegBytes>> {
            #[cfg(feature = "ucx")]
            return self.inner.wait().await;
            #[cfg(not(feature = "ucx"))]
            unreachable!("no FrameValueParts without UCX")
        }
    }

    /// Give up a frame's value that was never started (no buffer for it): its
    /// senders complete, a piece already here is released, a later one dropped.
    pub fn abandon_frame_value(reader: &crate::ReadHalf, segments: &[(usize, u64)]) {
        match reader {
            #[cfg(feature = "ucx")]
            crate::ReadHalf::Ucx(r) => crate::ucx::am::abandon_value(r.ep(), segments),
            crate::ReadHalf::Tcp(_) => {
                let _ = segments;
            }
        }
    }

    impl FrameValue {
        /// The whole value, once every piece is in.
        pub async fn wait(self) -> io::Result<crate::PooledBuf> {
            #[cfg(feature = "ucx")]
            return self.inner.wait().await;
            #[cfg(not(feature = "ucx"))]
            unreachable!("no FrameValue without UCX")
        }
    }

    /// `start_frame_value` into an unbudgeted pool buffer, then `wait`.
    pub async fn receive_frame_value(
        reader: &crate::ReadHalf,
        segments: &[(usize, u64)],
        inline: &[u8],
    ) -> io::Result<crate::PooledBuf> {
        let pb = crate::regpool_acquire(segments.iter().map(|s| s.0).sum());
        start_frame_value(reader, segments, inline, pb)?.wait().await
    }
}
pub use tcp::TcpTransport;
#[cfg(feature = "ucx")]
pub use ucx::UcxTransport;
#[cfg(feature = "ucx")]
pub use ucx::{
    am_received_counts as ucx_am_received_counts, check_library as check_ucx_library, orphan_counts as ucx_orphan_counts,
    recv_counts as ucx_recv_counts, stream_sent_no_memh as ucx_stream_sent_no_memh,
    register_memory, RegisteredMem,
};

/// Placeholder when built without the `ucx` feature — never constructed (TCP
/// has no memory registration). Lets `PooledBuf::reg()` compile uniformly
/// across features; it is always `None` on TCP-only builds.
#[cfg(not(feature = "ucx"))]
pub enum RegisteredMem {}

/// No stream send goes to UCX without the `ucx` feature.
#[cfg(not(feature = "ucx"))]
pub fn ucx_stream_sent_no_memh() -> u64 {
    0
}

static GLOBAL: OnceLock<Box<dyn AutumnTransport>> = OnceLock::new();

/// Initialise the process-global transport with an explicit `TransportKind`.
/// Idempotent — the first call wins; subsequent calls are no-ops.
///
/// Panics if `TransportKind::Ucx` is requested but the binary was built
/// without the `ucx` feature; exits 2 if the UCX library fails
/// [`check_ucx_library`].
pub fn init_with(kind: TransportKind) -> &'static dyn AutumnTransport {
    #[cfg(feature = "ucx")]
    if kind == TransportKind::Ucx && GLOBAL.get().is_none() {
        if let Err(e) = ucx::check_library() {
            eprintln!("autumn-transport: {e}");
            std::process::exit(2);
        }
    }
    let _ = GLOBAL.set(match kind {
        TransportKind::Tcp => Box::new(TcpTransport) as Box<dyn AutumnTransport>,
        #[cfg(feature = "ucx")]
        TransportKind::Ucx => Box::new(UcxTransport) as Box<dyn AutumnTransport>,
        #[cfg(not(feature = "ucx"))]
        TransportKind::Ucx => {
            panic!("binary requested --transport ucx but was built without the `ucx` feature")
        }
    });
    let t = &**GLOBAL.get().expect("init_with");
    tracing::info!("autumn-transport: init kind={:?}", t.kind());
    t
}

/// True iff the process-global transport is initialised AND is UCX.
///
/// Two consumer classes:
/// - the regpool, to decide whether registering a fresh slab pays off (a
///   ucx-FEATURE binary running the TCP transport must NOT `ucp_mem_map` —
///   memh is never used on TCP; registering would only initialise a UCX
///   context + pin memlock for nothing);
/// - SDK callers deciding SOURCE-staging trade-offs (autumn-client ValueBuf
///   docs): staging a producer-owned fresh allocation into a pool slab costs
///   one memcpy and only pays off on UCX (stable registered address); on TCP
///   sending the producer's own allocation directly is strictly better.
///
/// Deliberately does NOT lazy-init: an uninitialised transport reads as "not
/// UCX" (data-plane callers always run behind a live connection, which
/// implies the transport is initialised). On non-ucx builds this is
/// constantly `false`.
pub fn runtime_transport_is_ucx() -> bool {
    #[cfg(feature = "ucx")]
    {
        GLOBAL
            .get()
            .map(|t| t.kind() == TransportKind::Ucx)
            .unwrap_or(false)
    }
    #[cfg(not(feature = "ucx"))]
    {
        false
    }
}

/// Read the process-global transport. Panics if `init()` was never called.
///
/// Use this from binaries that call `init()` explicitly at startup so a
/// missing initialisation surfaces as a panic rather than silent fallback.
pub fn current() -> &'static dyn AutumnTransport {
    &**GLOBAL
        .get()
        .expect("autumn_transport::init() must be called once at startup")
}

/// Read the process-global transport, lazily initialising it with TCP if
/// `init_with()` was never called. Use this from library code
/// (`autumn-rpc`, `autumn-stream`, …) so tests and library users don't
/// have to call `init_with()` explicitly.
pub fn current_or_init() -> &'static dyn AutumnTransport {
    if let Some(t) = GLOBAL.get() {
        return &**t;
    }
    init_with(TransportKind::Tcp)
}

/// Format `host` (an IPv4 or IPv6 literal, with or without brackets) and
/// `port` into a parsed `SocketAddr`. Brackets are stripped and re-applied
/// as needed, so `"::1"`, `"[::1]"`, and `"fdbd:dc62:3:302::14"` all work.
pub fn format_listen_addr(host: &str, port: u16) -> io::Result<SocketAddr> {
    let host = host.trim_matches(['[', ']']);
    let s = if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    s.parse()
        .map_err(|e| io::Error::other(format!("parse listen addr {s:?}: {e}")))
}

/// The addresses of `host:port`: an IP literal as written, a name as the system
/// resolver answers it, in its order. Blocks: server address flags are resolved
/// once at startup, so everything after works on IP literals.
pub fn resolve_host_port(addr: &str) -> io::Result<Vec<SocketAddr>> {
    use std::net::ToSocketAddrs;
    let bare = addr
        .trim()
        .trim_start_matches("http://")
        .trim_start_matches("https://");
    let addrs: Vec<SocketAddr> = bare
        .to_socket_addrs()
        .map_err(|e| io::Error::new(e.kind(), format!("resolve {addr:?}: {e}")))?
        .collect();
    if addrs.is_empty() {
        return Err(io::Error::other(format!("{addr:?} resolves to no address")));
    }
    Ok(addrs)
}

/// A comma-separated `host:port` list with each name replaced by every address
/// it has, duplicates dropped: what a `--manager` or `--etcd` list dials, in
/// order.
pub fn resolve_host_port_list(list: &str) -> io::Result<Vec<SocketAddr>> {
    let mut out = Vec::new();
    for item in list.split(',').filter(|s| !s.trim().is_empty()) {
        for sa in resolve_host_port(item)? {
            if !out.contains(&sa) {
                out.push(sa);
            }
        }
    }
    Ok(out)
}

/// A listen host as an IP: a literal as written (brackets optional), a name's
/// first address.
pub fn resolve_host(host: &str) -> io::Result<std::net::IpAddr> {
    let bare = host.trim().trim_matches(['[', ']']);
    if let Ok(ip) = bare.parse() {
        return Ok(ip);
    }
    Ok(resolve_host_port(&format!("{bare}:0"))?[0].ip())
}

/// The one address an advertised `host:port` stands for: of the listen
/// address's family when the name has one (`localhost` answers `::1` first on
/// most hosts, which a server listening on `0.0.0.0` does not serve), else
/// its first.
pub fn resolve_advertise(addr: &str, listen: std::net::IpAddr) -> io::Result<SocketAddr> {
    let addrs = resolve_host_port(addr)?;
    Ok(addrs
        .iter()
        .copied()
        .find(|a| a.is_ipv4() == listen.is_ipv4())
        .unwrap_or(addrs[0]))
}

/// Deployment preflight: log a warning when a non-wildcard listen address is
/// on a netdev without a RoCE GID table and `kind == Ucx`. Always returns
/// `Ok(())` — UCX may still fall back to TCP/shm at runtime; the caller
/// decides whether to abort. No-op under TCP.
///
/// Call this after `init_with()` (passing `current().kind()`) in server binaries
/// so operators see a clear diagnostic when binding on a non-RDMA interface.
pub fn check_listen_addr(addr: SocketAddr, kind: TransportKind) -> io::Result<()> {
    if kind != TransportKind::Ucx {
        return Ok(());
    }
    let ip = addr.ip();
    // Wildcards (0.0.0.0, [::]) are acceptable — UCX binds all interfaces.
    if ip.is_unspecified() {
        return Ok(());
    }
    let dev = match find_netdev_owning_ip(&ip) {
        Ok(d) => d,
        Err(e) => {
            tracing::warn!(
                "autumn-transport: UCX listen on {ip}: not found on any local netdev ({e}); \
                 UCX may fall back to TCP/shm"
            );
            return Ok(());
        }
    };
    let gid_dir = format!("/sys/class/net/{dev}/device/infiniband");
    if std::path::Path::new(&gid_dir).exists() {
        tracing::info!("autumn-transport: UCX listen on {ip} via {dev} (RoCE-attached)");
    } else {
        let candidates = roce_candidates();
        tracing::warn!(
            ?candidates,
            "autumn-transport: UCX listen on {ip} (netdev {dev}) has no RoCE GID table; \
             UCX will likely fall back to TCP/shm. \
             Run scripts/check_roce.sh --listen-candidates to see valid bind IPs."
        );
    }
    Ok(())
}

/// All `(netdev name, IP)` pairs on this host, via one getifaddrs walk.
/// (`/sys/class/net/<dev>` doesn't carry IP info; getifaddrs via libc is
/// simpler than parsing /proc/net/{fib_trie,if_inet6} and we already pull
/// libc.) Cold path — deployment diagnostics only.
fn all_ifaddrs() -> io::Result<Vec<(String, std::net::IpAddr)>> {
    let mut out = Vec::new();
    unsafe {
        let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
        if libc::getifaddrs(&mut head) != 0 {
            return Err(io::Error::last_os_error());
        }
        let mut cur = head;
        while !cur.is_null() {
            let ifa = &*cur;
            if !ifa.ifa_addr.is_null() {
                let ip = match (*ifa.ifa_addr).sa_family as i32 {
                    libc::AF_INET => {
                        let sa = ifa.ifa_addr as *const libc::sockaddr_in;
                        let raw = u32::from_be((*sa).sin_addr.s_addr);
                        Some(std::net::IpAddr::V4(std::net::Ipv4Addr::from(raw)))
                    }
                    libc::AF_INET6 => {
                        let sa = ifa.ifa_addr as *const libc::sockaddr_in6;
                        Some(std::net::IpAddr::V6(std::net::Ipv6Addr::from(
                            (*sa).sin6_addr.s6_addr,
                        )))
                    }
                    _ => None,
                };
                if let Some(ip) = ip {
                    let name = std::ffi::CStr::from_ptr(ifa.ifa_name)
                        .to_string_lossy()
                        .into_owned();
                    out.push((name, ip));
                }
            }
            cur = ifa.ifa_next;
        }
        libc::freeifaddrs(head);
    }
    Ok(out)
}

fn find_netdev_owning_ip(ip: &std::net::IpAddr) -> io::Result<String> {
    all_ifaddrs()?
        .into_iter()
        .find(|(_, a)| a == ip)
        .map(|(name, _)| name)
        .ok_or_else(|| io::Error::other(format!("ip {ip} not found on any local netdev")))
}

fn roce_candidates() -> Vec<(String, std::net::IpAddr)> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir("/sys/class/net") else {
        return out;
    };
    for entry in entries.flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let ib = format!("/sys/class/net/{name}/device/infiniband");
        if !std::path::Path::new(&ib).exists() {
            continue;
        }
        // Collect non-link-local IPs on this netdev via getifaddrs.
        let ips = netdev_ips(&name);
        for ip in ips {
            if !ip.is_loopback() && !is_link_local(&ip) {
                out.push((name.clone(), ip));
            }
        }
    }
    out
}

fn netdev_ips(target_dev: &str) -> Vec<std::net::IpAddr> {
    all_ifaddrs()
        .map(|addrs| {
            addrs
                .into_iter()
                .filter(|(name, _)| name == target_dev)
                .map(|(_, ip)| ip)
                .collect()
        })
        .unwrap_or_default()
}

fn is_link_local(ip: &std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => v4.is_link_local(),
        std::net::IpAddr::V6(v6) => (v6.octets()[0] == 0xfe) && (v6.octets()[1] & 0xc0 == 0x80),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
    Tcp,
    Ucx,
}

impl From<autumn_params::Transport> for TransportKind {
    fn from(t: autumn_params::Transport) -> Self {
        match t {
            autumn_params::Transport::Tcp => TransportKind::Tcp,
            autumn_params::Transport::Ucx => TransportKind::Ucx,
        }
    }
}

#[async_trait::async_trait(?Send)]
pub trait AutumnTransport: Send + Sync + 'static {
    async fn connect(&self, addr: SocketAddr) -> io::Result<Conn>;
    async fn bind(&self, addr: SocketAddr) -> io::Result<Listener>;
    fn kind(&self) -> TransportKind;
}

pub enum Conn {
    Tcp(compio::net::TcpStream),
    #[cfg(feature = "ucx")]
    Ucx(crate::ucx::endpoint::UcxConn),
}

pub enum Listener {
    Tcp(compio::net::TcpListener),
    #[cfg(feature = "ucx")]
    Ucx(crate::ucx::listener::UcxListener),
}

pub enum ReadHalf {
    Tcp(compio::net::TcpStream),
    #[cfg(feature = "ucx")]
    Ucx(crate::ucx::endpoint::UcxReadHalf),
}

pub enum WriteHalf {
    Tcp(compio::net::TcpStream),
    #[cfg(feature = "ucx")]
    Ucx(crate::ucx::endpoint::UcxWriteHalf),
}

// ---- Conn API ----

impl Conn {
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Conn::Tcp(s) => s.peer_addr(),
            #[cfg(feature = "ucx")]
            Conn::Ucx(c) => c.peer_addr(),
        }
    }

    pub fn into_split(self) -> (ReadHalf, WriteHalf) {
        match self {
            Conn::Tcp(s) => {
                let (r, w) = s.into_split();
                (ReadHalf::Tcp(r), WriteHalf::Tcp(w))
            }
            #[cfg(feature = "ucx")]
            Conn::Ucx(c) => {
                let (r, w) = c.into_split();
                (ReadHalf::Ucx(r), WriteHalf::Ucx(w))
            }
        }
    }

    /// `Some(_)` only for the `Tcp` variant — call sites that need TCP-only
    /// socket tuning (`SO_RCVBUF`, `TCP_NODELAY`) gate on this.
    pub fn as_tcp(&self) -> Option<&compio::net::TcpStream> {
        match self {
            Conn::Tcp(s) => Some(s),
            #[cfg(feature = "ucx")]
            Conn::Ucx(_) => None,
        }
    }
}

impl compio::io::AsyncRead for Conn {
    async fn read<B: compio::buf::IoBufMut>(&mut self, buf: B) -> compio::BufResult<usize, B> {
        match self {
            Conn::Tcp(s) => s.read(buf).await,
            #[cfg(feature = "ucx")]
            Conn::Ucx(c) => c.read(buf).await,
        }
    }
}

impl compio::io::AsyncWrite for Conn {
    async fn write<B: compio::buf::IoBuf>(&mut self, buf: B) -> compio::BufResult<usize, B> {
        match self {
            Conn::Tcp(s) => s.write(buf).await,
            #[cfg(feature = "ucx")]
            Conn::Ucx(c) => c.write(buf).await,
        }
    }
    /// Forward to the inner type's `write_vectored` so the TcpStream's
    /// native sendmsg-with-N-iovecs path is reachable. The default trait
    /// impl loops calling `write` per buffer (= N syscalls), which costs
    /// ~2× write throughput on the rpc client's 2-iov header+payload path.
    async fn write_vectored<T: compio::buf::IoVectoredBuf>(
        &mut self,
        buf: T,
    ) -> compio::BufResult<usize, T> {
        match self {
            Conn::Tcp(s) => s.write_vectored(buf).await,
            #[cfg(feature = "ucx")]
            Conn::Ucx(c) => c.write_vectored(buf).await,
        }
    }
    async fn flush(&mut self) -> io::Result<()> {
        match self {
            Conn::Tcp(s) => s.flush().await,
            #[cfg(feature = "ucx")]
            Conn::Ucx(c) => c.flush().await,
        }
    }
    async fn shutdown(&mut self) -> io::Result<()> {
        match self {
            Conn::Tcp(s) => s.shutdown().await,
            #[cfg(feature = "ucx")]
            Conn::Ucx(c) => c.shutdown().await,
        }
    }
}

// ---- Listener API ----

impl Listener {
    pub async fn accept(&mut self) -> io::Result<(Conn, SocketAddr)> {
        match self {
            Listener::Tcp(l) => {
                let (s, peer) = l.accept().await?;
                Ok((Conn::Tcp(s), peer))
            }
            #[cfg(feature = "ucx")]
            Listener::Ucx(l) => {
                let (c, peer) = l.accept().await?;
                Ok((Conn::Ucx(c), peer))
            }
        }
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Listener::Tcp(l) => l.local_addr(),
            #[cfg(feature = "ucx")]
            Listener::Ucx(l) => l.local_addr(),
        }
    }
}

// ---- Half APIs ----

impl ReadHalf {
    /// True for the UCX variant. The autumn-rpc read_loop uses this to choose
    /// the recv-into-registered-buffer path (UCX) vs owned-read/decode+memcpy
    /// (TCP) for `call_into_pooled`.
    pub fn is_ucx(&self) -> bool {
        #[cfg(feature = "ucx")]
        {
            matches!(self, ReadHalf::Ucx(_))
        }
        #[cfg(not(feature = "ucx"))]
        {
            false
        }
    }
}

impl compio::io::AsyncRead for ReadHalf {
    async fn read<B: compio::buf::IoBufMut>(&mut self, buf: B) -> compio::BufResult<usize, B> {
        match self {
            ReadHalf::Tcp(r) => r.read(buf).await,
            #[cfg(feature = "ucx")]
            ReadHalf::Ucx(r) => r.read(buf).await,
        }
    }
}

impl ReadHalf {
    /// UCX recv into `pb`'s writable region from `filled` on, one Stream
    /// unpack into the slab (a registered slab names its memh). Single recv
    /// (may be partial); the caller loops for read_exact semantics. The buffer
    /// is passed by value because a dropped recv cannot be cancelled: the
    /// transport then keeps the buffer until UCX is done and returns it to its
    /// pool (see `ucx/endpoint.rs`). TCP errors — the autumn-rpc read_loop
    /// handles TCP bulk recvs via `read_exact_into_pooled` / the normal
    /// decode + memcpy path, never this seam. Defined for all builds so
    /// autumn-rpc compiles uniformly; on TCP-only builds it always errors.
    pub async fn recv_pooled(&mut self, pb: PooledBuf, filled: usize) -> compio::BufResult<usize, PooledBuf> {
        match self {
            #[cfg(feature = "ucx")]
            ReadHalf::Ucx(r) => r.recv_pooled(pb, filled).await,
            ReadHalf::Tcp(_) => {
                let _ = filled;
                compio::BufResult(
                    Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "recv_pooled is UCX-only; TCP uses read_exact_into_pooled / decode+memcpy",
                    )),
                    pb,
                )
            }
        }
    }

    /// TCP recv the remaining `[filled..target]` bytes of a value
    /// straight into a `PooledBuf` via compio owned reads, eliminating the
    /// FrameDecoder accumulation copy (only the unavoidable kernel→userspace
    /// copy remains). The counterpart to UCX's `recv_pooled` on the recv-side
    /// zero-copy paths (PS←EN read = `call_into_pooled`, PS←client write =
    /// `drain_bulk_writes`). Reads exactly `target - filled` bytes; returns the
    /// filled buffer.
    ///
    /// Cancel-safe: the caller (a read_loop / ps-conn task) OWNS `pb` across the
    /// await, and compio retains the owned buffer until the in-flight read CQE
    /// lands even if the task is dropped — so `pb` returns to the pool on cancel,
    /// never a freed buffer the kernel is still writing into. This is the same
    /// rule as the UCX recv path, just via compio's owned-buffer semantics
    /// instead of UCX's orphan list.
    ///
    /// UCX errors (callers gate on `!is_ucx()` and use `recv_pooled` there).
    pub async fn read_exact_into_pooled(
        &mut self,
        pb: crate::PooledBuf,
        filled: usize,
        target: usize,
    ) -> io::Result<crate::PooledBuf> {
        debug_assert!(filled <= target && target <= pb.cap());
        if self.is_ucx() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "read_exact_into_pooled is TCP-only; UCX uses recv_pooled",
            ));
        }
        if filled >= target {
            return Ok(pb);
        }
        use compio::buf::{IntoInner, IoBuf};
        use compio::io::AsyncReadExt;
        // `read_exact` fills the slice's `buf_capacity()` (= target - filled)
        // bytes, writing into the underlying pool memory at `[filled..target]`.
        let slice = pb.slice(filled..target);
        let compio::BufResult(r, slice) = self.read_exact(slice).await;
        r?;
        Ok(slice.into_inner())
    }

    /// UCX: wait for queued stream data and hand each chunk to `f` (see
    /// `UcxReadHalf::recv_data_with`); nothing stays posted if the call is
    /// dropped. TCP errors.
    pub async fn recv_data_with(&mut self, f: impl FnMut(&[u8])) -> io::Result<usize> {
        match self {
            #[cfg(feature = "ucx")]
            ReadHalf::Ucx(r) => r.recv_data_with(f).await,
            ReadHalf::Tcp(_) => {
                let _ = f;
                Err(io::Error::new(io::ErrorKind::Unsupported, "recv_data_with is UCX-only"))
            }
        }
    }

    /// `read_exact_into_pooled` into caller memory. Same cancel rule: `dest`
    /// travels by value, so a dropped read keeps it until its completion lands.
    /// TCP only.
    pub async fn read_exact_into_dest(
        &mut self,
        dest: RecvDest,
        filled: usize,
        target: usize,
    ) -> compio::BufResult<(), RecvDest> {
        debug_assert!(filled <= target && target <= dest.cap());
        if self.is_ucx() {
            let e = io::Error::new(io::ErrorKind::Unsupported, "read_exact_into_dest is TCP-only");
            return compio::BufResult(Err(e), dest);
        }
        if filled >= target {
            return compio::BufResult(Ok(()), dest);
        }
        use compio::buf::{IntoInner, IoBuf, SetLen};
        use compio::io::AsyncReadExt;
        let mut dest = dest;
        // `slice` starts within what is initialized: the first `filled` bytes are.
        unsafe { dest.set_len(filled) };
        let compio::BufResult(r, slice) = self.read_exact(dest.slice(filled..target)).await;
        compio::BufResult(r.map(|_| ()), slice.into_inner())
    }
}

impl WriteHalf {
    /// A sender of tagged AM values on this connection, each send given
    /// `timeout()` to be taken; `None` on TCP.
    pub fn am_sender(&self, timeout: fn() -> std::time::Duration) -> Option<am::Sender> {
        match self {
            #[cfg(feature = "ucx")]
            Self::Ucx(w) => Some(am::Sender { ep: w.ep().clone(), timeout }),
            Self::Tcp(_) => {
                let _ = timeout;
                None
            }
        }
    }

    /// Close the connection now, while other handles to it (AM sends) are
    /// still alive: on UCX every operation on it completes as cancelled and
    /// gives its memory back. On TCP dropping the halves closes it, and this
    /// only says so. `true` when this call closed it: a value's send and a
    /// reply's write can both time out on one frozen peer, and only the one
    /// that closed the connection reports it.
    pub fn close_now(&self) -> bool {
        match self {
            #[cfg(feature = "ucx")]
            Self::Ucx(w) => w.ep().close_now(),
            Self::Tcp(_) => true,
        }
    }

    /// The transport UCX runs each lane of this connection on; `None` on TCP.
    pub fn ucx_transports(&self) -> Option<io::Result<Vec<String>>> {
        match self {
            #[cfg(feature = "ucx")]
            Self::Ucx(w) => Some(w.ep().transports()),
            Self::Tcp(_) => None,
        }
    }

    /// Send owned iovecs and await the kernel's buffer-release notification.
    /// The caller must limit the iovec count and serialize complete frames.
    /// UCX sends as `write_vectored_all` does: staged through the pool.
    pub async fn write_vectored_all_zerocopy(&mut self, bufs: Vec<bytes::Bytes>) -> io::Result<()> {
        match self {
            Self::Tcp(writer) => zerocopy::write_all(writer, bufs).await,
            #[cfg(feature = "ucx")]
            Self::Ucx(writer) => {
                use compio::io::AsyncWriteExt;
                writer.write_vectored_all(bufs).await.0
            }
        }
    }
}

impl compio::io::AsyncWrite for WriteHalf {
    async fn write<B: compio::buf::IoBuf>(&mut self, buf: B) -> compio::BufResult<usize, B> {
        match self {
            WriteHalf::Tcp(w) => w.write(buf).await,
            #[cfg(feature = "ucx")]
            WriteHalf::Ucx(w) => w.write(buf).await,
        }
    }
    /// Same as `Conn::write_vectored` — forward to inner; default trait impl
    /// loops + ~2× syscalls.
    async fn write_vectored<T: compio::buf::IoVectoredBuf>(
        &mut self,
        buf: T,
    ) -> compio::BufResult<usize, T> {
        match self {
            WriteHalf::Tcp(w) => w.write_vectored(buf).await,
            #[cfg(feature = "ucx")]
            WriteHalf::Ucx(w) => w.write_vectored(buf).await,
        }
    }
    async fn flush(&mut self) -> io::Result<()> {
        match self {
            WriteHalf::Tcp(w) => w.flush().await,
            #[cfg(feature = "ucx")]
            WriteHalf::Ucx(w) => w.flush().await,
        }
    }
    async fn shutdown(&mut self) -> io::Result<()> {
        match self {
            WriteHalf::Tcp(w) => w.shutdown().await,
            #[cfg(feature = "ucx")]
            WriteHalf::Ucx(w) => w.shutdown().await,
        }
    }
}
