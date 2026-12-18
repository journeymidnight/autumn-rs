//! Per-process connection pool for extent nodes (single-threaded compio).
//!
//! One `Rc<RpcClient>` per SocketAddr. Since autumn-rpc's `RpcClient`
//! handles concurrent `call`/`call_vectored` via an internal
//! `Mutex<WriteHalf>` (byte-level frame serialization) plus a background
//! reader that dispatches responses by `req_id`, multiple tasks can
//! drive appends against the same addr simultaneously — true TCP
//! multiplex, not one-caller-at-a-time.
//!
//! Historical note: before R3, this pool used a take/put `RefCell<Option<RpcConn>>`
//! pattern with an embedded sequential `RpcConn` struct. That prevented
//! multiplex even though autumn-rpc supports it at the wire level. R3
//! replaces the custom sequential conn with `Rc<RpcClient>` (shared).

use std::cell::RefCell;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use autumn_rpc::client::RpcClient;
use bytes::Bytes;


pub struct ConnPool {
    role: autumn_rpc::version_hello::Role,
    /// Capability token presented (`CLIENT_AUTH`) on every connection this pool
    /// opens. The SDK's direct-read pool carries one when it holds a
    /// credential: an EN of a cluster that runs authz refuses direct reads on a
    /// connection without it. `None` = present nothing.
    auth_token: RefCell<Option<Bytes>>,
    /// Bumped with every `auth_token` change, so a connection whose CLIENT_AUTH
    /// raced one is used once and not pooled.
    auth_gen: std::cell::Cell<u64>,
    clients: RefCell<HashMap<SocketAddr, Rc<RpcClient>>>,
}

/// A pipelined response receiver that PINS its connection.
///
/// The pipelined senders below hand back a receiver and keep nothing else, so
/// the pool map held the only `Rc<RpcClient>`. Dropping the last one now closes
/// the connection (autumn-rpc `RpcClient`'s task handles are its teardown), and
/// eviction is a thing OTHER tasks do: one worker's replica timeout evicts the
/// address another worker is mid-append on. Without this pin, that append's
/// frame would be abandoned mid-`writev` and its caller would see a closed
/// connection — an append that was about to succeed, failed by an unrelated
/// caller's error. Holding the `Rc` here scopes the connection to the work
/// outstanding on it rather than to the pool entry: an evicted connection goes
/// away once its last in-flight response has landed or timed out (every caller
/// bounds its own wait), and no new caller can reach it through the pool.
///
/// `#[must_use]` because the inner `oneshot::Receiver` carries it and a newtype
/// does not inherit it: a receiver nobody awaits is a request nobody reads.
#[must_use = "a response receiver does nothing unless you .await it"]
pub struct PinnedRecv {
    rx: futures::channel::oneshot::Receiver<autumn_rpc::Frame>,
    /// Kept alive for exactly as long as the response is outstanding.
    _conn: Rc<RpcClient>,
}

/// A value reply received by `ConnPool::call_into_owned`.
pub struct OwnedResp {
    pub code: u8,
    /// The reply ctrl after its code.
    pub ctrl: Bytes,
    pub value: Bytes,
}

impl std::future::Future for PinnedRecv {
    type Output = Result<autumn_rpc::Frame, futures::channel::oneshot::Canceled>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.rx).poll(cx)
    }
}

impl ConnPool {
    pub fn new() -> Self {
        Self::with_role(autumn_rpc::version_hello::Role::Peer)
    }

    pub fn with_role(role: autumn_rpc::version_hello::Role) -> Self {
        Self {
            role,
            auth_token: RefCell::new(None),
            auth_gen: std::cell::Cell::new(0),
            clients: RefCell::new(HashMap::new()),
        }
    }

    /// An empty pool with this one's role and the token it holds now: the same
    /// peers over connections of their own.
    pub fn separate(&self) -> Self {
        let pool = Self::with_role(self.role);
        *pool.auth_token.borrow_mut() = self.auth_token.borrow().clone();
        pool
    }

    /// Sets the token new connections present. A change drops every pooled
    /// connection, since each was bound to the old token; in-flight calls
    /// keep theirs until they finish.
    pub fn set_auth_token(&self, token: Option<Bytes>) {
        if *self.auth_token.borrow() == token {
            return;
        }
        *self.auth_token.borrow_mut() = token;
        self.auth_gen.set(self.auth_gen.get().wrapping_add(1));
        self.clients.borrow_mut().clear();
    }

    async fn client_auth(client: &RpcClient, token: Bytes) -> Result<()> {
        use autumn_rpc::partition_rpc::{
            rkyv_decode, rkyv_encode, ClientAuthReq, ClientAuthResp, MSG_CLIENT_AUTH,
        };
        let req = rkyv_encode(&ClientAuthReq {
            token: token.to_vec(),
        });
        let resp = client
            .call_timeout(MSG_CLIENT_AUTH, req, autumn_rpc::version_hello::TIMEOUT)
            .await?;
        let resp: ClientAuthResp = rkyv_decode(&resp).map_err(|e| anyhow!("{e}"))?;
        if resp.code != autumn_rpc::StatusCode::Ok as u8 {
            // Typed, so a caller can tell a refused credential
            // (`PermissionDenied`) from a node not ready to judge it yet.
            return Err(autumn_rpc::RpcError::status(
                autumn_rpc::StatusCode::from_u8(resp.code),
                resp.message,
            )
            .into());
        }
        Ok(())
    }

    /// Get or open an RpcClient for `addr`. Uses the existing pool entry
    /// if present and not closed; otherwise connects and stashes.
    /// Connection is shared across concurrent callers.
    ///
    /// a cached entry whose `read_loop`/`writer_task` has exited
    /// (i.e. the peer died) is poisoned — `client.is_closed()` returns
    /// true. Returning it would cause new submits to fail fast (good)
    /// but lock us out of any reconnect attempt. Evict and reconnect
    /// instead so peer recovery surfaces as a fresh successful client
    /// and a still-dead peer surfaces as `ECONNREFUSED` immediately.
    async fn get_client(&self, addr: SocketAddr) -> Result<Rc<RpcClient>> {
        if let Some(client) = self.clients.borrow().get(&addr).cloned() {
            if !client.is_closed() {
                return Ok(client);
            }
        }
        // Evict any closed entry under a fresh borrow so the upcoming
        // `connect.await` doesn't hold the RefCell across a yield.
        self.clients.borrow_mut().remove(&addr);
        // (1A): the connect is bounded so a blackholed peer (SYN dropped)
        // can't hang `get_client` — and therefore any PS/EN background loop
        // that reaches it (region_sync `open_partition` → `commit_length`, EN
        // reconcile, recovery fanout) — indefinitely. The bound is the one
        // `connect_as` already applies to connect + VERSION_HELLO + PEER_AUTH
        // (`version_hello::TIMEOUT`, 5 s). A second timer here with the same
        // length raced it and made the error's shape a coin toss, which is
        // what classifiers read. On failure the entry is not cached, so the
        // next call retries a fresh connect.
        let gen = self.auth_gen.get();
        let token = self.auth_token.borrow().clone();
        let client = RpcClient::connect_as(addr, self.role, None)
            .await
            .map_err(|e| anyhow::Error::new(e).context(format!("connect {addr}")))?;
        if let Some(token) = token {
            // Not a "connect" failure: the address is fine, the credential is not.
            Self::client_auth(&client, token)
                .await
                .with_context(|| format!("CLIENT_AUTH to {addr}"))?;
        }
        // The token changed while this connection was being set up (including
        // from none to one): serve this call, but do not pool a connection
        // bound to the old one.
        if self.auth_gen.get() != gen {
            return Ok(client);
        }
        self.clients.borrow_mut().insert(addr, client.clone());
        Ok(client)
    }

    /// Evict the pooled client for `addr` (next `get_client` reconnects).
    fn evict(&self, addr: SocketAddr) {
        self.clients.borrow_mut().remove(&addr);
    }

    /// Send an RPC and await the response. Only transport failures and local
    /// timeouts evict; a peer status error leaves the connection reusable.
    pub async fn call(&self, addr: &str, msg_type: u8, payload: Bytes) -> Result<Bytes> {
        let sock = parse_addr(addr)?;
        let client = self.get_client(sock).await?;
        match client.call(msg_type, payload).await {
            Ok(bytes) => Ok(bytes),
            Err(e) => {
                if e.is_connection_error() {
                    self.evict(sock);
                }
                Err(anyhow::Error::new(e))
            }
        }
    }

    /// Send an RPC with a timeout. Same error-eviction contract as `call`.
    pub async fn call_timeout(
        &self,
        addr: &str,
        msg_type: u8,
        payload: Bytes,
        timeout: Duration,
    ) -> Result<Bytes> {
        let sock = parse_addr(addr)?;
        // The connect is bounded by `get_client` on its own, outside
        // `timeout`: a connect failure must surface as one ("connect ..."), so
        // a read can tell a stale node address from a slow reply.
        let client = self.get_client(sock).await?;
        match client.call_timeout(msg_type, payload, timeout).await {
            Ok(bytes) => Ok(bytes),
            Err(e) => {
                if e.is_connection_error() {
                    self.evict(sock);
                }
                Err(anyhow::Error::new(e))
            }
        }
    }

    /// `call_timeout` returning the whole reply frame, its ctrl and its value
    /// (received as the decoder receives any frame, outside the pool budgets).
    /// An error frame is the peer's status, as for `call_timeout`.
    pub async fn call_frame_timeout(
        &self,
        addr: &str,
        msg_type: u8,
        payload: Bytes,
        timeout: Duration,
    ) -> Result<autumn_rpc::Frame> {
        let sock = parse_addr(addr)?;
        // Connect outside `timeout`, as in `call_timeout`.
        let client = self.get_client(sock).await?;
        let rx = match client.send_vectored(msg_type, vec![payload]).await {
            Ok(rx) => rx,
            Err(e) => {
                if e.is_connection_error() {
                    self.evict(sock);
                }
                return Err(anyhow::Error::new(e));
            }
        };
        let frame = match compio::time::timeout(timeout, rx).await {
            Ok(Ok(frame)) => frame,
            Ok(Err(_)) => {
                self.evict(sock);
                return Err(anyhow::Error::new(autumn_rpc::RpcError::ConnectionClosed));
            }
            Err(_) => {
                self.evict(sock);
                return Err(anyhow::Error::new(autumn_rpc::RpcError::Timeout(timeout)));
            }
        };
        if frame.is_error() {
            let (code, message) = autumn_rpc::RpcError::decode_status(&frame.payload);
            return Err(anyhow::Error::new(autumn_rpc::RpcError::status(code, message)));
        }
        Ok(frame)
    }

    /// send an RPC and recv the value response into a read_loop-owned
    /// `PooledBuf` (cancel-safe — see RpcClient::call_into_pooled). Wraps the
    /// timeout here; on expiry the inner future drops and the read_loop reclaims
    /// the buffer (no leak). Returns a `BulkResp` (buffer + code + message).
    pub async fn call_into_pooled(
        &self,
        addr: &str,
        msg_type: u8,
        payload: Bytes,
        timeout: Duration,
    ) -> Result<autumn_rpc::client::BulkResp> {
        let sock = parse_addr(addr)?;
        // Connect outside `timeout`, as in `call_timeout`.
        let client = self.get_client(sock).await?;
        let fut = client.call_into_pooled(msg_type, payload);
        match compio::time::timeout(timeout, fut).await {
            Ok(Ok(r)) => Ok(r),
            Ok(Err(e)) => {
                if e.is_connection_error() {
                    self.evict(sock);
                }
                Err(anyhow::Error::new(e))
            }
            Err(_) => {
                self.evict(sock);
                Err(anyhow!("call_into_pooled timed out after {:?}", timeout))
            }
        }
    }

    /// `call_into_pooled` that receives a value of up to `len` bytes into an
    /// allocation of the RECEIVE's own, which the caller is handed: the
    /// transport's receive copy lands there (a small TCP reply decoded with
    /// its frame is copied in once) and nothing is copied out of a pool
    /// buffer. For TCP only: on UCX that memory is unregistered.
    pub async fn call_into_owned(
        &self,
        addr: &str,
        msg_type: u8,
        payload: Bytes,
        len: usize,
        timeout: Duration,
    ) -> Result<OwnedResp> {
        let sock = parse_addr(addr)?;
        // Connect outside `timeout`, as in `call_timeout`.
        let client = self.get_client(sock).await?;
        match client.call_into_owned(msg_type, payload, len, Some(timeout)).await {
            Ok(r) => Ok(OwnedResp { code: r.code, ctrl: r.ctrl, value: Bytes::from(r.value) }),
            Err(e) => {
                if e.is_connection_error() {
                    self.evict(sock);
                }
                Err(anyhow::Error::new(e))
            }
        }
    }

    /// `call_into_pooled` that receives the value into memory the CALLER owns
    /// and keeps (`RpcClient::call_into_dest`).
    ///
    /// # Safety
    /// `dest`'s memory must stay valid and untouched by anyone else until the
    /// returned future completes, and that future must run to completion: a
    /// caller that drops it leaves a read loop that may still write there.
    /// Where a caller cannot promise both, `call_into_owned` is the safe form.
    pub async unsafe fn call_into_dest(
        &self,
        addr: &str,
        msg_type: u8,
        payload: Bytes,
        dest: autumn_transport::RecvDest,
        released: autumn_transport::Released,
        timeout: Duration,
    ) -> Result<autumn_rpc::client::DestResp> {
        let sock = parse_addr(addr)?;
        // Connect outside `timeout`, as in `call_timeout`.
        let client = match self.get_client(sock).await {
            Ok(c) => c,
            Err(e) => {
                // `Released` resolves from the dest's DROP, and nothing was
                // lent here, so the dest has to go first: awaiting it while
                // this frame still owns the dest never resolves.
                drop(dest);
                released.await;
                return Err(e);
            }
        };
        match client.call_into_dest(msg_type, payload, dest, released, Some(timeout)).await {
            Ok(r) => Ok(r),
            Err(e) => {
                if e.is_connection_error() {
                    self.evict(sock);
                }
                Err(anyhow::Error::new(e))
            }
        }
    }

    /// Send an RPC with payload already split into parts (zero-copy).
    pub async fn call_vectored(
        &self,
        addr: &str,
        msg_type: u8,
        payload_parts: Vec<Bytes>,
    ) -> Result<Bytes> {
        let sock = parse_addr(addr)?;
        let client = self.get_client(sock).await?;
        match client.call_vectored(msg_type, payload_parts).await {
            Ok(bytes) => Ok(bytes),
            Err(e) => {
                if e.is_connection_error() {
                    self.evict(sock);
                }
                Err(anyhow::Error::new(e))
            }
        }
    }

    /// Send a vectored request and return the oneshot receiver for the
    /// response, without awaiting. Enables R3 pipelining: StreamClient
    /// fires 3 `send_vectored` calls under a short mutex, then awaits
    /// all 3 receivers concurrently outside the mutex.
    pub async fn send_vectored(
        &self,
        addr: &str,
        msg_type: u8,
        payload_parts: Vec<Bytes>,
    ) -> Result<PinnedRecv> {
        let sock = parse_addr(addr)?;
        let client = self.get_client(sock).await?;
        match client.send_vectored(msg_type, payload_parts).await {
            Ok(rx) => Ok(PinnedRecv {
                rx,
                _conn: client.clone(),
            }),
            Err(e) => {
                // matches `call`/`call_timeout` semantics — evict
                // on submit-time error so the next call retries with a
                // fresh client. `client.is_closed()` is `true` whenever
                // the reader/writer task has exited, regardless of which
                // path triggered the error.
                if client.is_closed() {
                    self.evict(sock);
                }
                Err(anyhow!("{}", e))
            }
        }
    }

    pub fn is_healthy(&self, addr: &str) -> bool {
        let Ok(sock) = parse_addr(addr) else {
            return false;
        };
        self.clients.borrow().contains_key(&sock)
    }

    /// `send_prepared`, then wait for the reply's payload.
    pub async fn call_prepared(
        &self,
        addr: &str,
        msg_type: u8,
        payload: &autumn_rpc::frame::PreparedPayload,
    ) -> Result<Bytes> {
        let frame = self.send_prepared(addr, msg_type, payload).await?.await.map_err(|_| anyhow!("connection closed"))?;
        if frame.is_error() {
            let (code, message) = autumn_rpc::RpcError::decode_status(&frame.payload);
            return Err(autumn_rpc::RpcError::status(code, message).into());
        }
        Ok(frame.payload)
    }

    /// `call_prepared` bounded by `timeout`; a timeout evicts the connection,
    /// as in `call_frame_timeout`.
    pub async fn call_prepared_timeout(
        &self,
        addr: &str,
        msg_type: u8,
        payload: &autumn_rpc::frame::PreparedPayload,
        timeout: Duration,
    ) -> Result<Bytes> {
        let rx = self.send_prepared(addr, msg_type, payload).await?;
        let frame = match compio::time::timeout(timeout, rx).await {
            Ok(Ok(frame)) => frame,
            Ok(Err(_)) => {
                self.evict(parse_addr(addr)?);
                return Err(anyhow::Error::new(autumn_rpc::RpcError::ConnectionClosed));
            }
            Err(_) => {
                self.evict(parse_addr(addr)?);
                return Err(anyhow::Error::new(autumn_rpc::RpcError::Timeout(timeout)));
            }
        };
        if frame.is_error() {
            let (code, message) = autumn_rpc::RpcError::decode_status(&frame.payload);
            return Err(autumn_rpc::RpcError::status(code, message).into());
        }
        Ok(frame.payload)
    }

    pub async fn send_prepared(
        &self,
        addr: &str,
        msg_type: u8,
        payload: &autumn_rpc::frame::PreparedPayload,
    ) -> Result<PinnedRecv> {
        let sock = parse_addr(addr)?;
        let client = self.get_client(sock).await?;
        match client.send_prepared(msg_type, payload).await {
            Ok(rx) => Ok(PinnedRecv {
                rx,
                _conn: client.clone(),
            }),
            Err(e) => {
                if client.is_closed() {
                    self.evict(sock);
                }
                Err(anyhow!("{e}"))
            }
        }
    }
}

impl Default for ConnPool {
    fn default() -> Self {
        Self::new()
    }
}

/// route `extent_id` to the correct shard port.
///
/// If `shard_ports` is empty, returns `address` unchanged (legacy mode).
/// Otherwise replaces the port in `address` with
/// `shard_ports[autumn_rpc::shard_for_extent(extent_id, K)]` (the canonical
/// hashed map; was `extent_id % K`) and returns the
/// resulting `host:port` string.
pub fn shard_addr_for_extent(address: &str, shard_ports: &[u16], extent_id: u64) -> String {
    if shard_ports.is_empty() {
        return address.to_string();
    }
    let k = shard_ports.len();
    // canonical hashed extent→shard map (was `extent_id % k`,
    // which aliased bootstrap's contiguous ids onto shard 0). MUST match the EN
    // `owns_extent` + manager `shard_addr_for_extent`.
    let port = shard_ports[autumn_rpc::shard_for_extent(extent_id, k as u32) as usize];
    // Replace port while preserving host. Address may be of the form
    // "host:port" or "[ipv6]:port". Split at the last ':' before the port.
    let addr_trimmed = address
        .trim_start_matches("http://")
        .trim_start_matches("https://");
    if let Some(colon) = addr_trimmed.rfind(':') {
        format!("{}:{}", &addr_trimmed[..colon], port)
    } else {
        format!("{address}:{port}")
    }
}

/// Parse a "host:port" address into a SocketAddr.
pub fn parse_addr(addr: &str) -> Result<SocketAddr> {
    let stripped = addr
        .trim_start_matches("http://")
        .trim_start_matches("https://");
    stripped
        .parse::<SocketAddr>()
        .map_err(|e| anyhow!("invalid address {:?}: {}", addr, e))
}

/// Normalize an address string by stripping any http:// prefix.
pub fn normalize_endpoint(addr: &str) -> String {
    addr.trim_start_matches("http://")
        .trim_start_matches("https://")
        .to_string()
}

#[cfg(test)]
#[path = "connection_tests.rs"]
mod connection_tests;
