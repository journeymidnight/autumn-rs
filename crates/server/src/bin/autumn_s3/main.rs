//! `autumn-s3` — an unauthenticated S3-compatible gateway over autumn's `fs/`
//! tree.
//!
//! It started read-only, for inference engines that have no loader plugin
//! seam but ship a `runai_streamer` load format that speaks S3. It now also
//! writes, so a stock S3 client — LanceDB's `object_store` among them — can
//! create and update data on autumn: PutObject (with `If-None-Match: *` and
//! `If-Match`), CopyObject, DeleteObject, DeleteObjects and multipart uploads,
//! plus conditional GET/HEAD.
//!
//! Deliberately NOT implemented: versioning, ACLs, virtual-host addressing,
//! SigV4 verification, object metadata (`Content-Type`, `x-amz-meta-*`),
//! UploadPartCopy, ListParts and ListMultipartUploads. Requests are served
//! whatever their `Authorization` header says — including none. Clients still
//! need dummy credentials set, because the AWS SDK's credential chain runs
//! before the request is ever sent.
//!
//! Everything goes through `autumn-fs`, the same layer the fuse mount and the
//! `autumn.Fs` binding use, so lane striping, EN-direct reads, authz, leases
//! and the file format all apply unchanged, and an object written here is a
//! file there. This is an adapter over the partition layer, not a second data
//! plane.

mod listing;
mod objects;
mod s3;
mod write;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::rc::Rc;

use anyhow::{bail, Context, Result};
use axum::body::{Body, Bytes};
use axum::extract::{Path, Query};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use autumn_fs::state::{FsState, Reclaim};
use futures::channel::mpsc;
use futures::StreamExt;
use send_wrapper::SendWrapper;

use autumn_params::s3::S3Params;
use autumn_params::{Positional, Section};
use objects::{ForGet, Fs, OpenError};
use s3::{CondOutcome, RangeSpec, ReadConditions, S3Error};

/// Body chunk for a streamed GET. Matches the fs layer's max extent, so each
/// chunk is one extent read rather than a straddle.
const CHUNK: u64 = 8 << 20;

/// S3's default and maximum page size.
const DEFAULT_MAX_KEYS: usize = 1000;

/// Gateway tunables (`autumn_params::s3`).
fn params() -> &'static S3Params {
    static PARAMS: std::sync::LazyLock<S3Params> = std::sync::LazyLock::new(S3Params::default);
    &PARAMS
}

const USAGE: &str = "usage: autumn-s3 --manager <host:port> [options]";

/// `GET /` — the buckets are the `fs/` root's subdirectories.
async fn list_buckets(fs: &Fs) -> Response {
    match objects::list_buckets(fs).await {
        Ok(b) => xml(s3::list_buckets_xml(&b)),
        Err(e) => S3Error::internal(e.to_string(), "/").into_response(),
    }
}

/// `HEAD /{bucket}` — the existence probe used by S3 clients.
async fn head_bucket(fs: &Fs, bucket: String) -> Response {
    match objects::bucket_exists(fs, &bucket).await {
        Ok(true) => StatusCode::OK.into_response(),
        Ok(false) => S3Error::no_such_bucket(bucket).into_response(),
        Err(e) => S3Error::internal(e.to_string(), bucket).into_response(),
    }
}

/// `GET /{bucket}` — `ListObjectsV2`. `list-type=1` (the legacy listing) is
/// answered with the same body; the fields v2 adds are additive and no client
/// we serve asks for v1.
async fn list_objects(fs: &Fs, bucket: String, q: HashMap<String, String>) -> Response {
    // Every other bucket GET (`?location`, `?versioning`, `?uploads`, a v1
    // `?marker` listing) is refused rather than answered with a listing.
    const LIST_V2: [&str; 8] =
        ["list-type", "prefix", "delimiter", "encoding-type", "max-keys", "continuation-token", "start-after", "fetch-owner"];
    if let Some(k) = q.keys().find(|k| !LIST_V2.contains(&k.as_str())) {
        return S3Error::not_implemented(&format!("bucket GET with '{k}'")).into_response();
    }
    if q.get("list-type").is_some_and(|t| t != "2") {
        return S3Error::not_implemented("ListObjects v1").into_response();
    }
    let prefix = q.get("prefix").map(String::as_str).unwrap_or("");
    let delimiter = q.get("delimiter").map(String::as_str).filter(|d| !d.is_empty());
    let url_encoded = q.get("encoding-type").map(String::as_str) == Some("url");
    let max_keys = q
        .get("max-keys")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(DEFAULT_MAX_KEYS)
        .min(DEFAULT_MAX_KEYS);
    // The continuation token IS the last key of the previous page, so paging
    // needs no server-side cursor state.
    let after = q
        .get("continuation-token")
        .or_else(|| q.get("start-after"))
        .map(String::as_str);

    match objects::list_objects(fs, &bucket, prefix, delimiter, after, max_keys).await {
        Ok(None) => S3Error::no_such_bucket(bucket).into_response(),
        Ok(Some(l)) => xml(s3::list_objects_xml(
            &bucket,
            prefix,
            delimiter,
            max_keys,
            url_encoded,
            &l.rows,
            &l.common_prefixes,
            l.next_token.as_deref(),
        )),
        Err(e) => S3Error::internal(e.to_string(), bucket).into_response(),
    }
}

fn read_conditions(h: &HeaderMap) -> ReadConditions {
    let get = |n: &str| h.get(n).and_then(|v| v.to_str().ok());
    ReadConditions {
        if_match: get("if-match").map(Into::into),
        if_none_match: get("if-none-match").map(Into::into),
        if_modified_since: get("if-modified-since").and_then(s3::parse_http_date),
        if_unmodified_since: get("if-unmodified-since").and_then(s3::parse_http_date),
    }
}

/// The validators every object response carries, including a 304.
fn validators(etag: &str, mtime_secs: i64) -> [(header::HeaderName, String); 2] {
    [(header::ETAG, format!("\"{etag}\"")), (header::LAST_MODIFIED, s3::http_date(mtime_secs))]
}

/// 304 and 412 for a conditional read, `None` to serve it.
fn conditional(h: &HeaderMap, stat: &objects::Stat, resource: &str) -> Option<Response> {
    match s3::evaluate_read(&read_conditions(h), &stat.etag, stat.mtime_secs) {
        CondOutcome::Proceed => None,
        CondOutcome::NotModified => {
            Some((StatusCode::NOT_MODIFIED, validators(&stat.etag, stat.mtime_secs)).into_response())
        }
        CondOutcome::PreconditionFailed => Some(S3Error::precondition_failed(resource).into_response()),
    }
}

/// `HEAD /{bucket}/{key}`.
async fn head_object(fs: &Fs, bucket: String, key: String, headers: HeaderMap) -> Response {
    let resource = format!("{bucket}/{key}");
    match objects::stat(fs, &bucket, &key).await {
        Ok(None) => S3Error::no_such_key(resource).into_response(),
        Err(e) => S3Error::internal(e.to_string(), resource).into_response(),
        Ok(Some(s)) => {
            if let Some(r) = conditional(&headers, &s, &resource) {
                return r;
            }
            let [etag, lm] = validators(&s.etag, s.mtime_secs);
            (
                StatusCode::OK,
                [
                    (header::CONTENT_LENGTH, s.size.to_string()),
                    (header::CONTENT_TYPE, "application/octet-stream".into()),
                    (header::ACCEPT_RANGES, "bytes".into()),
                    etag,
                    lm,
                ],
            )
                .into_response()
        }
    }
}

/// `GET /{bucket}/{key}`, with or without a `Range`.
async fn get_object(fs: &Fs, bucket: String, key: String, headers: HeaderMap) -> Response {
    let resource = format!("{bucket}/{key}");
    // An inline object is read whole in one get. Any other is pinned before
    // its metadata is read, so the headers and every byte of the body are one
    // version, and no other client can change or reclaim it until the body is
    // done (or the client goes away).
    let opened = match objects::open_for_get(fs, &bucket, &key).await {
        Ok(Some(o)) => o,
        Ok(None) => return S3Error::no_such_key(resource).into_response(),
        Err(OpenError::Busy(m)) => {
            return S3Error::slow_down(format!("the object is being changed: {m}"), resource).into_response()
        }
        Err(OpenError::Other(e)) => return S3Error::internal(e.to_string(), resource).into_response(),
    };
    let stat = match &opened {
        ForGet::Inline { stat, .. } => stat,
        ForGet::Pinned(o) => &o.stat,
    };
    if let Some(r) = conditional(&headers, stat, &resource) {
        return r;
    }

    let raw_range = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let (status, start, len) = match s3::parse_range(raw_range, stat.size) {
        RangeSpec::Whole => (StatusCode::OK, 0, stat.size),
        RangeSpec::Partial { start, end } => {
            (StatusCode::PARTIAL_CONTENT, start, end - start + 1)
        }
        RangeSpec::Unsatisfiable => {
            let (err, size) = S3Error::range_not_satisfiable(resource, stat.size);
            let mut resp = err.into_response();
            resp.headers_mut().insert(
                header::CONTENT_RANGE,
                format!("bytes */{size}").parse().expect("ascii"),
            );
            return resp;
        }
    };

    let [etag, lm] = validators(&stat.etag, stat.mtime_secs);
    let mut fields = vec![
        (header::CONTENT_LENGTH, len.to_string()),
        (header::CONTENT_TYPE, "application/octet-stream".to_string()),
        (header::ACCEPT_RANGES, "bytes".to_string()),
        etag,
        lm,
    ];
    if status == StatusCode::PARTIAL_CONTENT {
        fields.push((
            header::CONTENT_RANGE,
            format!("bytes {}-{}/{}", start, start + len - 1, stat.size),
        ));
    }
    let mut resp_headers = HeaderMap::new();
    for (name, v) in fields {
        // Every value here is generated ASCII; a parse failure would mean a
        // filename leaked into a header, which none of these carry.
        if let Ok(hv) = v.parse() {
            resp_headers.insert(name, hv);
        }
    }

    let ino = stat.ino;
    let pin = match opened {
        ForGet::Inline { data, .. } => {
            let body = Bytes::from(data).slice(start as usize..(start + len) as usize);
            return (status, resp_headers, Body::from(body)).into_response();
        }
        ForGet::Pinned(o) => o.pin,
    };
    // Stream rather than buffer: a `Range` from the streamer is chunk-sized,
    // but a plain `aws s3 cp` of a shard is gigabytes. The pin travels with
    // the stream and is dropped with it — at the end of the body, or when
    // the client disconnects.
    let fs = fs.clone();
    let stream = futures::stream::unfold(
        (fs, ino, start, len, pin),
        |(fs, ino, off, remaining, pin)| async move {
            if remaining == 0 {
                return None;
            }
            if !pin.alive() {
                return Some((
                    Err(std::io::Error::other("lost the pin on the object mid-read")),
                    (fs, ino, off, 0, pin),
                ));
            }
            // Chunks end on CHUNK boundaries of the object, so after an
            // unaligned Range start each one is a whole extent of a striped
            // file, which `run_read` sends without a copy.
            let want = remaining.min(CHUNK - off % CHUNK) as u32;
            let read = async {
                let plan = objects::plan_read(&fs, ino, off, want).await?;
                objects::run_read(plan).await
            };
            match read.await {
                // A short read before the expected end means the file changed
                // under us; stop rather than pad the body with zeros.
                Ok(buf) if buf.is_empty() => None,
                Ok(buf) => {
                    let n = buf.len() as u64;
                    let left = remaining - n.min(remaining);
                    // The last chunk: prove the pin, which covers every
                    // chunk read under it. Unproved, they may hold another
                    // version — a reclaimed extent reads back as zeros — so
                    // the body stops short of its declared length.
                    if left == 0 {
                        if let Err(why) = pin.held_throughout().await {
                            let e = std::io::Error::other(format!("the pin on the object was not held for its read: {why}"));
                            return Some((Err(e), (fs, ino, off, 0, pin)));
                        }
                    }
                    Some((Ok::<Bytes, std::io::Error>(buf), (fs, ino, off + n, left, pin)))
                }
                Err(e) => Some((
                    Err(std::io::Error::other(e.to_string())),
                    (fs, ino, off, 0, pin),
                )),
            }
        },
    );

    // compio runs this whole server on one thread, so the `!Send` `Rc` inside
    // the stream never crosses threads (the dashboard/gallery idiom).
    (status, resp_headers, Body::from_stream(SendWrapper::new(stream))).into_response()
}

fn xml(body: String) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        body,
    )
        .into_response()
}

/// One SO_REUSEPORT listener. Every worker binds the same address; the kernel
/// spreads incoming connections across them, so N accept threads share the load
/// without a hand-off (passing an accepted socket between io_uring runtimes is
/// not free, and would put the contention back on one thread).
fn reuseport_listener(addr: SocketAddr) -> Result<std::net::TcpListener> {
    let domain = if addr.is_ipv6() {
        socket2::Domain::IPV6
    } else {
        socket2::Domain::IPV4
    };
    let sock = socket2::Socket::new(domain, socket2::Type::STREAM, Some(socket2::Protocol::TCP))?;
    sock.set_reuse_address(true)?;
    // The point of the exercise: without this the second worker's bind fails.
    sock.set_reuse_port(true)?;
    sock.bind(&addr.into())?;
    sock.listen(1024)?;
    Ok(sock.into())
}

/// Accepts with TCP_NODELAY. Without it a small response waits for the
/// client's delayed ACK: every 4 KiB GET took 40 ms.
struct NoDelay(compio::net::TcpListener);

impl cyper_axum::Listener for NoDelay {
    type Io = compio::net::TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let (stream, peer) = cyper_axum::Listener::accept(&mut self.0).await;
        if let Err(e) = stream.set_nodelay(true) {
            tracing::warn!(%peer, error = %e, "set_nodelay failed");
        }
        (stream, peer)
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

/// A bare `FsState` under the daemon identity `host`.
async fn new_state(host: String, credential: Option<(String, Vec<u8>)>) -> Result<FsState> {
    match credential {
        Some((who, secret)) => FsState::new_with_host_credential(&params().manager.get(), host, &who, secret).await,
        None => FsState::new_with_host(&params().manager.get(), host).await,
    }
}

/// This process's `FsState`, under the daemon identity `host`.
async fn connect_state(host: String, credential: Option<(String, Vec<u8>)>) -> Result<FsState> {
    let mut state = new_state(host, credential).await?;
    state.direct_read = params().direct_read.get();
    // Renews every lease this state holds: the publishing session (which
    // lapses after 30 s without it, and a sweeper would then recover the
    // session and fence out its writes) and the GET pins.
    autumn_fs::lease_tasks::spawn_lease_background_tasks(&state, None);
    Ok(state)
}

/// Serve on one thread: its own compio runtime, its own `FsState` (so workers
/// share no lock), its own listener. Data reclamation goes to `reclaims`.
fn serve_worker(
    idx: usize,
    credential: Option<(String, Vec<u8>)>,
    addr: SocketAddr,
    reclaims: mpsc::UnboundedSender<Reclaim>,
) -> Result<()> {
    let rt = compio::runtime::Runtime::new().context("compio runtime")?;
    rt.block_on(async move {
        // A distinct lease holder per worker: the partitions key their lease
        // registries on it, and two workers sharing one would look like a
        // single client reconnecting.
        let mut state = connect_state(format!("{}-{idx}", params().host.get()), credential).await?;
        state.reclaim_later = Some(Box::new(move |r| {
            if reclaims.unbounded_send(r).is_err() {
                tracing::warn!(?r, "the reclaimer is gone; the next sweep reclaims this");
            }
        }));
        let fs: Fs = Rc::new(objects::Shared::new(state));

        let listener = compio::net::TcpListener::from_std(reuseport_listener(addr)?)?;
        cyper_axum::serve(NoDelay(listener), router(fs)).await?;
        Ok::<_, anyhow::Error>(())
    })
}

/// The reclaimer, on a thread of its own so deleting data never holds a
/// serving worker's state lock:
/// - what the workers hand over (`FsState::reclaim_later`): files a delete or
///   an overwrite left unreachable, and aborted or completed multipart
///   uploads, reclaimed as soon as they arrive. The worker has already made
///   each durable (a tombstone, a terminal upload record), so a hand-off
///   that is lost — a crash — is picked up by a sweep;
/// - every `--sweep-interval-secs` (0: never), the sweeps: publishing
///   sessions whose owner died (another gateway, or this one before a
///   restart) are taken over, fenced, and their operations finished or
///   undone; terminal multipart uploads, unlinked files whose data another
///   client was still holding, and segmented files' dropped objects are
///   reclaimed once nobody holds them.
///
/// It is its own client, so a GET a worker is streaming (its pin) stops the
/// reclaim of that file the way any other client's would; that is also why a
/// worker releases its own leases on a file before handing it over. Every
/// step is idempotent and safe to run in several gateways at once.
fn reclaim_worker(
    credential: Option<(String, Vec<u8>)>,
    mut reclaims: mpsc::UnboundedReceiver<Reclaim>,
) -> Result<()> {
    let rt = compio::runtime::Runtime::new().context("compio runtime")?;
    rt.block_on(async move {
        let mut st = connect_state(format!("{}-sweep", params().host.get()), credential).await?;
        let secs = params().sweep_interval_secs.get();
        let every = (secs > 0).then(|| std::time::Duration::from_secs(secs));
        let mut next_sweep = every.map(|d| std::time::Instant::now() + d);
        // Until every worker has exited.
        let mut open = true;
        loop {
            // A due sweep goes first, so a steady stream of hand-offs cannot
            // put it off.
            if next_sweep.is_some_and(|at| std::time::Instant::now() >= at) {
                sweep(&mut st).await;
                next_sweep = every.map(|d| std::time::Instant::now() + d);
                continue;
            }
            let handed = match (open, next_sweep) {
                (true, None) => reclaims.next().await,
                (true, Some(at)) => {
                    let wait = std::pin::pin!(compio::time::sleep(at.saturating_duration_since(std::time::Instant::now())));
                    match futures::future::select(reclaims.next(), wait).await {
                        futures::future::Either::Left((r, _)) => r,
                        futures::future::Either::Right(_) => continue,
                    }
                }
                (false, Some(at)) => {
                    compio::time::sleep(at.saturating_duration_since(std::time::Instant::now())).await;
                    continue;
                }
                (false, None) => return Ok(()),
            };
            let Some(first) = handed else {
                open = false;
                continue;
            };
            // Everything already queued, once each.
            let mut batch = vec![first];
            let mut seen = std::collections::HashSet::from([first]);
            while let Ok(r) = reclaims.try_recv() {
                if seen.insert(r) {
                    batch.push(r);
                }
            }
            for r in batch {
                reclaim(&mut st, r).await;
            }
        }
    })
}

async fn sweep(st: &mut FsState) {
    match autumn_fs::publish::recover_dead_sessions(st).await {
        Ok(0) => {}
        Ok(n) => tracing::info!(sessions = n, "recovered dead publishing sessions"),
        Err(e) => tracing::warn!(error = %e, "session recovery sweep failed"),
    }
    match autumn_fs::multipart::sweep_uploads(st).await {
        Ok(0) => {}
        Ok(n) => tracing::info!(uploads = n, "reclaimed finished multipart uploads"),
        Err(e) => tracing::warn!(error = %e, "multipart upload sweep failed"),
    }
    match autumn_fs::extent::sweep_unlink_tombstones(st).await {
        Ok(0) => {}
        Ok(n) => tracing::info!(inodes = n, "reclaimed unlinked files"),
        Err(e) => tracing::warn!(error = %e, "unlink tombstone sweep failed"),
    }
    match autumn_fs::segment::sweep_garbage(st).await {
        Ok(0) => {}
        Ok(n) => tracing::info!(files = n, "reclaimed segment garbage"),
        Err(e) => tracing::warn!(error = %e, "segment garbage sweep failed"),
    }
}

/// Reclaim one hand-off. A file still held by another client (a GET on
/// another worker or gateway, a mount) keeps its tombstone for the sweep.
async fn reclaim(st: &mut FsState, r: Reclaim) {
    match r {
        Reclaim::Inode(ino) => match autumn_fs::extent::reclaim_unreachable(st, ino).await {
            Ok(true) => {}
            Ok(false) => tracing::debug!(ino, "an unlinked file is still held elsewhere; the sweep reclaims it"),
            Err(e) => tracing::warn!(ino, error = %e, "reclaiming an unlinked file failed; the sweep retries"),
        },
        Reclaim::Upload(id) => {
            let r = match autumn_fs::publish::session_lease(st).await {
                Ok(lease) => autumn_fs::multipart::cleanup(st, id, lease).await.map(|_| ()),
                Err(e) => Err(e),
            };
            if let Err(e) = r {
                tracing::warn!(upload = id, error = %e, "multipart cleanup failed; the sweep retries");
            }
        }
    }
}

/// Wrap a handler future for axum. compio runs each worker on one thread, so
/// the `!Send` `Rc`s inside never cross threads (the dashboard idiom).
fn local<F: std::future::Future<Output = Response>>(f: F) -> SendWrapper<F> {
    SendWrapper::new(f)
}

type Q = Query<HashMap<String, String>>;

fn router(fs: Fs) -> Router {
    let f = SendWrapper::new(fs.clone());
    let buckets_route = get(move || {
        let f = f.clone();
        local(async move { list_buckets(&f).await })
    });

    let (f, g, p) = (SendWrapper::new(fs.clone()), SendWrapper::new(fs.clone()), SendWrapper::new(fs.clone()));
    let bucket_route = get(move |Path(b): Path<String>, Query(q): Q| {
        let f = f.clone();
        local(async move { list_objects(&f, b, q).await })
    })
    .head(move |Path(b): Path<String>| {
        let g = g.clone();
        local(async move { head_bucket(&g, b).await })
    })
    // `POST /{bucket}?delete` is DeleteObjects; nothing else posts to a bucket.
    .post(move |Path(b): Path<String>, Query(q): Q, headers: HeaderMap, body: Body| {
        let p = p.clone();
        local(async move {
            if q.contains_key("delete") {
                write::delete_objects(&p, b, headers, body).await
            } else {
                S3Error::not_implemented("this bucket operation").into_response()
            }
        })
    });

    let (f, g, u, p, d) = (
        SendWrapper::new(fs.clone()),
        SendWrapper::new(fs.clone()),
        SendWrapper::new(fs.clone()),
        SendWrapper::new(fs.clone()),
        SendWrapper::new(fs),
    );
    let object_route = get(move |Path((b, k)): Path<(String, String)>, headers: HeaderMap| {
        let f = f.clone();
        local(async move { get_object(&f, b, k, headers).await })
    })
    .head(move |Path((b, k)): Path<(String, String)>, headers: HeaderMap| {
        let g = g.clone();
        local(async move { head_object(&g, b, k, headers).await })
    })
    // PutObject / CopyObject, or UploadPart when the query names an upload.
    .put(move |Path((b, k)): Path<(String, String)>, Query(q): Q, headers: HeaderMap, body: Body| {
        let u = u.clone();
        local(async move {
            if q.contains_key("uploadId") {
                write::upload_part(&u, b, k, q, headers, body).await
            } else {
                write::put_object(&u, b, k, headers, body).await
            }
        })
    })
    // CreateMultipartUpload (`?uploads`) and CompleteMultipartUpload (`?uploadId`).
    .post(move |Path((b, k)): Path<(String, String)>, Query(q): Q, headers: HeaderMap, body: Body| {
        let p = p.clone();
        local(async move {
            if q.contains_key("uploads") {
                write::create_multipart(&p, b, k).await
            } else if q.contains_key("uploadId") {
                write::complete_multipart(&p, b, k, q, headers, body).await
            } else {
                S3Error::not_implemented("this object operation").into_response()
            }
        })
    })
    // DeleteObject, or AbortMultipartUpload with `?uploadId`.
    .delete(move |Path((b, k)): Path<(String, String)>, Query(q): Q, headers: HeaderMap| {
        let d = d.clone();
        local(async move {
            if q.contains_key("uploadId") {
                write::abort_multipart(&d, b, k, q).await
            } else {
                write::delete_object(&d, b, k, headers).await
            }
        })
    });

    // Everything else answers with a parseable S3 <Error> rather than axum's
    // bare 405, so a client gets "NotImplemented" instead of an empty body it
    // cannot decode.
    Router::new()
        .route("/", buckets_route)
        // minio-go (warp, mc) addresses a bucket as `/{bucket}/`.
        .route("/{bucket}/", bucket_route.clone())
        .route("/{bucket}", bucket_route)
        .route("/{bucket}/{*key}", object_route)
        .fallback(|| async { S3Error::not_implemented("this operation").into_response() })
        .method_not_allowed_fallback(|| async { S3Error::not_implemented("this method").into_response() })
        // The gateway checks no signature, so a page on another site must not
        // change anything through the operator's browser: a browser adds
        // `Origin` to a cross-site form post (which needs no preflight), and
        // no S3 client sends one.
        .layer(axum::middleware::from_fn(|req: axum::extract::Request, next: axum::middleware::Next| async move {
            let reads = req.method() == axum::http::Method::GET || req.method() == axum::http::Method::HEAD;
            if !reads && req.headers().contains_key(axum::http::header::ORIGIN) {
                return S3Error::access_denied("a request from a browser page may not change objects").into_response();
            }
            next.run(req).await
        }))
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    autumn_params::parse_or_exit(
        USAGE,
        &[params() as &dyn Section, autumn_fs::params(), autumn_client::params()],
        Positional::Refuse,
    );
    let p = params();
    let workers = match params().workers.get() {
        0 => std::thread::available_parallelism().map(|n| n.get().min(8)).unwrap_or(1),
        n => n,
    };
    if !autumn_transport::set_regpool_cap_bytes(autumn_client::params().ucx_regpool_cap_bytes.get()) {
        tracing::warn!("regpool cap already set (ignored — first-call-wins)");
    }

    // Read the credential up front so a bad path fails at startup rather than
    // as a mid-stream PermissionDenied. The principal travels in the file.
    let credential: Option<(String, Vec<u8>)> = match &p.credential_file.get() {
        Some(path) => {
            let (principal, secret) = autumn_client::read_credential_file(path)?;
            if principal.is_empty() {
                bail!(
                    "--credential-file {}: missing principal name (expected '<principal>\\n<hex>')",
                    path.display()
                );
            }
            Some((principal, secret))
        }
        None => None,
    };

    let (listen, port) = (p.listen.get(), p.port.get());
    let addr: SocketAddr = format!("{listen}:{port}")
        .parse()
        .with_context(|| format!("--listen/--port: {listen}:{port}"))?;

    tracing::info!(
        manager = %p.manager.get(),
        authz = p.credential_file.get().is_some(),
        direct_read = p.direct_read.get(),
        workers,
        sweep_interval_secs = params().sweep_interval_secs.get(),
        "autumn-s3 (unauthenticated) on http://{addr}"
    );

    // Check the fs schema stamp (a fresh tree: stamp it) and the root once,
    // before any worker serves, as every other fs client does at start.
    compio::runtime::Runtime::new().context("compio runtime")?.block_on(async {
        let mut st = new_state(format!("{}-init", p.host.get()), credential.clone()).await?;
        autumn_fs::meta::ensure_root(&mut st).await
    })?;

    let (reclaim_tx, reclaim_rx) = mpsc::unbounded();
    let (exit_tx, exit_rx) = std::sync::mpsc::channel();
    for idx in 0..workers {
        let cred = credential.clone();
        let tx = reclaim_tx.clone();
        spawn_role(format!("autumn-s3-{idx}"), exit_tx.clone(), move || serve_worker(idx, cred, addr, tx))?;
    }
    drop(reclaim_tx);
    {
        let cred = credential.clone();
        spawn_role("autumn-s3-sweep".into(), exit_tx.clone(), move || reclaim_worker(cred, reclaim_rx))?;
    }
    // No thread returns while the gateway is healthy: a worker only on error,
    // the reclaimer only once every worker is gone. The first to stop ends the
    // process rather than let it serve on fewer threads than asked for, or —
    // the reclaimer — keep deleting names while nothing reclaims their data.
    let (name, r) = exit_rx.recv().context("every gateway thread vanished")?;
    match r {
        Ok(()) => bail!("{name} stopped"),
        Err(e) => Err(e.context(format!("{name} stopped"))),
    }
}

/// Run `f` on a thread named `name`; its result, or a panic, is reported on
/// `exited`.
fn spawn_role(
    name: String,
    exited: std::sync::mpsc::Sender<(String, Result<()>)>,
    f: impl FnOnce() -> Result<()> + Send + 'static,
) -> Result<()> {
    /// Reports a panic: `Drop` runs while the thread unwinds.
    struct Report(Option<(String, std::sync::mpsc::Sender<(String, Result<()>)>)>);
    impl Drop for Report {
        fn drop(&mut self) {
            if let Some((name, tx)) = self.0.take() {
                // Fails only when `main` has already stopped listening.
                tx.send((name, Err(anyhow::anyhow!("panicked")))).ok();
            }
        }
    }
    std::thread::Builder::new().name(name.clone()).spawn(move || {
        let mut report = Report(Some((name, exited)));
        let r = f();
        if let Some((name, tx)) = report.0.take() {
            tx.send((name, r)).ok();
        }
    })?;
    Ok(())
}
