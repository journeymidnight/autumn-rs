// ── Batch engine: EventBatchClient and BatchClient ──────────────────────────
//
// The async `Client` pays per-op asyncio + GIL overhead: each get/put is a
// Python future resolved via `call_soon_threadsafe`. For a 128-page batch
// that's 128 GIL-serialized round-trips → ~480 MB/s ceiling.
//
// The batch engine removes that: ONE PyO3 call extracts all N (key, dest-ptr,
// len) under the GIL and hands the batch to one worker thread — its own compio
// runtime, ClusterClient and UCX worker — which receives values straight into
// the caller's pages. No per-op Python, no asyncio.
//
// `EventBatchClient` is the engine itself: `submit_batch_*` returns an id at
// once; a finished batch is announced on an eventfd (`drain_completions`
// collects it, the shape of LMCache's native connectors) and to `wait(id)`,
// which blocks with the GIL released. `BatchClient` is submit + wait, kept for
// callers written against it.

use std::collections::HashMap;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::mpsc as smpsc;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use autumn_client::{ClusterClient, WriteOptions};
use futures::channel::mpsc::{unbounded, UnboundedSender};
use futures::StreamExt;
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;

use super::{write_opts, Region, IS_UCX};

#[derive(Clone, Copy, PartialEq, Eq)]
enum BatchOp {
    Get,
    Put,
    /// Existence only; items carry no buffer.
    Head,
    /// Items carry no buffer; a key already gone counts as deleted.
    Delete,
}

/// One page of work. `ptr`/`len` address a caller page kept alive by the
/// PyBuffer its batch holds until the result is taken.
pub(crate) struct WorkItem {
    pub(crate) key: Vec<u8>,
    pub(crate) ptr: usize,
    pub(crate) len: usize,
    /// A put's memory-tier eviction rank (`WriteOptions::evict_rank`).
    pub(crate) rank: u32,
}
// SAFETY: `ptr` is a raw address into a Python buffer pinned by its batch's
// PyBuffer until the result is taken, which is only after the worker finished
// the batch; only the worker dereferences it.
unsafe impl Send for WorkItem {}

struct BatchJob {
    id: u64,
    op: BatchOp,
    items: Vec<WorkItem>,
    /// Relative TTL in seconds for a `Put` batch; `0` = no expiry.
    ttl_secs: u64,
    /// Pages inside it are sent (`Put`) and received (`Get`) with its registration.
    region: Option<Arc<autumn_transport::Region>>,
}

/// One bool per key, or why the batch did not run.
type BatchResult = Result<Vec<bool>, String>;

enum BatchState {
    Running,
    Done(BatchResult),
}

struct Batch {
    state: BatchState,
    /// The caller's buffers, pinned until the result is taken; dropped only
    /// with the GIL held. Held, never read.
    _pinned: Vec<PyBuffer<u8>>,
}

struct Table {
    next_id: u64,
    batches: HashMap<u64, Batch>,
    closed: bool,
}

/// Submitted batches, shared by the Python object and its worker thread.
struct Completions {
    table: Mutex<Table>,
    /// Wakes `wait` and `close` when a batch finishes or is taken.
    cv: Condvar,
    /// Readable while finished batches wait for `drain_completions`.
    efd: OwnedFd,
}

impl Completions {
    fn lock(&self) -> MutexGuard<'_, Table> {
        // No code panics while holding the lock; a poisoned table is still consistent.
        self.table.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn finish(&self, id: u64, res: BatchResult) {
        if let Some(b) = self.lock().batches.get_mut(&id) {
            b.state = BatchState::Done(res);
        }
        self.cv.notify_all();
        let one: u64 = 1;
        // SAFETY: an 8-byte write from a live u64 to our own eventfd.
        let n = unsafe { libc::write(self.efd.as_raw_fd(), &one as *const u64 as *const libc::c_void, 8) };
        if n != 8 {
            eprintln!("autumn batch: eventfd write failed: {}", std::io::Error::last_os_error());
        }
    }
}

/// The worker and its completion table, behind both Python classes.
struct BatchCore {
    job_tx: UnboundedSender<BatchJob>,
    done: Arc<Completions>,
    /// Captured from the process transport at construction. True ⟹
    /// zero-copy data path (writes always; reads above BULK_MIN_BYTES).
    is_ucx: bool,
    /// Opt-in EN direct-read for the Get path (`get_many_direct_raw`).
    /// Topology-dependent (client must reach EN data ports), default OFF.
    direct: bool,
}

/// A worker's ClusterClient, bound to the credential when there is one and
/// checked against its scope at once (a mis-scoped credential fails here,
/// not at the first op).
async fn connect_worker_client(
    endpoint: &str,
    scope: &str,
    cred: Option<(String, Vec<u8>)>,
) -> Result<ClusterClient, String> {
    let c = ClusterClient::connect(endpoint, scope).await.map_err(|e| e.to_string())?;
    if let Some((p, cred)) = cred {
        c.set_principal_credential(p, cred);
        c.validate_credential_scope().await.map_err(|e| format!("credential scope invalid: {e}"))?;
    }
    Ok(c)
}

async fn run_job(
    client: &ClusterClient,
    op: BatchOp,
    items: Vec<WorkItem>,
    ttl_secs: u64,
    region: Option<Arc<autumn_transport::Region>>,
    direct: bool,
) -> Vec<bool> {
    match op {
        BatchOp::Get => {
            // The SDK's batch reads decide bulk vs batched and the concurrency.
            // `direct` (EventBatchClient(direct=True)) sends the ≥ 64 KiB
            // whole-value gets STRAIGHT to an EN (`get_many_direct_raw`),
            // bypassing the PS on the data path — a cross-host throughput win
            // for kvcache / fsspec large-tensor serving. TOPOLOGY-DEPENDENT
            // (the client host must reach EN data ports), so it's an explicit
            // opt-in, default OFF; each item falls back to the PS proxy on any
            // direct-read failure. Small values route through the PS regardless.
            // Values are received straight into the pages. SAFETY: each
            // `it.ptr/len` addresses a page its batch keeps pinned until the
            // result is taken, after this job returns.
            let ritems: Vec<autumn_client::RawGetItem> = items
                .iter()
                .map(|it| autumn_client::RawGetItem { key: &it.key, ptr: it.ptr as *mut u8, len: it.len })
                .collect();
            let results = if direct {
                // A value read from an extent node lands in its page over UCX
                // (in place inside `region`).
                unsafe { client.get_many_direct_raw(&ritems, region.as_ref()).await }
            } else {
                unsafe { client.get_many_into_raw(&ritems, region.as_ref()).await }
            };
            // Success = the value was found AND its length matches the page size
            // the caller reserved.
            results
                .iter()
                .zip(items.iter())
                .map(|(r, it)| matches!(r, Ok(Some(n)) if *n == it.len))
                .collect()
        }
        BatchOp::Put => put_lent(client, &items, ttl_secs, region.as_ref()).await,
        BatchOp::Head => {
            let keys: Vec<&[u8]> = items.iter().map(|it| it.key.as_slice()).collect();
            // An RPC error reads as absent, as `Client.batch_head` has it.
            client.head_many(&keys).await.into_iter().map(|r| r.is_ok_and(|m| m.found)).collect()
        }
        BatchOp::Delete => {
            let keys: Vec<&[u8]> = items.iter().map(|it| it.key.as_slice()).collect();
            client.delete_many(&keys, WriteOptions::default()).await.iter().map(|r| r.is_ok()).collect()
        }
    }
}

/// `put_many` of the caller's pages, lent rather than copied: a page inside
/// `region` goes with its registration (zero-copy over UCX), any other is copied
/// into a pool buffer at the UCX send, and TCP writes from the page. Returns
/// only once every page is returned, so the caller may reuse them — a send that
/// outlived its put (a timeout) never reads a page afterwards. A region page
/// is returned when UCX completes its send, with an error once UCX reports a
/// peer that died mid-transfer; the call waits until then.
pub(crate) async fn put_lent(
    client: &ClusterClient,
    items: &[WorkItem],
    ttl_secs: u64,
    region: Option<&Arc<autumn_transport::Region>>,
) -> Vec<bool> {
    let pages = items.iter().map(|it| (it.ptr as *const u8, it.len));
    // SAFETY: the caller keeps each page pinned and unmodified until this
    // function returns, which `with_lent_pages` holds back until every page
    // is returned.
    unsafe {
        autumn_transport::with_lent_pages(pages, region, |values| async move {
            let lent: Vec<(&[u8], autumn_client::RegBytes)> =
                items.iter().map(|it| it.key.as_slice()).zip(values).collect();
            let ranks: Vec<u32> = items.iter().map(|it| it.rank).collect();
            let results = client.put_many_ranked(&lent, &ranks, write_opts(ttl_secs)).await;
            results.iter().map(|r| r.is_ok()).collect()
        })
    }
    .await
}

impl BatchCore {
    /// Spawn the worker thread, which connects one ClusterClient, and wait
    /// until it is ready. One worker reads at the single-core limit on TCP
    /// (~5 GB/s, faster than recompute) and at the NIC on UCX (rendezvous).
    fn connect(
        py: Python<'_>,
        manager: String,
        direct: bool,
        scope: String,
        principal: Option<String>,
        credential: Option<Vec<u8>>,
    ) -> PyResult<Self> {
        let cred = match (principal, credential) {
            (Some(p), Some(c)) => Some((p, c)),
            (None, None) => None,
            _ => {
                return Err(PyRuntimeError::new_err(
                    "principal= and credential= must be passed together (both or neither)",
                ))
            }
        };
        // SAFETY: plain syscall; the fd is owned below.
        let raw = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        if raw < 0 {
            return Err(PyRuntimeError::new_err(format!("eventfd: {}", std::io::Error::last_os_error())));
        }
        // SAFETY: `raw` is a fresh fd nothing else owns.
        let efd = unsafe { OwnedFd::from_raw_fd(raw) };
        let done = Arc::new(Completions {
            table: Mutex::new(Table { next_id: 1, batches: HashMap::new(), closed: false }),
            cv: Condvar::new(),
            efd,
        });
        // "ucx ⟹ zerocopy": the data path follows the process transport
        // (set via set_transport BEFORE construction).
        let is_ucx = IS_UCX.load(std::sync::atomic::Ordering::SeqCst);
        let worker_done = done.clone();
        let job_tx = py
            .allow_threads(move || {
                let (job_tx, mut job_rx) = unbounded::<BatchJob>();
                let (ready_tx, ready_rx) = smpsc::channel::<Result<(), String>>();
                std::thread::Builder::new()
                    .name("autumn-batch".to_string())
                    .spawn(move || {
                        let rt = match compio::runtime::Runtime::new() {
                            Ok(rt) => rt,
                            Err(e) => {
                                let _ = ready_tx.send(Err(format!("compio runtime: {e}")));
                                return;
                            }
                        };
                        rt.block_on(async move {
                            let client = match connect_worker_client(&manager, &scope, cred).await {
                                Ok(c) => c,
                                Err(e) => {
                                    let _ = ready_tx.send(Err(e));
                                    return;
                                }
                            };
                            let _ = ready_tx.send(Ok(()));
                            // Gets, puts and deletes run one job at a time; a probe
                            // starts at once beside them on the same connections,
                            // where its requests take the urgent lane past queued puts.
                            let client = std::rc::Rc::new(client);
                            let (data_tx, mut data_rx) = unbounded::<BatchJob>();
                            let data_client = client.clone();
                            let data_done = worker_done.clone();
                            compio::runtime::spawn(async move {
                                while let Some(job) = data_rx.next().await {
                                    // `close` waits only for the batch in flight: one not
                                    // started yet touches no page and is failed instead.
                                    if data_done.lock().closed {
                                        data_done.finish(job.id, Err("autumn batch client is closed".into()));
                                        continue;
                                    }
                                    let job_fut = run_job(&data_client, job.op, job.items, job.ttl_secs, job.region, direct);
                                    // Gets receive straight into the caller's pages; a job
                                    // abandoned by a panic may leave a receive writing one
                                    // after its buffers were released. Stop instead.
                                    let res = match futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(job_fut)).await {
                                        Ok(res) => res,
                                        Err(_) => {
                                            eprintln!("autumn batch: a worker panicked mid-batch; its receives may still write the caller's pages, aborting");
                                            std::process::abort();
                                        }
                                    };
                                    data_done.finish(job.id, Ok(res));
                                }
                            })
                            .detach();
                            while let Some(job) = job_rx.next().await {
                                if job.op == BatchOp::Head {
                                    let probe_client = client.clone();
                                    let probe_done = worker_done.clone();
                                    compio::runtime::spawn(async move {
                                        let probe = run_job(&probe_client, job.op, job.items, 0, None, direct);
                                        // A probe holds no pages: a panic fails it, so that
                                        // `wait` and `close` are not left waiting for good.
                                        let res = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(probe))
                                            .await
                                            .map_err(|_| "autumn batch: an existence probe panicked".to_string());
                                        probe_done.finish(job.id, res);
                                    })
                                    .detach();
                                } else if let Err(e) = data_tx.unbounded_send(job) {
                                    // The data task panicked: every later get / put on
                                    // this worker fails too.
                                    worker_done.finish(e.into_inner().id, Err("autumn batch worker data task gone".into()));
                                }
                            }
                        });
                    })
                    .map_err(|e| format!("spawn batch worker: {e}"))?;
                ready_rx.recv().map_err(|_| "batch worker died during connect".to_string())??;
                Ok::<_, String>(job_tx)
            })
            .map_err(PyRuntimeError::new_err)?;
        Ok(BatchCore { job_tx, done, is_ucx, direct })
    }

    /// Validate the buffers, record the batch and hand it to the worker.
    #[allow(clippy::too_many_arguments)]
    fn submit(
        &self,
        op: BatchOp,
        keys: Vec<Vec<u8>>,
        bufs: Vec<PyBuffer<u8>>,
        writable: bool,
        ttl_secs: u64,
        region: Option<PyRef<'_, Region>>,
        ranks: Option<Vec<u32>>,
    ) -> PyResult<u64> {
        let n = keys.len();
        let has_bufs = matches!(op, BatchOp::Get | BatchOp::Put);
        if has_bufs && bufs.len() != n {
            return Err(PyValueError::new_err("keys and bufs must have equal length"));
        }
        if ranks.as_ref().is_some_and(|r| r.len() != n) {
            return Err(PyValueError::new_err("keys and ranks must have equal length"));
        }
        let mut items: Vec<WorkItem> = Vec::with_capacity(n);
        for (i, k) in keys.into_iter().enumerate() {
            let (ptr, len) = match bufs.get(i) {
                Some(buf) => {
                    if writable && buf.readonly() {
                        return Err(PyValueError::new_err("every buf must be writable"));
                    }
                    if !buf.is_c_contiguous() {
                        return Err(PyValueError::new_err("every buf must be C-contiguous"));
                    }
                    (buf.buf_ptr() as usize, buf.item_count())
                }
                None => (0, 0),
            };
            items.push(WorkItem { key: k, ptr, len, rank: ranks.as_ref().map_or(0, |r| r[i]) });
        }
        let region = region.and_then(|r| r.inner.as_ref().map(|(r, _)| r.clone()));
        let mut t = self.done.lock();
        if t.closed {
            return Err(PyRuntimeError::new_err("autumn batch client is closed"));
        }
        let id = t.next_id;
        t.next_id += 1;
        // Recorded before the worker can finish it.
        t.batches.insert(id, Batch { state: BatchState::Running, _pinned: bufs });
        drop(t);
        if let Err(e) = self.job_tx.unbounded_send(BatchJob { id, op, items, ttl_secs, region }) {
            self.done.finish(e.into_inner().id, Err("autumn batch worker gone".into()));
        }
        Ok(id)
    }

    /// Block with the GIL released until batch `id` finishes, and take it.
    fn wait(&self, py: Python<'_>, id: u64) -> PyResult<BatchResult> {
        let done = &self.done;
        let batch = py.allow_threads(|| {
            let mut t = done.lock();
            loop {
                match t.batches.get(&id).map(|b| &b.state) {
                    None => return Err(format!("batch {id} is unknown or was already taken")),
                    Some(BatchState::Done(_)) => return Ok(t.batches.remove(&id).expect("present")),
                    Some(BatchState::Running) => t = done.cv.wait(t).unwrap_or_else(|e| e.into_inner()),
                }
            }
        });
        // Dropped here, under the GIL: the buffers are released.
        let batch = batch.map_err(PyRuntimeError::new_err)?;
        match batch.state {
            BatchState::Done(res) => Ok(res),
            BatchState::Running => unreachable!("taken only when done"),
        }
    }

    /// Take every finished batch, as `(id, per-key results, None)`, or
    /// `(id, None, reason)` for a batch that did not run.
    fn drain(&self) -> Vec<(u64, Option<Vec<bool>>, Option<String>)> {
        let mut drained = [0u8; 8];
        // SAFETY: an 8-byte read into a live buffer from our own eventfd. It
        // only resets the counter; EAGAIN (nothing new) is expected. Reset
        // before taking, so a batch finishing meanwhile signals again.
        unsafe { libc::read(self.done.efd.as_raw_fd(), drained.as_mut_ptr() as *mut libc::c_void, 8) };
        let mut t = self.done.lock();
        let ids: Vec<u64> =
            t.batches.iter().filter(|(_, b)| matches!(b.state, BatchState::Done(_))).map(|(id, _)| *id).collect();
        let taken: Vec<(u64, Batch)> = ids.into_iter().map(|id| (id, t.batches.remove(&id).expect("present"))).collect();
        drop(t);
        // A `wait` on a batch taken here fails instead of blocking forever.
        self.done.cv.notify_all();
        taken
            .into_iter()
            .map(|(id, b)| match b.state {
                BatchState::Done(Ok(r)) => (id, Some(r), None),
                BatchState::Done(Err(e)) => (id, None, Some(e)),
                BatchState::Running => unreachable!("filtered on done"),
            })
            .collect()
    }

    /// Refuse new batches, wait for the one in flight (queued ones fail
    /// without starting), stop the worker and release every buffer still
    /// held. Idempotent.
    fn close(&self, py: Python<'_>) {
        let done = &self.done;
        let rest: Vec<Batch> = py.allow_threads(|| {
            let mut t = done.lock();
            t.closed = true;
            // A running get may still write its pages: never release them early.
            while t.batches.values().any(|b| matches!(b.state, BatchState::Running)) {
                t = done.cv.wait(t).unwrap_or_else(|e| e.into_inner());
            }
            t.batches.drain().map(|(_, b)| b).collect()
        });
        // Nothing runs now, so the worker's runtime may go.
        self.job_tx.close_channel();
        done.cv.notify_all();
        drop(rest);
    }
}

/// Batched gets, puts, existence probes and deletes on one worker thread.
///
/// Each `submit_batch_*` returns an id at once. A finished batch is taken
/// either by `wait(id)`, which blocks with the GIL released, or by
/// `drain_completions()` once `event_fd()` turns readable (an event loop's
/// form, e.g. LMCache's native connectors). The caller's buffers stay pinned, and are not
/// to be touched, until their batch is taken. Gets, puts and deletes run one
/// batch at a time, in the order they reach the worker; an existence probe
/// starts at once.
#[pyclass]
struct EventBatchClient {
    core: BatchCore,
}

#[pymethods]
impl EventBatchClient {
    /// Connect one worker. `scope` (keyword-only) is the REQUIRED key scope;
    /// `principal=` + `credential=` (bytes) bind the client to that credential,
    /// both or neither. `direct=True` reads ≥ 64 KiB values straight from the
    /// extent nodes (the host must reach their data ports).
    #[new]
    #[pyo3(signature = (manager, direct=false, *, scope, principal=None, credential=None))]
    fn new(
        py: Python<'_>,
        manager: String,
        direct: bool,
        scope: String,
        principal: Option<String>,
        credential: Option<Vec<u8>>,
    ) -> PyResult<Self> {
        Ok(EventBatchClient { core: BatchCore::connect(py, manager, direct, scope, principal, credential)? })
    }

    /// Whether the data path is zero-copy (`set_transport("ucx")` before construction).
    fn bulk(&self) -> bool {
        self.core.is_ucx
    }

    /// Whether gets of ≥ 64 KiB values bypass the PS.
    fn direct(&self) -> bool {
        self.core.direct
    }

    /// The fd that turns readable when finished batches wait for `drain_completions`.
    fn event_fd(&self) -> i32 {
        self.core.done.efd.as_raw_fd()
    }

    /// Read each key's value into its buffer (writable, one per key). Key i
    /// succeeds iff it was found AND its stored size equals its buffer's
    /// length. Over UCX, buffers inside `region` (from `autumn.register`)
    /// receive the value with no copy; any other buffer gets it copied out of
    /// a pool buffer.
    #[pyo3(signature = (keys, bufs, region=None))]
    fn submit_batch_get(&self, keys: Vec<Vec<u8>>, bufs: Vec<PyBuffer<u8>>, region: Option<PyRef<'_, Region>>) -> PyResult<u64> {
        self.core.submit(BatchOp::Get, keys, bufs, true, 0, region, None)
    }

    /// Write each buffer under its key. `ttl_secs` (`0` = no expiry) applies
    /// to every key; buffers inside `region` are sent zero-copy over UCX.
    /// `ranks` (one per key): each value's memory-tier eviction rank — among
    /// values used at about the same time a higher rank is evicted first.
    #[pyo3(signature = (keys, bufs, ttl_secs=0, region=None, ranks=None))]
    fn submit_batch_set(
        &self,
        keys: Vec<Vec<u8>>,
        bufs: Vec<PyBuffer<u8>>,
        ttl_secs: u64,
        region: Option<PyRef<'_, Region>>,
        ranks: Option<Vec<u32>>,
    ) -> PyResult<u64> {
        self.core.submit(BatchOp::Put, keys, bufs, false, ttl_secs, region, ranks)
    }

    /// Probe the keys without reading their values (an RPC error reads as absent).
    fn submit_batch_exists(&self, keys: Vec<Vec<u8>>) -> PyResult<u64> {
        self.core.submit(BatchOp::Head, keys, Vec::new(), false, 0, None, None)
    }

    /// Delete the keys; a key already gone counts as deleted.
    fn submit_batch_delete(&self, keys: Vec<Vec<u8>>) -> PyResult<u64> {
        self.core.submit(BatchOp::Delete, keys, Vec::new(), false, 0, None, None)
    }

    /// Block with the GIL released until batch `id` finishes and take it:
    /// one bool per key. Raises if the batch did not run, or is unknown or
    /// already taken (by `drain_completions` too).
    fn wait(&self, py: Python<'_>, id: u64) -> PyResult<Vec<bool>> {
        self.core.wait(py, id)?.map_err(PyRuntimeError::new_err)
    }

    /// Take every finished batch: `(id, per_key_results, None)`, what `wait`
    /// returns, or `(id, None, reason)` for a batch that did not run, where
    /// `wait` raises.
    fn drain_completions(&self) -> Vec<(u64, Option<Vec<bool>>, Option<String>)> {
        self.core.drain()
    }

    /// Refuse new batches, wait for the one in flight (queued ones fail
    /// without starting), release every buffer. Idempotent; also done when
    /// the client is freed.
    fn close(&self, py: Python<'_>) {
        self.core.close(py)
    }
}

impl Drop for EventBatchClient {
    fn drop(&mut self) {
        Python::with_gil(|py| self.core.close(py));
    }
}

/// The blocking form: each call submits one batch and waits for it with the
/// GIL released. New code uses `EventBatchClient`.
#[pyclass]
struct BatchClient {
    core: BatchCore,
}

impl BatchClient {
    /// A batch that did not run reads as every key failed.
    fn run(&self, py: Python<'_>, id: PyResult<u64>, n: usize) -> PyResult<Vec<bool>> {
        match self.core.wait(py, id?)? {
            Ok(r) => Ok(r),
            Err(e) => {
                eprintln!("autumn BatchClient: {e}");
                Ok(vec![false; n])
            }
        }
    }
}

#[pymethods]
impl BatchClient {
    /// As `EventBatchClient`; `per_worker_cap` is accepted and ignored (the
    /// SDK's batch concurrency bounds the requests in flight).
    #[new]
    #[pyo3(signature = (manager, per_worker_cap=16, direct=false, *, scope, principal=None, credential=None))]
    fn new(
        py: Python<'_>,
        manager: String,
        per_worker_cap: usize,
        direct: bool,
        scope: String,
        principal: Option<String>,
        credential: Option<Vec<u8>>,
    ) -> PyResult<Self> {
        let _ = per_worker_cap;
        Ok(BatchClient { core: BatchCore::connect(py, manager, direct, scope, principal, credential)? })
    }

    fn bulk(&self) -> bool {
        self.core.is_ucx
    }

    fn direct(&self) -> bool {
        self.core.direct
    }

    /// `EventBatchClient.submit_batch_get` + `wait`.
    #[pyo3(signature = (keys, bufs, region=None))]
    fn get_into(
        &self,
        py: Python<'_>,
        keys: Vec<Vec<u8>>,
        bufs: Vec<PyBuffer<u8>>,
        region: Option<PyRef<'_, Region>>,
    ) -> PyResult<Vec<bool>> {
        let n = keys.len();
        self.run(py, self.core.submit(BatchOp::Get, keys, bufs, true, 0, region, None), n)
    }

    /// `EventBatchClient.submit_batch_set` + `wait`.
    #[pyo3(signature = (keys, bufs, ttl_secs=0, region=None, ranks=None))]
    fn put_from(
        &self,
        py: Python<'_>,
        keys: Vec<Vec<u8>>,
        bufs: Vec<PyBuffer<u8>>,
        ttl_secs: u64,
        region: Option<PyRef<'_, Region>>,
        ranks: Option<Vec<u32>>,
    ) -> PyResult<Vec<bool>> {
        let n = keys.len();
        self.run(py, self.core.submit(BatchOp::Put, keys, bufs, false, ttl_secs, region, ranks), n)
    }

    /// `EventBatchClient.submit_batch_exists` + `wait`.
    fn exists(&self, py: Python<'_>, keys: Vec<Vec<u8>>) -> PyResult<Vec<bool>> {
        let n = keys.len();
        self.run(py, self.core.submit(BatchOp::Head, keys, Vec::new(), false, 0, None, None), n)
    }
}

impl Drop for BatchClient {
    fn drop(&mut self) {
        Python::with_gil(|py| self.core.close(py));
    }
}

pub(crate) fn add_classes(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<EventBatchClient>()?;
    m.add_class::<BatchClient>()?;
    Ok(())
}
