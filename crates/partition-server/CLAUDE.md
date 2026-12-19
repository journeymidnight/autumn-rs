# autumn-partition-server Crate Guide

## Purpose

An LSM-tree based KV store built on top of the stream layer. Each `PartitionServer` owns one or more **partitions**, each covering a contiguous key range. Implements the `PartitionKv` gRPC service.

## Architecture

### Thread Model

**The PS pins no thread; `--cpuset` confines the whole process, like
`taskset`.** The binary sets its main thread's mask to the cpuset
(`cpu_pin::float_current`) before spawning anything, so every thread — P-log,
P-sst, their blocking pools, listeners, metrics — inherits it and the kernel
places them. More partitions than cores just share them; nothing refuses a
partition or a split for lack of cores. A confinement that cannot be exact (a
core outside the cgroup, which the kernel would silently drop) exits 2 at
start. The P-log and P-sst runtimes call
`cpu_pin::confine_io_workers(&rt)` (the main and metrics runtimes do no file
I/O and do not): on 6.1 io_uring's worker threads
(`iou-wrk-*`) ignore the thread mask and take the NUMA node's cores, so the
cpuset has to be registered for them (`crates/common/CLAUDE.md`). Keep the
cpuset inside one NUMA node: jemalloc arenas follow threads, not CPUs, and
pages land on the node of first touch.

Why not pin (measured over TCP, cluster cpuset-isolated from other workloads):
P-log pinned to one core vs floating in the cpuset — 8 partitions on 8 HTs: no
difference; 16 on 4 HTs: +7% one round, 0 the next; 16 on 8 HTs with 12 hot
partitions (pinning put 2 hot ones on each of 4 cores): floating +4% and +7%,
less run_delay; pure writes (disk-bound): no difference anywhere. P-sst or
compaction's SST build on the P-log's core cost only scheduling delay (P-log
run_delay 4.5% / 1.5% of its CPU time), never throughput. Compaction's real
cost (-16% throughput) is EN/disk I/O. Compaction and GC run on P-log
(`background_maintenance_loop`); P-sst only flushes and appends to row_stream.
The EN does pin its shards (one per core, never oversubscribed; pinned
measured +2-3% write, p50 -12%).

`slot_cap` = the `--cpuset` length (one core per partition), reported to the
manager on `register_ps` and every heartbeat (`0` without `--cpuset`: capacity
unknown); the manager places by it (`crates/manager/CLAUDE.md`, "Rebalance").
A soft figure: past it partitions share cores. Every 2 s the main runtime reads
each P-log's `/proc/self/task/<tid>/schedstat` (`plog_load`, loop
`ps_plog_load`; the tid is registered by the P-log thread, the `PlogLease` lives
in `PartitionHandle`) and `/metrics` shows `autumn_ps_plog_threads`,
`autumn_ps_plog_cpu_ratio` and `autumn_ps_plog_run_delay_ratio` (P-log CPU time
and runnable-but-waiting time over wall time, summed): a run_delay climbing
toward the CPU figure says the cpuset is too small (run_delay needs
CONFIG_SCHEDSTATS or delay accounting; without them it reads 0). Tests:
`crates/server/tests/cpuset_pinning.rs` (real binaries; every PS thread's
`Cpus_allowed_list` is the cpuset; 5 partitions split onto 2 cores all open;
`/metrics` counts) and `plog_load` unit tests.

```
Main compio thread (control plane + fd dispatcher)
├─ heartbeat_loop          ← periodic manager heartbeat
├─ region_sync_loop        ← discover/open/close partitions
└─ fd-dispatch loop        ← rx.next() → partition handle.fd_tx

Accept OS thread (blocking)
└─ std::net::accept → tx   ← dedicated accept, sends to main via channel

Partition threads — 2 OS threads per partition (both anywhere in the cpuset):
├─ part-N (P-log): OWNS
│     • partition_loop (request dispatch + group-commit SQ/CQ; write loop is
│       inlined here — no per-Put spawn/oneshot)
│     • per-partition accept loop + ps-conn tasks (one per live client conn),
│       all on THIS compio runtime
│     • background_maintenance_loop (compaction + GC on ONE task), flush loop
│     • PartitionData (Rc<RefCell>) shared across all tasks on this runtime
│     • dedicated StreamClient + ConnPool for log_stream/meta_stream
├─ part-N-sst (P-sst): flush_worker_loop
│     • own compio runtime + io_uring + ConnPool + StreamClient
│     • runs build_sst + row_stream.append + save_table_locs_raw
│
P-log → P-sst: mpsc::Sender<FlushReq> (capacity 1 → sequential flushes)
P-sst → P-log: oneshot::Sender<Result<(TableMeta, SstReader)>>
```

**Thread count**: `1 main + 1 ps-accept + 2N partition` = `2N + 2` OS threads.

**Why two OS threads per partition?** A 128 MB row_stream flush holds the P-log
compio runtime for hundreds of ms (syscall + 3-replica fanout CQE wait),
head-of-line-blocking the log_stream 4 KB WAL batches sharing the same io_uring.
P-sst gives flush its own runtime so WAL appends make forward progress
concurrently with SST uploads. Still true with every CPU step of a flush in
`spawn_blocking` (measured: the flush worker as a task on the P-log
runtime, with its own connections, 4K writes at 64 threads — server write p999
during flushes over 100 ms in 4 of 6 runs, up to 230 ms, against 0 of 6 with
P-sst; flushes 10% slower; no difference between flushes).

**ps-conn handoff (per-partition listeners)**: each partition OS thread binds its
OWN `compio::net::TcpListener` on a unique port (`base_port + ord`) and runs its
own accept loop + ps-conn tasks on the SAME compio runtime as `partition_loop`.
The main thread does NOT forward fds across partitions; clients connect directly
to the owning partition's port (`part_addr` reported via
`MSG_REGISTER_PARTITION_ADDR`, served to clients via `GetRegions.part_addrs`).
Each ps-conn task's `req_tx.send(req).await` is a same-thread mpsc send; the
matching `req_rx.next().await` inside `partition_loop` wakes via a local Rc-based
Waker — no eventfd, no cross-thread futex.

**ps-conn handler — SQ/CQ inner loop** (`handle_ps_connection`, one task per TCP
conn):

```
┌─ handle_ps_connection ──────────────────────────────────────────┐
│  SQ side — persistent read future:                              │
│    Option<LocalBoxFuture<'static, PsReadBurst>>                 │
│    owns OwnedReadHalf + decoder read window (64 KiB, or the     │
│    rest of a large non-bulk frame) across iterations;           │
│    NEVER dropped mid-flight (io_uring SQE stability)            │
│                                                                 │
│  CQ side — FuturesUnordered<LocalBoxFuture<'static, ...>>       │
│    cap = --conn-inflight-cap (default 16)                       │
│    each future: clone req_tx → send PartitionRequest →          │
│                 await oneshot resp → encode Frame::response     │
│                                                                 │
│  Loop:                                                          │
│    (A) drain ready completions via `.next().now_or_never()`     │
│        → tx_bufs                                                │
│    (B) flush tx_bufs with `write_reply` (one writev < 12 MiB)   │
│    (C) branch on (n_inflight, at_cap):                          │
│       n_inflight == 0 → await read alone; a single complete     │
│         frame is queued onto the FU like any other (a           │
│         suspended handler must not block the next request)      │
│       at_cap          → await completion alone (back-pressure)  │
│       otherwise       → select(read, inflight.next())           │
│    (D) on EOF: drain remaining inflight + final flush + return  │
└─────────────────────────────────────────────────────────────────┘
```

**Reply writes are bounded.** (B) and the EOF drain write with
`autumn_rpc::client::write_reply` under `--reply-send-timeout-secs` (30 s,
runtime), each write timed on its own; the connection's `AmOut` and its
`MSG_GET_AM` sender give each value the same time to be taken. A client that
takes nothing has its connection closed after that time, and the replies it
held (pool buffers, registered under UCX) are freed (autumn-rpc "Server reply
writes are bounded"). Test:
`a_client_that_reads_no_replies_is_cut_off_after_the_timeout` (red without the
timeout).

At `--pipeline-depth ≥ N`, one TCP read delivers N frames → all N futures run
concurrently → drain-all-ready collects up to N ready replies into `tx_bufs` →
one `write_vectored_all` = one `tcp_sendmsg`. This targets small-frame TCP kernel
overhead (32–63 B PutResp headers): ~N× fewer kernel TCP traversals per Put.

**Back-pressure**: if `inflight.len()` reaches the cap mid-push,
`push_frames_to_inflight` awaits one completion before pushing the next future —
caps memory per pathological client (a large pipeline burst all targeting one
partition).

**Keepalive ping** (`autumn_rpc::MSG_TYPE_PING`) is answered first thing in
`push_one_frame_to_inflight`, straight into `tx_bufs`: no partition, no authz, no
inflight slot. Clients close a connection that shows no sign of life for ~10 s
(autumn-rpc CLAUDE.md "Dead-peer detection"), so an idle connection must be able
to prove the loop alive. The loop does NOT read while at its in-flight cap, so a
ping cannot be answered then — a connection with 4 requests stalled ≥ 8 s can be
closed by its client (the SDK's own 5 s first-attempt timeout already does so).

**Mis-routed frames** (`part_id != owner_part`) synthesise an immediate
`NotFound` error frame onto inflight — no mpsc hop. With per-partition listeners
each `handle_ps_connection` serves only frames whose `part_id == owner_part`; a
partition-aware client opens one TCP connection per partition port and stripes
requests by partition id.

```
┌─────────────────── PartitionServer ────────────────────┐
│  Rc<RefCell<HashMap<part_id, PartitionHandle>>>         │
│  (ps-conn tasks run on the P-log runtime and use a      │
│   same-thread PartitionRequest mpsc; no cross-thread    │
│   wake, no Arc<PartitionRouter>)                        │
│                                                          │
│  ┌──────── PartitionData (per partition thread) ───┐    │
│  │  active: Memtable (RwLock<BTreeMap>)             │    │
│  │  imm: VecDeque<Arc<Memtable>>   ← frozen tables  │    │
│  │  sst_readers: Vec<Arc<SstReader>>  ← oldest→new  │    │
│  │  tables: Vec<TableMeta>          ← aligned        │    │
│  │                                                   │    │
│  │  log_stream_id   ← WAL + large values             │    │
│  │  row_stream_id   ← SSTables                       │    │
│  │  meta_stream_id  ← TableLocations checkpoint      │    │
│  │                                                   │    │
│  │  seq_number: monotonic MVCC counter               │    │
│  │  has_overlap: Cell<u32> (mirrored to metrics)     │    │
│  └───────────────────────────────────────────────────┘   │
│                                                          │
│  stream_client: Arc<StreamClient>                        │
└──────────────────────────────────────────────────────────┘
```

## MVCC Key Encoding

Internal (storage) key = `user_key ++ BigEndian(u64::MAX - seq_number)` — no
separator byte.

**Order is NOT raw byte order.** The total order over internal keys is
`cmp_internal_keys` (lib.rs): split off the fixed-width 8-byte suffix, compare
the user keys first, then the suffixes. Every comparison of internal keys MUST
go through it — the memtable's `BTreeMap` is keyed by the `InternalKey`
newtype whose `Ord` is this comparator, and every SST-side comparison
(block-index binary search `find_block_for_key`, in-block binary searches in
`BlockIterator::seek` / the `lookup_in_sst*` family, merge-iterator
min-selection, `MemtableIterator` sort/seek, `handle_range`'s SST pre-filter
and mem/SST two-way merge) calls it explicitly. Equality needs no special
casing: comparator-equality coincides with byte equality.

Why a comparator and not byte order: under raw byte comparison a short user
key's suffix bytes (leading `0xFF`, since seq is small) compare against a
longer user key's CONTENT bytes, so `"mykey"` sorts after `"mykey1"` —
user-key order inverted. An earlier encoding worked around that with a `0x00`
separator between user key and suffix, exploiting that `0x00` is the smallest
byte — but that only restores prefix ordering for user keys that contain no
`0x00` themselves, and user keys are arbitrary bytes (`parse_key` strips a
fixed-width suffix, nothing validates content; fs keys are binary
`[0x03][lane][ino][off]` full of zero bytes). `"a"` vs `"a\x00b"` still
inverted, which made `"a"` unfindable by `seek_user_key` and broke scan order.
The explicit comparator states the intent directly and is correct for
arbitrary user keys.

The **inverted** sequence ensures that for the same user key, newer writes
(higher seq) sort **before** older writes. Lookup uses `seek_user_key`, which
seeks to `key_with_ts(user_key, u64::MAX)` = `user_key ++ BE(0)` — the
smallest possible internal key for this user key — then returns the first
(newest) entry.

**Persistent-format consequence**: SST entries (and block base keys /
MetaBlock smallest/biggest) are physically ordered by, and WAL record keys
are parsed under, this encoding. Data written under the old separator
encoding is NOT readable — old SSTs binary-search wrong (present keys come
back not-found) and old WAL keys mis-split (9-byte vs 8-byte suffix). There
is deliberately NO migration (a cluster holding data in the old encoding must be
rebuilt from empty).

## Value pointers and log-extent retention

An SST records no per-table list of the log extents its `ValuePointer`s reach,
and the manager keeps no such count.
Retention is `refs`-based; it is safe because GC's relocate-then-punch moves
every live value off a log extent before `punch_holes` drops it, so `refs == 0 ⇒
no live VP`. Split-lifetime correctness (shared SSTs still holding old
`ValuePointer`s after a child truncated the log) rests on the same rule
(`crates/manager/tests/system_vp_after_split_gc.rs`).

## Write Path: Put / Delete (Batched, Pipelined Log Appends)

```
Put(key, value, part_id):
  1. ps-conn task: decode frame; push
     `async { clone req_tx → send PartitionRequest → await oneshot resp →
              encode Frame::response }` onto the per-conn inflight FU.
  2. Same-thread mpsc: PartitionRequest delivered into partition_loop.
  3. P-log partition_loop: decode PutReq inline, push a WriteRequest with a
     direct WriteResponder::Put { outer: resp_tx, key } into `pending`.
     NO spawn, NO inner oneshot.
  4. ps-conn awaits the outer resp_tx via the inflight future — Phase 3 fires
     its encoded PutResp frame directly into it.
  5. ps-conn loop top: drain-all-ready completions into tx_bufs; flush via ONE
     write_vectored_all — coalescing all responses ready since the last flush.

partition_loop (per partition):
  OWNS:   FuturesOrdered<Pin<Box<dyn Future<Output=InflightCompletion>>>>
  CAP:    --ps-inflight-cap (default 8, range [1, 64])
  RECV:   req_rx: mpsc<PartitionRequest> (WRITE_CHANNEL_CAP = 1024)
          — the SAME channel carries reads + writes from ps-conn

  Loop (per iteration):
    (A) drain ready completions via inflight.next().now_or_never()
        → run Phase 3 (memtable insert + WriteResponder::send_ok) each,
          arm the CoalesceWindow (held ops + frames answered)
    (B0) if n_inflight == 0 and the window holds (pending below its target,
          deadline not passed): select(req_rx.next, sleep) — take the request
          and re-check, or let the window run out
    (B) if pending.non_empty && !at_cap && !imm_full:
          launch_new_batch:
            Phase 1: validate, seq-assign, encode WAL records
            Launch Phase 2: stream_client.append_batch future (NOT awaited)
            Push (BatchData, Phase2Fut → InflightCompletion) into FU
    (C) if at_cap: await inflight.next() (back-pressure) → Phase 3
    (D) branch on n_inflight:
          == 0:  await req_rx.next() alone (cold idle)
          >  0:  select(req_rx.next, inflight.next())
                 Left  (SQ) → handle_incoming_req:
                              PUT/DELETE: decode + pending.push
                              GET/HEAD/RANGE/SPLIT/MAINTENANCE: inline via
                              dispatch_partition_rpc (reads run inline on P-log)
                 Right (CQ) → run Phase 3 on the completion
    (E) non-blocking drain of any queued requests (decode inline)

  Shutdown (req_rx closed): drain all inflight (await-loop, Phase 3 each so
    clients get their final ack); flush residual pending as one last batch.

  Error handling:
    A failed log append that `must_reopen` (LockedByOther; the stream
      worker could not seal the tail at its acked length:
      `APPEND_OUTCOME_UNKNOWN`; or the batch landed below the previous one)
      →
      each writer gets `OutcomeUnknown` ("may or may not have been applied"), set
      `poisoned`, DROP the inflight batches (no await: a connection task could
      serve a read from the memtable the reopen may contradict), answer queued
      never-sent writes and writes held for a lease's word `Unavailable` ("not
      applied"), return; region_sync
      reopens the partition, whose tail seal settles the batch.
    A failed append that is not applied (sent nothing, or sealed out by the
      worker's roll) → `Unavailable` ("not applied"), keep serving.
```

Phase 1 / Phase 3 primitives are `start_write_batch` / `finish_write_batch`
(`background.rs`); Phase 2 is wrapped into a boxed `InflightCompletion` future.
Phase 3 runs at most once per loop iteration (single-threaded compio task), so
the partition write lock is never held concurrently — `maybe_rotate_locked`
stays correct.

`Delete` sends `WriteOp::Delete{user_key}`, writes `op = 2` (tombstone).

### Natural batching, with one gate against fragmentation

`take_launch_batch` is the single place that decides whether `partition_loop`
launches a batch now and what rides in it. With nothing in flight it launches
whatever `pending` holds, at once — an idle partition never holds an op back.
With a batch already in flight it launches only when `pending` has reached
`MIN_PIPELINED_BATCH` (8); otherwise the ops wait for that batch to complete and
ride the next one together. Batch size still adapts to arrival-rate × in-flight
latency (group-commit style); the gate only refuses to split one burst in two.

WHY the gate is back (an earlier `pending >= 256` gate was removed as
unreachable, and this section then claimed fragmentation was "prevented
structurally" because a TCP burst is enqueued in full before the loop is polled):
that claim does not hold. Under the perf bench a partition serves two client
connections, each admitted 4 ops at a time by the ps-conn cap; the loop wakes
for each connection's frames separately, and the unconditional launch turned
every 8-op burst into two 4-op appends. The EN serializes appends to one extent,
so the second append overlapped nothing and cost a whole extra append. Measured
on cores other workloads were pinned away from (4K, 8 partitions, depth
8, three interleaved samples per side): without the gate avg batch 4.4 on compio
0.18 and 3.9 on 0.19, with it 8.00 on both; write throughput 56K → 74K ops/s on
0.18 and 53K → 75K on 0.19 (+30%).
`write_batch_ceiling_tests::a_batch_in_flight_holds_a_partial_burst_until_it_is_whole`
goes red without the gate. The cost of the gate is bounded by one in-flight
append: an op it holds would have queued behind that append on the EN anyway.

How this was first seen matters, because the first reading was wrong. On a
shared machine, with the cluster pinned to cores other workloads were also using,
the 0.18 loop was descheduled often enough that both connections' frames piled
up by accident (avg batch 6.2), and the 0.19 upgrade — a prompter wake-up —
dropped that to 4.1. That looked like a runtime regression and was recorded as
one. It was not: with the other workloads out of the way neither runtime keeps a burst
whole, and with the gate the two are equal (74K vs 72K medians). A perf number
taken while another workload shares the cluster's cores is not comparable to
anything (`docs/ops.md`, "Pin the cluster away from other workloads first").

The gate alone is not enough, and the first measurement said so: avg batch
stayed at exactly 4.00 with ~0.7 batches in flight. The two connections had
settled into strict alternation — A's 4 complete, B's 4 (held while A was in
flight) launch the instant `n_inflight` hits 0, A's refill lands ~100 µs later
and is held behind B's, and so on forever; nothing re-synchronizes them. So a
completion opens a `LAUNCH_COALESCE_WINDOW` (200 µs): with nothing in flight
and a partial refill pending, (B0) waits for more requests until the window
closes, then launches. That lets A's refill join B's ops, both are acked
together, both refill together, and the loop stays in lock-step.

What the window waits FOR is sized by `CoalesceWindow`, not by a fixed count.
Every client frame a completion answers releases one admission slot on its
connection, and each slot refills with one frame of at least one op; so the ops
already held at the completion plus the frames answered is a count `pending` is
guaranteed to reach once every refill has landed. The window holds only while
`pending` is below that target (`held + answered`, accumulating across
completions inside one window, reset by every launch). It counts FRAMES
answered (`WriteResponder::send_ok` says whether it answered one), not ops: a
batch-put frame's N ops are one slot and get one reply on the last op, a lease
record or a write-behind append answers no frame — counting ops made a
batch-put writer's next, smaller frame wait. The first version used `MIN_PIPELINED_BATCH` as the target, and a
lone writer — one connection, one op at a time, which is autumnfs writing one
file — paid the whole window on every op: at depth 1, p50 0.30 → 0.43 ms and
15.4K → 12.3K ops/s. With the sized target its refill (target 1) launches the
instant it arrives, a single connection refilling its 4 admitted ops launches
at 4, and the desynchronized pair (4 held + 4 acked) waits for the second
refill and re-locks at 8.
`the_window_waits_for_the_acked_refill_not_a_fixed_count` goes red with the
fixed target.

The threshold and the window are constants, not knobs (`--min-pipeline-batch`
is refused).

### Per-connection admission (`--conn-inflight-cap`, default 16)

`handle_ps_connection` holds at most this many requests of one connection;
once it is full it stops reading the connection. The cap also bounds the
group-commit batch: what all of a partition's connections have admitted is
all a batch can hold, and while one batch's append is in flight the next one
can only take what the slots freed. At 4, with the perf bench's two writing
connections per partition, every batch was 8 ops and the partition waited for
that append (1.6–2 ms) before the next: 4 KiB writes stopped near 8K ops/s per
partition whatever the client's depth (UCX, 16 threads, depth 32: 28–33K
ops/s for 8 partitions, batch 8.0).

The cap is bounded from above by the pool: every admitted large value holds a
pooled buffer against the partition's part of the `Receive` budget (a fifth of
`--ucx-regpool-cap-bytes`, 16 GiB), and a value past it is refused `Unavailable`
(docs/ops.md, "Per-connection admission and the registered pool"). One partition at 16 holds up to 2 GiB for kvcache under a TP8 engine (8
connections x 16 x 16 MiB pages). At startup (TCP or UCX) the PS warns when a partition's
part of the pool — a fifth: half of a 40% share — is under
`--conn-inflight-cap` x 128 MiB (`regpool_admission_mismatch`). 32 with the old 512 MiB per-thread pool cut 16 MiB
bulk reads from 8.5–9.2 to 3.0–3.7 GB/s.

From 4 to 16 (perf bench, 16 threads x depth 8, alternating, 2 runs): TCP 4 KiB
writes 38.8–42.3K -> 44.8–48.1K (batch 8.0 -> 13.3), 8 MiB reads 5.0–5.9 ->
6.3–7.4 GB/s; UCX within noise. With deep clients 32 went further (TCP 256 x 8
writes 79K -> 127K; UCX 16 x 32 28–33K -> 59K; 16: 47K). Reads of fixed data
past the block cache: 16 x 8 equal; 256 x 8 at 32: in-cache +5–26%, past-cache
-7–15%.

The 256-client run that once failed with EINVAL at 8 and up ran clean at 4, 32
and 64: the EINVAL was a `writev` past `IOV_MAX` (bigger batches, more iovecs
per append; the writer logged a 1075-iovec write failing with errno 40), and
`write_vectored_chunked` now caps the iovec count (`crates/rpc/src/client.rs`).
The SDK's large-request window (`ps_send_window`, 3) stays under the cap, so a
read still finds a free slot behind a client's large puts. `MIN_PIPELINED_BATCH`
stays 8: at 16 it made batches bigger (10.5 -> 13.5) and UCX 4 KiB writes
slower (33.1–34.4K -> 31.3–31.8K).

### In-order Phase 3 commit

INVARIANT: `partition_loop` uses **`FuturesOrdered`** (not `FuturesUnordered`) so
Phase 3 yields are strictly in launch order = seq order — the rotated active
memtable must contain a **contiguous** seq range. Otherwise batch B (seq 101–200)
could Phase 3 + flush → SST with `last_seq=200` while batch A (seq 1–100) is still
in flight; on crash, replay's dedup `if ts <= sst_max_seq { continue; }` skips
seq 1–100 (`50 <= 200`), silently dropping ack'd writes. The trade-off is a small
p99 uptick from head-of-line wait (bounded by Phase 2 p99, ~5–10 ms with
coalesced fsync); throughput unchanged.

Related always-hold properties: seq numbers assigned in Phase 1 in launch order;
memtable MVCC keys sort independently of insertion order; log positions rise
with seq because the stream worker leases in arrival order and never re-sends a
failed append (stream CLAUDE.md, "Per-stream worker"); concurrent Phase 2 lands
at distinct contiguous offsets regardless of completion order.

**Phase 3 refuses a batch below the previous one** (`landed_below_vp`): with
`(result.extent_id, result.offset) < (vp_extent_id, vp_offset)` — extent ids
are allocated monotonically — the batch is answered `OutcomeUnknown`, not
applied, and the partition reopens. Applied, it would sit below a vp a rotate
may already have recorded, and replay would skip it after a crash: an acked
write lost. The stream worker makes it unreachable; the check is the tripwire
and logs `log append landed below the previous batch` at ERROR.

### Cross-layer SQ/CQ stack

```
┌─ PS partition_loop  (this crate)                              ┐
│    FuturesOrdered<InflightCompletion>, cap 8                  │
└─────────────┬─────────────────────────────────────────────────┘
              ▼  stream_client.append_batch(log_stream_id, …)
┌─ autumn-stream stream_worker_loop                             ┐
│    FU<3-replica-join>, cap 32, per stream_id                  │
└─────────────┬─────────────────────────────────────────────────┘
              ▼  pool.send_prepared per replica
┌─ autumn-rpc writer_task — single SQ per conn                  ┐
└─────────────┬─────────────────────────────────────────────────┘
              ▼  TCP
┌─ autumn-stream handle_connection (server side)                ┐
│    FU<batch-io>, cap 64, persistent read future               │
└───────────────────────────────────────────────────────────────┘
```

### P-sst SQ/CQ (flush_worker_loop)

Same FuturesUnordered + select pattern on the bulk thread, cap = 2 (env
`--ps-bulk-inflight-cap`, range [1, 16]). Each in-flight flush holds a 128 MB
SST buffer, so the cap is deliberately small. The overlap benefit: while one SST
uploads via `row_stream.append`, the next flush can start its `build_sst`
`spawn_blocking` — CPU (build) overlaps network (upload) without ballooning peak
memory. P-sst needs no special `StreamClientConfig`; the stream client derives
every append deadline from the actual payload size (256 MiB → ~37 s), which also
covers P-log's large-value log_stream appends.

**Single-writer invariant for row_stream:** ALL appends to `row_stream` MUST go
through P-sst's `StreamClient`. Two independent `StreamClient`s track commit
position locally; if one writer's stale commit is sent in an append header,
ExtentNode truncates data written by the other → destroyed SST data and
`invalid meta_len` corruption on PS restart. `flush_worker_loop` accepts:
- `FlushReq` (from flush_loop): build SST + row_stream.append
- `RowAppendReq` (from compaction on P-log): row_stream.append only

Both share P-sst's single `StreamClient` so the per-stream worker's commit/lease
state stays coherent. **Never use P-log's `part_sc` for row_stream appends**;
`part_sc` is for log/meta append and row_stream non-append ops (`truncate`,
`get_stream_info`) only. The invariant is type-level: `open_partition` returns Err
when P-sst fails to spawn (the manager reschedules), so
`PartitionData.flush_req_tx` / `row_append_tx` are non-`Option<Sender>` — there is
no in-thread fallback.

**Record format** (WAL): `[op:1][key_len:4 LE][val_len:4 LE][expires_at:8 LE][key][value]` (17-byte header).

**No local WAL file**: logStream is the sole write-ahead log. Recovery replays
logStream from the VP head recorded in the last metaStream checkpoint.

### Writes under a lease (`lease/validate.rs`)

A write may name a lease: `lease_name` + `lease_epoch` on `PutReq`,
`DeleteReq`, `CompareWriteReq` and every `BatchPutOp` / `BatchDeleteOp`
(empty name = anonymous, no check). After the region, range and size checks,
each op's lease is judged (`admit_ops` → `lease::validate::admit`):

- **The name is in this partition's range** (this partition issues it, M):
  admitted iff `Registry::admits`: the epoch is the name's version, the name
  has a writer or a DIR_MUTATE holder, and no record that changes the
  version is in flight for it; else `CODE_FENCED`. Nothing is asked. A
  conditional write checks again after its comparison's reads, since its
  drain may have applied a lease record meanwhile.
- **Elsewhere** (a data partition, P): admitted on M's word for that epoch,
  kept `--lease-validate-ttl-ms` (5 s) from when it was asked
  (`Validations.cache`). With no word, the whole request is held and M is
  asked (`MSG_LEASE_VALIDATE`; one question per name in flight; asked again
  every 100 ms with the routes as they are, up to
  `--lease-validate-timeout-ms`, 3 s, which must stay below the TTL). On
  "valid" the word is kept and the request admitted again from the top
  (`readmit_released`, at the top of the write loop: region, range, freeze and
  the cache are all checked again); "invalid" refuses that epoch's ops
  `CODE_FENCED` and is not kept; an answer from below a word M took back
  meanwhile (`min_epoch`) or from an older M instance (`min_m_owner`) is
  dropped and asked again; no answer before the timeout answers the held
  requests Unavailable as a frame error (nothing applied, the SDK retries).
- **A lease name in another namespace than its key** is refused
  `CODE_INVALID_ARGUMENT`: M's open broadcast reaches only its own namespace.
- **Order.** A later request writing a key of a held request (leased or not,
  the memory tier's fast path included) is held behind it (`held_keys`), and
  released requests keep their arrival order (`release`: one goes once no
  earlier request still held shares a key with it).
- **Taking a word back.** Each op admitted on M's word carries an
  `AdmitGuard` in its responder (`_admit` on `Put` / `Delete` / `BatchPut`)
  until it is answered. `MSG_LEASE_INVALIDATE` (M changed the writer slot)
  drops the word below the new version, raises the question in flight, and
  acks once the writes admitted on the name are answered (waiting up to 1 s;
  then Unavailable, and M asks again). `MSG_LEASE_INVALIDATE_RANGE` (a new M
  instance opened) does the same for every word an older instance gave on a
  name in its range. A frozen P answers both Unavailable: M asks again until P
  thaws, or waits out its word.
- **Readmission.** A released request leaves `ready` one at a time, oldest
  first, its keys given back as it leaves (`next_ready`), so whatever refuses
  it on the way (frozen, region moved, range) leaves no key held. `ready` is
  ordered by arrival because a request held again can be released again while
  a younger one still waits there (the loop awaits inside a compare-write). Admitted again it misses
  a word it was let in on (lapsed meanwhile, or taken back) and is held
  again under its first number; a request it was holding back is held again
  too while an earlier one shares a key (`held_before`), so the two keep
  their order. A request held when P freezes stays held until M answers or
  the timeout, then is refused like any write to a frozen partition. When the
  write loop stops (close, graceful drain, poison) every request still held
  or released is answered Unavailable, not applied (`Validations::abandon`,
  first thing in `drain_and_shutdown`; dropped, it read as an unknown
  outcome); a poisoned readmission stops taking requests in.
- **Cost.** An anonymous write, or one on M, pays a scan of its ops; a batch
  builds its op list only when an op names a lease or a request is held, and
  a write admitted on a word allocates the name only when it has no entry
  (`tick` drops an entry once no admitted write is in flight). A readmitted request checks for an older held request
  first (one map lookup), then its keys (a hash each), and scans the older
  held requests only when one of its keys is held. A write on P asks once per name per TTL; the question costs M an
  owner probe (see "Between partitions"). The words kept are those asked in
  the last TTL (no count cap; `tick` drops the lapsed once a second).

Tests: `crates/manager/tests/system_ps_lease_writes.rs` (compared on M, asked
once and kept on P, eight concurrent writes one question, a name in another
namespace refused; a new writer closes P to the old one; an invalidation waits
for a write let in and held before its append (`background::set_write_hold`);
a frozen P answers once it thaws; a write held for its lease keeps its key's
order and is refused Unavailable when M cannot answer). Ablations red, each
on its own assertion: no direct compare, no cache, a question per write, the
word not dropped, no wait for admitted writes, a frozen P acking, no hold
behind a held key, a failed question answered other than Unavailable, no
namespace rule, a request refused on readmission leaving its keys held
(`a_held_write_refused_on_its_second_admission_leaves_its_key_free`), a
request held again overtaken by the one it held back
(`a_write_held_again_keeps_the_later_write_of_its_key_behind_it`), released
requests admitted in release order rather than arrival order, and a closing
partition's answer to what it holds (`lease::validate::tests`; the two call
sites — `abandon` in `drain_and_shutdown`, the poisoned stop in
`readmit_released` — are not covered by a test). Not
covered by a test: an answer that crosses an invalidation (the stale-answer
drop) and the range invalidation's drop of a word (`system_ps_lease_peers.rs`
covers its ack).

Residual: a write admitted on a word and then stuck in its append (an extent
node hung, a roll after a replica timeout) past the word's lapse still
lands. Each invalidation waits 1 s for it and answers Unavailable; M grants
once the word has certainly lapsed, and the late append lands after the new
writer's grant. The same window as a stopped P, which the design accepts; the
guard holds only while the append finishes before the lapse.

Client surface: `WriteOptions { lease }` on `put` / `put_many` / `delete` /
`delete_many` / `compare_put` (`AutumnError::Fenced`); the fs layer stamps
`ino_lease::write_lease(ino, epoch)` from `held_leases[ino]`.
`MSG_STREAM_PUT` is REMOVED (0x46 reserved).

### `MSG_BATCH_DELETE` (0x5C) — server-batched Delete

`BatchDeleteReq { part_id, region_epoch, ops: Vec<BatchDeleteOp{key, lease_name,
lease_epoch}> }`, answered by `BatchDeleteResp` (same shape as `BatchPutResp`:
one status byte per op). `enqueue_batch_delete` mirrors `enqueue_batch_put`
exactly — batch-level epoch admission, then per-op `in_range` recording status
2, then per-op lease admission recording `CODE_FENCED`, then `WriteOp::Delete` sharing
one `BatchPutAccumulator` (its `BatchKind` decides which reply type the last op
encodes). No oversize check: a delete has no value.

**Adding an opcode means more than a handler.** This one shipped in review
missing two arms in files the change never touched, and neither could be seen
from a test that calls the enqueue function directly:

- `partition_rpc::extract_part_id` — without an arm it returns 0, the conn
  layer compares 0 against the partition it serves, and every frame comes back
  as a NotFound misroute. Partition ids start at 1, so it never accidentally
  matches.
- `authz::authz_check` — without an arm the match falls to `_ => None`, and
  `None` ADMITS. A keyed opcode with no arm is not merely ungated, it is
  SILENTLY ungated: any connection could delete keys outside its grants, with
  no error and no log.

Both now have arms and a regression test that goes red without them.

### `MSG_BATCH_PUT` (0x5A) — server-batched Put

One frame carries `BatchPutReq { part_id, region_epoch,
ops: Vec<BatchPutOp{key, value_len, expires_at, lease_name, lease_epoch}> }` in
ctrl and the values back to back in the frame's raw tail; `enqueue_batch_put`
hands each op a `Bytes` SLICE of that tail straight to `WriteOp::Put`. The form
whose rkyv ops carried the values inline is gone (wire 81): it copied every
value byte three times on the client and up to three times again on this side
(`extract_part_id`, Layer-A and the enqueue each fully deserialized the frame);
the tail form measured +16% write throughput at 32 KiB values over loopback TCP
and ~+61% at 4 KiB over RoCE. The SDK (`ClusterClient::batch_put`) groups items
by owning partition and emits one frame
per partition. Server side (`enqueue_batch_put`):
1. Decode the frame ONCE on the ps-conn task.
2. Allocate one `Rc<BatchPutAccumulator>` carrying the outer `resp_tx`, a
   `RefCell<Vec<u8>>` statuses (one per op), and a `Cell<usize>` remaining.
3. For each op push a `WriteRequest` whose `WriteResponder` is
   `BatchPut { accum, idx }` into `partition_loop.pending` — an ATOMIC injection
   of N ops as a single mpsc message, giving the group-commit loop the fat arrival
   it needs to fill MAX_WRITE_BATCH=256.
4. Each op's Phase 3 calls `accum.record(idx, status)`; the LAST recorder
   (remaining==0) encodes `BatchPutResp` and fires the single outer oneshot.

Frozen-for-merge rejection returns `CODE_UNAVAILABLE` per-op via the same
accumulator.

### `MSG_GET_AM` (0x62) — the value as a UCX active message

`handle_get_am`: the read of `handle_get`, but the value leaves through
the connection's `am::Sender` (`ConnGateState::am`, `None` on TCP) under the
client's tag, and the `GetAmResp` reply follows once that send completed (for
a rendezvous: once the client fetched it into its memory). A value longer
than `max_len` is not sent (`CODE_VALUE_TOO_LARGE`). Served on the ps-conn
task like `MSG_GET`; the in-flight slot is held until the send ends.
Gated by `authz_check` on its key (`authz_check_dispatch_get_and_put`, red
without the arm).

### Frame values over UCX (wire 77)

On a UCX connection whose peer is at wire 77 or later (`ConnGateState::am_out`),
large value parts travel beside their frame as active messages (autumn-rpc
"Frame values"):

- **Requests** (`MSG_PUT`, `MSG_BATCH_PUT`, `MSG_COMPARE_WRITE`): `drain_bulk_writes` steps aside
  for an `FLAG_AM_VALUE` frame; the normal decode receives its value
  (`am_frame::complete`, in `push_frames_to_inflight` and the first-frame decode)
  before the frame is queued, so the connection's requests keep their order, and
  `push_one_frame_to_inflight` routes it with the value as `bulk_value`, like a
  small value-separable request. The value is fetched before the authz gate runs
  (as a small stream frame is read whole before it); the decoder's frame limit
  covers the whole value, so an unauthenticated client of an authz cluster is
  still held to 1 MiB.
- **Replies**: `MSG_GET` / `MSG_BATCH_GET` from `serve_get_local` are
  re-encoded by `AmOut::reframe` when a value is 64 KiB or more.
- **The log stream**: appends to the extent nodes go the same way from the
  stream client (`send_prepared`), with the payload's crc32c in the ctrl, which
  the extent node checks. The WAL batch's crc is extended record by record as
  the batch is encoded (`wal_record::encode_batch`, which decides both what is
  sent and what is hashed; in `spawn_blocking` for a big batch), so nothing
  rescans the batch on the partition thread. An SST's crc is computed by
  `SstBuilder::finish` (`BuiltSst::crc`), which flush and compaction both run
  in the blocking pool, so the P-sst thread does not scan it either; reads of log values from the extent nodes come back
  as frame values into the read loop's pool buffer.

### `MSG_BATCH_GET` (0x5B) — server-batched Get, values out of the payload

Request is `BatchGetReq { part_id, region_epoch, direct, items: [{key, offset,
length}] }`. `handle_batch_get` loops `get_value` per item, then answers with
`BatchGetCtrl { message, statuses, value_lens, positions }` in the CRC'd ctrl and
every found value concatenated in the frame's raw tail, each still its own iovec;
with `direct`, an item answered with a position (see "Values or positions")
has status `BATCH_GET_POSITION` and its `ValuePosition` in `positions`, a large
one with no position `BATCH_GET_DECLINED`. The
batch budget (`batch_get_budget_exceeded`) counts the positions' bytes too. `get_value` already returns a `Bytes` (a VP read aliases the pool
buffer), so the inline form's `v.to_vec()` was pure loss, and so was everything
after it: two copies through `rkyv_encode`, another when `Frame::encode` builds
the wire buffer, and a CRC pass over all of it, because a normal response frame
protects its whole payload.

Served on the ps-conn task next to `MSG_GET` (`serve_get_local`), so a batched
read no longer queues behind the single-writer group-commit actor — which is where
the inline form (0x54, deleted in wire v33) ran. Measured on a 41-query
search workload over a 5164-chunk corpus: -7.5% end-to-end wall clock over loopback
TCP, where the batched read is only part of the work.

One reply now contributes N buffers to the connection's `tx_bufs`, so every reply
path segments at IOV_MAX (the batched drain, the depth-1 fast path, and the EOF
drain — the last collects EVERY remaining reply at once and is the widest
`tx_bufs` a connection ever builds) (`autumn_rpc::client::write_vectored_chunked`): the kernel
rejects a `writev` by iovec COUNT no matter how few bytes it carries, and that
rejection kills the writer. Before this, a reply contributed at most two buffers
and the cap was unreachable.

For ≥ 64 KiB reads where each value needs its own dest, callers still use the
client `get_many_into` (per-key `MSG_GET` into caller-owned dests, fan-out via
`fan_out_collect`).

## Leases issued by this partition (`lease/`)

A partition issues the leases whose names fall in its range (`lease_rpc.rs`:
`MSG_LEASE_ACQUIRE` / `RELEASE` / `HEARTBEAT` / `POLL`), and answers other
partitions about them (`MSG_LEASE_VALIDATE` / `INVALIDATE` /
`INVALIDATE_RANGE`, below). The fs layer holds them
(`autumn_fs::ino_lease`), and writes are checked against them ("Writes under
a lease").

- `registry.rs` is the table, pure: modes READ, WRITE, STABLE, REPLACE,
  EXCLUSIVE, DIR_MUTATE, DIR_DELEG and `CLASHES[requested][held]`, each cell
  `Compatible`, `Deny`, `Recall` or `RecallIfForced` (WRITE against WRITE).
  Recall is only for what a holder can give back unseen: a DIR_DELEG, by
  DIR_MUTATE or EXCLUSIVE. Everything else that clashes is refused (a
  DIR_DELEG over DIR_MUTATE holders too: the asker backs off). A writer-slot
  change (WRITE, REPLACE, EXCLUSIVE, DIR_DELEG) is decided there as a
  `Pending` record; readers, STABLE readers and DIR_MUTATE holders
  (`Entry.mutators`) live in memory only. A DIR_MUTATE is granted at the
  name's version and moves nothing; a new holder of the writer slot moves the
  version, which fences the DIR_MUTATE holders' late writes. A Hold drops its
  holder's own DIR_MUTATE, a Revoked drop the deposed holder's, and a
  DIR_DELEG holder asking DIR_MUTATE is answered without one (its delegation
  admits its writes), so a delegation never has a DIR_MUTATE of its own
  holder beside it to refuse the EXCLUSIVE that recalls or settles it. A new
  DIR_MUTATE holder waits, like a new writer, until no data partition can
  still accept writes on a word given for an older version (the deposed
  delegation's): its validators on an older version, and after an open the
  broadcast (an earlier instance's words are in no validator); words for the
  current version do not hold it back. A DIR_DELEG holder's DIR_MUTATE is a
  renewal.
- `service.rs` serves the requests on the connection task, like a read: the
  decision is made under one borrow, and a record it needs is queued with
  `lease::queue` into `PartitionData.lease_writes`, which `take_queued_writes`
  moves into the pending writes with GC's relocations. The items of one
  request run together, so their records ride one group commit.
- The record is `OP_LEASE` (0x09): key = the lease name, value = the change,
  encoded once when queued. Phase 1 writes it with no range check and no
  in-flight key, and it never enters the memtable (`wal_only`); Phase 3 decodes the same
  bytes with `lease::decode`, applies them and answers the waiting request
  with the name's version. The replay uses the same `decode`.
- A grant's version is its record number (`rec = ++seq`); a mode change of
  the same holder keeps it; a drop sets the version to its record number.
  A reader is answered the version as a hint.

INVARIANT: lease records commit in record-number order. A record is decided
and queued under one borrow, `lease_writes` and the pending writes are FIFO,
and Phase 3 runs in launch order. The replay skips every record at or below
the checkpoint's `applied_rec` (the checkpoint already holds it); a record
committed after one with a higher number would be skipped and lost. A record
that fails is not in the log and leaves a gap, which is harmless.

A name with a record in flight is busy: its turn (`TurnGuard`) rides in the
record's responder and ends however the record ends — applied, failed, or
dropped with the write loop — waking the requests that wait for it. They ask
again, so a request never acts on a decision made before the record before it
landed.

INVARIANT: no write under a name is admitted while a record that changes its
version is in flight (`Turns.fencing`: a drop, a Hold for a new holder; a mode
change of the same holder keeps the version and does not fence). Admission is
in memory and the record takes effect only at Phase 3, while a DIR_MUTATE is
granted in memory the moment a drop applies; without the fence a write
admitted between the drop's decision and its apply could land after that
grant (an old delegation's intent record the new holder's read missed).
`writes_wait_for_a_record_that_changes_the_version` (red without the fence).

- **Checkpoint**: `TableLocations.leases` (`LeaseCheckpoint`: writer slots,
  `seq`, `applied_rec`), taken by every publisher under the borrow that takes
  the tables (`snapshot_log_state`). Lease records count as dead WAL after a
  flush like any other record.
- **Recovery**: every loaded checkpoint record is restored, keeping the names
  in the partition's range (a split child keeps its half, a merged open takes
  both sides'); the replay applies `OP_LEASE` records above `applied_rec`,
  outside the seq dedup. When the partition is reachable (registered with
  the manager, `lease::start`) numbers continue above everything seen,
  restored writers get a full TTL from then however long the replay took,
  the expiry scan starts, and the grace starts (`--lease-grace-ms`, 6 s): no
  WRITE or EXCLUSIVE on an existing key, an upgrade included, so readers that
  held a name before the open (memory only, lost) can register again. Whether
  the key exists is looked up only for such a request inside the grace. A
  forced acquire waits out the grace whatever the key.
- **In-place split**: the left side keeps its table and drops the names now
  outside its range; the right child opens from the freeze checkpoint.
- **Freeze, and a split while a request waits**: while the partition is
  frozen for a split or merge no grant is made and no writer slot released
  (`LEASE_UNAVAILABLE`; the client asks again), and nothing is decided for a
  name no longer in its range (`still_ours`). Both are checked under the
  deciding borrow on every pass, so a request that waited is checked again.
  A record queued before the freeze and taken during it is refused the same
  way. Giving a reader back changes memory alone and is done while frozen
  (a `with_value` miss must not leave a reader behind); heartbeats and polls
  go on, so holders keep their deadlines; the expiry scan pauses.
- **Waiting**: a condition that clears within 100 ms (`HOLD_UP`) is waited
  for; otherwise `LEASE_REVOKE_PENDING` with `eta_ms`.
- **Recall** (`Registry::recall`): the first request that recalls tells the
  holder (`EVENT_WILL_REVOKE_IN`); the holder is deposed at the first request
  after `--lease-revoke-grace-ms` (5 s): a drop record, then the grant. The
  request waits on the partition (`Acquired::Recalling`, `RECALL_PARK` 2 s,
  under the SDK's 5 s first-attempt timeout) and is woken when a drop applies,
  so a holder that releases in 20 ms gets its asker answered in 20 ms, not
  after the grace; past the park it answers `LEASE_REVOKE_PENDING` with 1 ms
  and the client asks again (`a_recall_answers_the_waiting_request_once_the_holder_releases`,
  red with no park and with no wake). The holder cannot undo a recall:
  renewing keeps it pending, and a mode change and its own STABLE are refused
  until it ends. It ends only with a release, an expiry or the deposition.
  One exception: a recalled DIR_DELEG holder that sends heartbeats naming the
  directory in `flushing` moves its deposition to a grace from then, up to
  `--lease-recall-cap-ms` (20 s) from the recall
  (`a_flushing_holder_holds_its_deposition_off_up_to_the_cap`); a forced
  WRITE's writer cannot. The SDK sends that heartbeat
  (`lease_heartbeat_flushing`).
- **A recalled directory is delegated to no one for a while**
  (`Registry::contended`, `--lease-deleg-contended-ms`, 30 s; 0 turns it
  off): a recall of a DIR_DELEG records the name, and until the window ends
  every DIR_DELEG request for it is `Conflict` — the holder's own renewal
  excepted (it still holds the writer slot). Nothing else is affected:
  DIR_MUTATE, WRITE and EXCLUSIVE are decided as before, and a client
  refused a delegation only loses the optimisation (the fuse client backs
  off and goes the stored way). Why: clients changing one directory in turn
  each took the delegation and were each recalled, 0.2-1 s a hand-over —
  four mounts making subdirectories in one parent ran 852 files/s delegated
  against 1268 undelegated. Every recall counts, an EXCLUSIVE's included (a
  settlement, a rename over the directory), so one of those also leaves it
  undelegated for the window; a delegation that merely lapsed does not
  (`tick`'s expiry is not a recall). The table is memory only (an open
  forgets it, so one more hand-over at most) and pruned by `tick`. Test
  `a_recalled_directory_is_delegated_to_no_one_for_a_while`; ablations red:
  not recording in `recall`, not checking in `acquire`.
- **`pending_suffix`**: after the grant the partition reads the keys under
  `name ++ pending_suffix` (`read_pending`: a range, then each value; at most
  `MAX_PENDING_KEYS`), so a key written before the grant is found. Any found,
  or the range not all in this partition (a split cut inside it:
  `pending_partial`), takes a grant other than EXCLUSIVE back (`give_up`) and
  answers `LEASE_SETTLE_FIRST`; an EXCLUSIVE grant stands and carries them.
  The fs layer names a directory's intent records this way. More keys than
  the limit read as partial too. What is known before the grant is answered
  before it, so nothing is granted and given back: a split range (any mode
  but EXCLUSIVE) and, for DIR_DELEG (whose grant and give-back are two
  records, each moving the version), keys already there; the read after the
  grant still decides. A renewal reads nothing, before or after: the holder's
  own pending keys would take its grant back.
- **`with_value`**: the key is read after the grant, so a change committed
  after it reaches the holder as an event; a missing key gives back
  everything the client holds on the name (for a writer slot, a drop record)
  and answers `LEASE_NOT_FOUND`. A read that fails answers
  `LEASE_UNAVAILABLE` with the grant standing; asking again renews it.
- **Expiry** (`lease::expiry_loop`, one task per partition, once a second,
  holds a `Weak`): a writer slot past `--lease-ttl-secs` (30) is dropped by a
  record (one that fails is found again next second), readers past theirs go,
  idle inboxes go.
- **Poll**: one parked poll per client; a newer one replaces it (the old one
  answers empty, `false` on its waker); an event wakes it (`true`). An inbox
  past 1024 events keeps one `EVENT_META_CHANGED`. An inbox is made by a
  poll and where a client starts to hold something or is told something (a
  reader's grant, a writer's applied record, a restored writer at the open,
  `EVENT_WILL_REVOKE_IN`), never while installing a record, so the replay
  leaves no old event in it; it goes once its client holds nothing, has no
  poll parked and has not been seen (made, polled, heartbeat) for a TTL. A
  writer deposed before its first poll finds the event when it polls.
- **Known limits**: a request queued during a graceful shutdown's drain waits
  for the partition thread to end; the client id is the client's own word
  (a capability holder that knows another client's uuid can poll its inbox
  or release its leases inside its own prefixes).

### Between partitions (`lease/peer.rs`)

M issues a lease; P holds data written under it. P will ask M whether a
writer's epoch is the writer's (`MSG_LEASE_VALIDATE`, Peer only) and accept
that writer's writes for `--lease-validate-ttl-ms` (5 s, below half the
lease TTL) on the answer (the asking side: "Writes under a lease"). M:

- **Proves it still owns its log before it answers** (`confirm_owner`): a
  `MSG_COMMIT_LENGTH` at its owner epoch to every replica of the extent its
  log worker appends to (`StreamClient::worker_tail` / `probe_tail_owner`;
  with no such tail it first commits a `LEASE_BASE` record, which makes the
  worker take one, a fresh extent born at this epoch if the tail is sealed).
  A takeover fenced at least one replica of that tail, and every extent
  allocated after it is born fenced, so a deposed instance gets
  `CODE_LOCKED_BY_OTHER` from some replica (a sealed extent answers OK at an
  epoch at or above its fence: the fence, not the seal, is what refuses).
  Every replica must answer OK, and the whole probe (tail, base record,
  replicas) is bounded at 2 s. A refusal or an unreachable replica answers
  `Unavailable` and then rolls the log through its worker (a damaged `.meta`
  refuses too, so a refusal is not proof of a newer owner: the rightful owner
  answers again on the new tail, a deposed one is refused the roll by the
  manager and reopens); a timeout, or a base record that did not commit,
  answers `Unavailable` only. One probe runs at a time; a request answers
  only from a probe sent after it arrived (`join_probe`). Nothing is written
  for leases until someone asks, so partitions nobody validates against
  write nothing. While frozen for a split or merge a validation answers
  `Unavailable` before any probe, and a refusal that lands after a freeze
  began does not roll (the freeze captured where the log ends).
- **Decides after the probe, under one borrow**: frozen → `Unavailable`, a
  name a split moved away → `FailedPrecondition` (never "invalid": P asks the
  new owner). A valid answer is recorded in the entry's `validators` under
  the P instance `(part, owner epoch)`, with the version and the time P's
  word has certainly lapsed (answer time + TTL + 500 ms).
- **Tells them to forget before the next writer**: a committed drop of a
  validated writer queues `Invalidation`s (`take_invalidations`, run after
  Phase 3), each sent in the background (`send_invalidations`) until P acks
  or its word lapses; an instance older than the one told answers
  `FailedPrecondition` (not an ack), a partition absent from a region table
  fetched after it last confirmed (merged away) counts as acked; absent from
  an older table it may only be too new for it, and is asked again. A grant to a new holder waits while the name
  has live validators: held once up to 100 ms for an ack (`gate_wait`), then
  `LEASE_REVOKE_PENDING` with an eta of at most 200 ms. An invalidation for
  an old version leaves a newer confirmation to the same instance.
- **After an open with leases issued before** (`applied_rec > 0`, so kvc and
  lane partitions never do this), tells every partition of its namespace
  (`{ns}/`, from its range; the whole key space when its range is not inside
  one) to forget what earlier instances confirmed (`broadcast_open`,
  `MSG_LEASE_INVALIDATE_RANGE`, on connections of its own); no writer slot is
  granted (renewals are) until all acked or the open is a validation
  lifetime old. The targets are the table the PS fetched before opening the
  partition: one created between that fetch and the end of the open is not
  told (accepted: it would also have to have validated with the previous
  instance in that window).
- **Routes** come from the PS's region sync (`PeerRoutes`, every region and
  its listener), shared with the partition threads.

P: `MSG_LEASE_INVALIDATE` refuses when this instance is older than the one
named, else drops the word and acks once the writes admitted on it are
answered; `MSG_LEASE_INVALIDATE_RANGE` the same for an older M instance
("Writes under a lease").

Not covered by a test: a real deposed PS refusing to confirm (the probe
refusal is tested by raising the tail's fence on the extent node), a probe
timing out, the re-check after the probe, the frozen roll-skip on its own
(the freeze test is red only with the pre-check removed too).

Residual: a region table served by a manager leader cut off from etcd (it
answers from memory for `--routable-stale-ttl-secs`) can lack a partition
split off since, which then reads as gone and its invalidation as acked;
it takes that stale leader, a split, a validation and a drop together.
A request may wait for the probe in flight, its roll and its own probe: P's
`--lease-validate-timeout-ms` (3 s) covers that.

- **A word given for DIR_MUTATE**: `validate` answers by `admits`, so a P is
  told a DIR_MUTATE holder's version is valid. A reopen broadcasts only when
  `applied_rec > 0`, and DIR_MUTATE writes no record, so the first validation
  on a partition that never applied one commits a `LEASE_BASE` before it
  answers (`a_reopen_forgets_dir_mutate_holders_and_the_words_given_for_them`,
  red without). A DIR_MUTATE that goes leaves no drop and no invalidation: a
  later writer grant waits for those words to lapse (5 s and a margin). The
  base is committed only when an item would be answered valid: with no record ever
  applied, only a DIR_MUTATE can be valid, so a partition that issues no
  lease still writes nothing.
- **Known limits**: a parked recall holds its connection's in-flight slot for
  up to 2 s, and its client asks again at once (16 slots a connection); a
  write refused during a version-changing record in flight is a final
  `CODE_FENCED` even when the record then fails (only the same client
  upgrading its own DIR_MUTATE reaches it); a DIR_MUTATE entry that went idle
  and is made again gets the applied record number, which can be the version
  an earlier holder had, so that holder's late write is admitted beside the
  new one: DIR_MUTATE writes are synchronous compare-writes, and only a
  version change (a delegation, an EXCLUSIVE) fences them; `flushing` names
  count only when the same heartbeat renews them (those passed authz).

Gates: names are checked as keys by `authz_check` (and an acquire by Layer
A); a poll needs a valid capability. Cost to the write path: one more op
compare per record in Phase 1 and Phase 3; a partition that issues no lease
pays a 1 s tick over an empty table.

Tests: `lease::registry::tests` (modes, versions, turns, force and a
deposition the writer cannot undo, grace, expiry, a full TTL from the open,
a restored writer hearing its deposition and no replayed event, restore and
replay with a record in flight at the checkpoint, a merge, poll),
`lease::tests` (codec),
`authz::tests::authz_check_gates_lease_names_and_polls`,
`layer_a_refuses_a_lease_outside_every_namespace`;
`crates/manager/tests/system_ps_leases.rs` (conflicts and events; writer
slots across a restart from the checkpoint and the log, the grace; a forced
deposition; a split; no grant or writer release while frozen, a reader given
back) and `system_ps_lease_expiry.rs`; `system_ps_dir_leases.rs` (DIR_MUTATE
writes on M and P fenced by a delegation granted after them, a recall
answered on the release, a deposition after the grace and after the cap
while flushing, pending keys and a cut range sending holders to settle, a
reopen forgetting DIR_MUTATE holders and broadcasting the words given for
them) and the directory-mode registry tests (the table cell by cell, the
in-flight fence, a holder's own DIR_MUTATE dropped with a Hold and with a
deposition and never kept beside its delegation, a new DIR_MUTATE waiting for
words on an older version, flushing up to the cap, DIR_MUTATE expiry);
`system_ps_dir_leases.rs` also covers a delegation settled first with no
grant, a renewal keeping it, and a truncated pending answer read as partial; `lease::peer::tests` (a probe answers only
requests that arrived before it), registry tests for validators, the gate and
the broadcast, and `system_ps_lease_peers.rs` (an ack lets the next writer
in; an instance that cannot be told holds it until its word lapses; a
partition gone from a fresh region table does not; a refused owner probe
answers `Unavailable` and the log moves; the first validation after an open
commits a base record and takes a tail, across two reopens; a frozen
validation moves nothing; only a partition that issued leases broadcasts,
and only to its namespace; after an open a writer waits out a partition on a
gone PS), `lease::peer::tests` (an older table cannot call a partition
gone).
Ablations red: replay skipping lease
records, a checkpoint without the table, no grace at open, no expiry scan, a
`with_value` miss not given back, no deadline reset at the open, a renew, a
mode change or its own STABLE undoing a deposition, no inbox at the open, an
inbox made while installing (old events), an inbox gone before it was seen
for a TTL, replay starting at the checkpoint's `seq`, a restore overwriting
`seq`, a reader release refused while frozen, no invalidation sent, no
validators gate, no owner probe, no roll after a refusal, broadcasting
without having issued, no broadcast gate, an older P instance acking, a
gone partition not counted as acked, no base record, the namespace rule,
the freeze pre-check and the frozen roll-skip together. Not covered by a test: the
re-check of a request that waited across an in-place split, and the refusal
of a writer release decided while frozen (a record that reaches the write
loop while it is frozen is refused there too; the decision-time check is for
a record the loop takes only after the split unfroze).

## Open-tail size probe for the cluster overview

`background_maintenance_loop` refreshes `PartitionMetrics.open_tail_bytes` — the
Σ committed length on the partition's log/row/meta OPEN-tail extents — which
`report_load_loop` ships in `PartitionLoad.open_tail_bytes`. The manager adds it
to its authoritative sealed-length sum for the overview `live_size` (an open
extent's manager `sealed_length` is 0, so an all-open-tail partition would render
0 B without this). The refresh:
- runs at loop top, throttled to every 30 s;
- is **DETACHED** (`compio::runtime::spawn(...).detach()`) and guarded by an
  `open_tail_probe_inflight` CAS — it does `commit_length` on each of 3 stream
  tails (up to 15 s worst case) and must never stall the shared GC/compaction task;
- stores the sum ONLY if all 3 probes succeed (a partial sum would misreport);
  keeps the prior value on any error; 0 until the first success;
- uses `StreamClient::open_tail_committed_len` (NOT `commit_length`), which
  returns 0 when the tail is SEALED — a sealed tail's length is already in the
  manager's sealed-length sum, so counting it here would double-count.

INVARIANT: the probe must stay off the maintenance task's critical path (detached
+ in-flight-guarded) — a blocking `commit_length` here would gate GC/compaction on
manager/replica latency. Do not confuse `open_tail_bytes` with the sibling
`size_bytes` gauge: that one is LSM-RESIDENT bytes (Σ SST len + memtables),
refreshed every 30 s from `lsm_resident_bytes()` and 0 until the first refresh
after open — and it is the input to the manager's hard split trigger
(`--split-lsm-hard-bytes`), which counts only what a key-range cut actually halves.

### `open_tail_dead_bytes` — WAL debt GC cannot take yet

`gc_debt_bytes` and `PartitionMetrics.open_tail_dead_bytes` split the log's
dead bytes (overwritten/deleted large values, plus the WAL records already
flushed — see "Discard map") at the replay floor the punch guard uses
(`effective_replay_floor`: the MIN over SST vp_heads raised to the durable
checkpoint cursor; `split_at_replay_floor`). Before the floor is debt; the
floor extent, everything after it and the open tail are `open_tail_dead_bytes`
(the name is older than the replay window joining it; renaming is a wire
change). The two are DISJOINT and sum to every dead byte, so the manager's
`Σ(gc_debt + open_tail_dead)` (`ClusterDfResp.logical_wal_debt`, `autumn-op
df`) and `est_live` are unchanged by where the floor sits.

Why the floor and not "sealed": the floor extent and the extents after it are
replayed on reopen, so GC refuses them. Counted as debt, they made the advisory
dispatch a GC that answered "no eligible extents to reclaim" every cooldown
(#1367: 5.24 GiB on the replay-start extent). They become debt once a flush or
a compaction moves the cursor past them. Load-bearing:
- DERIVED each GC tick from already-persisted SST discard maps — not a bespoke
  counter, so it survives restart exactly like `gc_debt` with zero write-path
  cost.
- Refreshed BEFORE the `extent_ids.len() < 2` gate in BOTH the `Sel::GcRecv` and
  `Sel::GcTimeout` paths — the all-open-tail case has a SINGLE log extent and
  would skip the gate, so a gate-gated refresh would leave it 0 exactly where it
  matters most.
- The `<2`-extent early exits also store `gc_debt_bytes = 0` (no sealed prefix ⇒
  no debt) so a GC-reclaimed-to-one-extent partition doesn't leave stale
  debt inflating `logical_wal_debt`.
- `crates/manager/tests/system_gc_debt_replay_floor.rs` (a protected floor
  extent's garbage reported as `open_tail_dead`, then as debt once the cursor
  moves; red when split at the tail), `background::wal_debt_tests`.

## Memory tier (`mem_tier.rs`) — optional, write-behind

`--mem-tier-bytes N --mem-tier-prefix kvc/` (both needed; off by default). A
put of a covered key (`MSG_PUT`, any size up to the 64 MiB
value cap; unfenced) is held in DRAM by the partition's write actor,
answered OK at once and its log append queued behind (`mem_tier_put`, after the freeze and
epoch/range checks, so it keeps arrival order with deletes and conditional
writes of the key). A batched put (`MSG_BATCH_PUT` — what
`put_many` / `BatchClient.put_from` send for values under 64 KiB) is held
as a whole (`mem_tier_batch_put`): only when every op passes the same checks,
answered with every op OK; any op that does not sends the whole batch down the
durable path. A batch whose total charge could not fit even with this shard
emptied (`MemShard::could_fit`: the budget minus what the other partitions
hold) goes durable before evicting anything, as a single insert does; one
refused partway anyway first takes back the ops this batch already put in —
until the durable write landed they would be read, and that write can still
fail — then goes durable. Before inserting, `can_admit` checks that the room
left plus the entries below the batch's deepest value covers the whole
batch, so a batch that will be refused evicts nothing. Its values are
inserted in order and make room only below their own priority, so a value
never evicts a shallower one of its batch (sglang sends pages in order).

Size is left to the budget: every covered write is held unless it would only
evict better entries, and eviction frees bytes. A partition whose range holds no covered key (`MemShard::overlaps`)
skips the tier before decoding anything; in one that does, a put or batch that
is not held has its ctrl decoded twice (the values stay in the tail). A held
value is copied out of its receive buffer (so it pins no connection
decoder's allocation) into memory of the tier's own; see "Value memory". A write
under a lease is never held, nor one behind a write held for its lease's word:
their admission is the durable path's. A put or batch whose key
has an older durable write queued or in flight (`pending`, `inflight_write_keys`)
is written durably behind it — held, it would be dropped when the older write
landed and reads would go back to the older value.
Reads look in the tier first: `get_value_inner` (GET, batched GET, redirects,
`compare`) and `lookup_live` (HEAD, presence checks) — a hit is shaped as an
inline memtable hit, so a redirect request gets the value inline (a batch
redirect declines one of 64 KiB or more, see "Direct reads" below).

- **Write-behind**: after the reply, `write_behind` pushes the value's own
  log append into `pending` (the tier's `Bytes`, so neither a second copy
  nor the receive buffer is kept; responder `WriteBehind`, which answers no
  frame and counts a failure). The entry is dirty until `applied` sees that
  append land: out of `order`, so not evictable, and `could_fit` counts it as
  taken. The budget therefore bounds what is acknowledged but not on disk, and
  a tier full of dirty entries sends puts down the durable path, whose reply
  waits for the log. The other backpressure is the group-commit cap: the loop
  stops reading requests while `pending` holds `max_write_batch()` of them.
  `applied` on a dirty, unsuperseded entry can only be its own append: a put
  that finds an older write of its key queued or in flight goes durable, and
  every later durable write of the key supersedes; a batch with a key twice is
  not held (its first append would clean the entry holding the second value).
  Write-behind appends hold no connection slot, so one connection can fill
  `pending` to the group-commit cap (3072 by default; durable puts held a slot
  each, about 4 per connection), and the old per-put scan of it was O(cap):
  it is a `PendingWrites`, which with the tier on counts
  the keys it queues so "a write of this key is queued" (every held put and
  batch, every conditional write) is a hash lookup, not a scan. Without the
  tier it counts nothing (no hashing on the write path) and a conditional
  write scans as before. The PS write-latency
  histogram counts write-behind appends too, though their writers were
  answered at once. Landed, the entry is a
  clean copy, and eviction, split, merge, move and restart lose nothing; a
  crash or reopen before it lands loses it (a key with an older durable
  value reads that). An append whose batch failed before anything was sent
  is not answered but parked in `PartitionData.write_behind_retry`;
  `requeue_write_behind` moves it back into `pending` at the next write
  request, a freeze drain and the shutdown drain, if its entry still
  `awaits_append` it (dirty, not superseded, the same bytes: a newer write of
  the key queued or landed since makes it obsolete, and appended after that
  write it would read as the newer value). It rides along with real traffic
  rather than relaunching itself, so a log that keeps failing that way does
  not spin the loop (`write_behind_retried_total`) — except while a freeze
  drain waits: then it is relaunched every round, and the freeze cannot
  complete until it lands (or its TTL ends the freeze). A retry dropped
  because a newer write superseded it while its entry is still dirty (that
  write may have failed too) counts in `write_behind_failed_total`. A retry
  that fails unsent again during the shutdown drain stays parked and is
  dropped with the shard, uncounted. An append that failed
  after being sent (the partition reopens) is lost with the shard
  (`write_behind_failed_total`). Was memory-only until the user asked for this: the
  measured write gain (UCX 2.76→8.65 GB/s) came from skipping the log, so
  sustained writes are log-bound again; the tier now absorbs bursts and
  serves reads.
- **Budget** is per PS (atomic, shared by its partitions); each partition owns
  its shard on its own thread (no lock). A shard evicts only its own entries;
  an insert that cannot fit after that takes the durable path, and the value
  held for the key (if any) stays served, marked, until that write lands. So a
  partition that filled its share and went idle keeps it; the others write
  durably once the PS budget is full (`refused_total` grows; a batch sent
  durable whole because it could not fit is not counted there).
- **Eviction** goes by `priority = last read or write − evict_rank ×
  --mem-tier-rank-us` (default 250 µs), lowest first, in a
  `BTreeSet<(priority, slot)>`. Rank 0 is plain LRU. The writer sets the rank
  (`PutReq::evict_rank`, `BatchPutOp::evict_rank`, wire 87); the KV-cache
  adapters give a page's position in its prefix in tokens (sglang: (pages
  before the batch + page index) × page_size; vLLM: the prefix length). A hit
  is a run of consecutive pages from a prefix's start, so a prefix must lose
  its tail first: the pages of one hit are read together and the deeper go
  first; a chain written over several batches, or extended by a later turn,
  keeps its head although the head was written earlier (LMCache #4867 is the
  same bug in a group/batch LRU; the old group CLOCK had it too:
  `a_chain_written_in_two_batches_loses_its_tail_first`, red with rank_us 0).
  One sglang batch is 128 pages × 64 tokens = 8192 tokens = 2 s at the
  default. Pages of 64 KiB and up arrive as separate `MSG_PUT`s, each stamped
  on arrival, so the tail-first order within a batch holds while the batch
  takes less time to write than its rank span is worth (here 2 s; a 128-page
  sglang batch of 512 MiB per rank was written in ~0.2 s); slower than that,
  later pages outrank earlier ones. A rank converts to bounded time: an entry untouched for an hour
  goes before one written now 100K tokens deep (25 s). A write counts as a use
  (LRU's insert-at-newest; the CLOCK rule "a write sets no bit" has no
  counterpart).
- **Measured** before write-behind, on the memory-only tier (sglang Qwen3-VL-32B TP4 ×2, 24 GiB tier, 16 two-turn
  conversations ≈ 54 GB of KV; the second instance asks every turn 2 newest
  first): 86–88K of 208K prompt tokens hit from the tier — the newest 5 whole,
  the next 3 partly (11520, 7680, 1984: heads kept) — against 0.8–27K with the
  group CLOCK, which in one run had evicted the newest five whole.
- **Admission**: making room evicts only entries of lower priority than the
  new value; when that is not enough the value is refused and written
  durably (the held value of its key, if any, is marked and served until that
  write lands). Evicting a better entry for a worse one only made the worse
  one go next; and a batch's values, equal in priority, never evict each other
  (they did, with ≤, and a batch "held" whole was mostly gone at once).
- **Layout**: a slab. `slots: Vec<Option<Slot>>` + `free` (slot indices
  reused), `index: hashbrown::HashTable<u32>` (slot index, hashed by the key
  the slot holds — the key is stored once), `order` as above. The mutable part
  sits in a `RefCell` because a read reorders too (reads borrow
  `PartitionData` shared; a shard is touched only by its partition's thread).
  An entry is charged `key + value + 128` (`ENTRY_OVERHEAD`: slot ~90 B,
  index and order ~30 B, the key's allocation). Removal (delete, rewrite,
  applied, discard) leaves nothing behind.
- **Value memory.** A value of `BULK_MIN_BYTES` (64 KiB) and up is copied
  into the PS's `autumn_transport::Arena` (registered 256 MiB chunks made on
  demand up to `--mem-tier-bytes`, outside the regpool cap and budgets) and
  held as a `RegBytes` with its chunk's memh. `insert` returns the held value
  and its write-behind append is that same value, so the append to the
  extent nodes carries the memh too; a hit keeps it through
  `get_value_inner` / `resolve_value`, so `MSG_GET_AM` sends it by
  rendezvous with no staging copy. A smaller value is held on the heap, where
  it takes no whole 4 KiB arena unit; a `MSG_GET_AM` of one from 515 B up is
  still staged (transport CLAUDE.md, "UCX is never handed memory"). The arena
  can run out before the budget (unit rounding, the last partial chunk,
  fragmentation); `insert` then evicts clean arena entries below the new
  value's priority (heap entries free no arena room) and refuses (durable
  path, budget given back) when none is left. `can_admit` checks the budget
  only, so a `MSG_BATCH_PUT` with values of 64 KiB and up can evict on its
  first ops and then go durable on the arena; the SDK sends such values as
  single `MSG_PUT`s. Arena chunks are never unmapped, and under UCX each is
  pinned whole when made: after large values the tier's memory stays at up
  to `--mem-tier-bytes` (rounded up to 256 MiB) whatever it holds later, and
  a new chunk's mapping and registration (tens of ms) runs on the partition
  thread that needs it, at most once per 256 MiB. Measured (UCX, one host,
  `BatchClient.get_into` of 256 pages of 2 x 8 MiB from the tier, kvc's 16
  partitions, alternating builds, before write-behind): PS CPU per 64 GB read
  11.0–12.6 s -> 0.15–0.31 s, read 39.8–41.4 -> 42.3–43.0 GB/s. All keys in
  one partition: 8.7 -> 8.8 GB/s, so one partition's reads are not bound by
  the copy.
- **Durable writes of a held key** (delete, conditional write, fenced put, a
  put or batch that was not held) mark the entry superseded
  when queued (marked after dispatch over what the enqueue appended to
  `pending`; conditional writes by key); `finish_write_batch` drops a marked
  entry once a write of its key reaches the memtable. A read therefore never
  falls back to a value older than the held one; a later memory put clears
  the mark. A GC relocation never drops an entry: it rewrites the key's
  current value, and `finish_write_batch` skips `applied` for it.
- **Direct reads.** A held value has no extent to point a client at, so
  `get_value_inner` returns the value itself; a `direct` `MSG_BATCH_GET`
  declines one at or past the bulk cut (`BATCH_GET_DECLINED`) and the client
  reads it with its own `MSG_GET`, concurrently with the other items. Gathered
  into one reply (the old redirect's rkyv reply), 36 held 33 MiB layers of one
  vLLM request took 7.0 s; read on their own, 0.5 s.
- Not covered: RANGE does not list a held key until its append lands.
- Metrics: `autumn_ps_mem_tier_{bytes,capacity_bytes,dirty_bytes,hits_total,
  inserts_total,refused_total,evicted_entries_total,evicted_bytes_total,
  write_behind_failed_total,write_behind_retried_total,arena_bytes}`.
- Tests: `mem_tier::tests` (LRU at rank 0, a chain written in two batches
  losing its tail first, a later turn keeping the first turn's head, a cold
  shallow entry going before a fresh deep one, a worse value not evicting
  better ones, a batch not evicting itself, nothing left behind by removals,
  refusal, expiry, supersede-then-apply, budget returned on drop, a dirty
  entry not evicted until its append lands, dirty bytes returned by every
  removal; ablations red: rank_us 0, evicting regardless of priority,
  evicting equal priority, dirty entries in the eviction order);
  `pending_writes_counts_the_keys_it_queues`,
  `an_entry_awaits_only_its_own_unlanded_append`;
  `crates/manager/tests/write_outcome_settled.rs`
  `a_write_behind_that_failed_unsent_is_appended_again` (red when dropped);
  `crates/manager/tests/mem_tier.rs` (held is read off the PS counters; a
  batch with a repeated key not held (red without the check);
  evicted and held values read back after a restart, red without the
  write-behind push; durable
  fallbacks back, a durable write replacing the held value, delete, TTL,
  conditional write, the least recently written going first, a put and a
  batch ranked below everything held written durably while the same at rank
  0 is held, a held put behind an
  older durable write of its key written durably, a held bulk value declined
  by a batch redirect and still read whole; ablations red: no drop on
  apply, GET or presence lookup skipping the tier, no older-write check, the
  held value inlined).

## Read Path: Get

```
Get(key, part_id):
  1. Check key is in_range
  2. lookup_in_memtable(active, key)
  3. For each imm (newest first): lookup_in_memtable
  4. For each sst_reader (newest first):
       may_contain? (key inside the table's range, then bloom) →
       find_block_for_key → scan block
  5. If found:
       op == 2 → NotFound (tombstone)
       expires_at > 0 && expired → NotFound
       op has OP_VALUE_POINTER → resolve_value (read from log_stream)
       else → return raw value
```

`SstReader::may_contain` checks the key against the table's smallest and
biggest user key before the bloom filter (two comparisons on resident
MetaBlock state). The bloom passes 1% of absent keys, so with N tables newer
than a key's home (or N tables for a missing key) a get pays about N/100
extra block reads. When keys arrive in order each table covers its own slice
of the key space and the range check drops those reads to ~0; with random
keys every table spans the space and nothing changes. Both production point
lookups (get, GC liveness) go through `lookup_in_sst_via`.
`reader::window_tests::a_key_outside_the_range_is_skipped_even_on_a_bloom_false_positive`
(red without the range check).

### A memtable hit shares the value

`MemEntry.value` is a `Bytes` with an allocation of its own: Phase 3 copies a
received value in once (`Bytes::copy_from_slice`, so the memtable never pins a
connection's receive buffer), recovery's replay hands its decoded `Vec` over,
and a hit clones a reference. It was a `Vec<u8>` cloned on every hit, a
malloc and a copy of the whole value: ~6.5% of the PS's samples serving 4 KiB
reads from the memtable (TCP, 8 partitions, 16 x depth 8, bpftrace). One run
each, alternating builds, write 5 s so the read set stays in the memtable:
1.070M -> 1.101M reads/s at the same PS CPU (partition threads saturated).
A flush still copies each value out (`snapshot_sorted` builds `IterItem`s
with `Vec<u8>` values).

### SST on-demand paging + bounded block cache

`SstReader` does NOT keep SST bytes resident: production readers (flush / compact
/ recovery) are PAGED — only MetaBlock state stays in memory; data blocks are
fetched on demand from row_stream through a bounded `BlockCache`
(`--sst-block-cache-bytes`, default 512 MB, CLOCK eviction; keys =
`(extent_id, abs_off)`; NO compaction invalidation needed — extent ids are never
reused, stale entries age out). The cache is owned by the `PartitionServer` and
shared by every partition it opens — NOT a process-global: `(extent_id, abs_off)`
is unique only within ONE cluster, and a PS serves exactly one. (Production has
one PS per process, so this is the same single cache either way; what it rules
out is a harness running several in-process clusters aliasing each other's
blocks — which silently served one cluster's data to another.) Recovery opens SSTs from the META TAIL ONLY
(last-4-bytes → meta region) and the WAL replay streams in 64 MB chunked-carry
(`decode_records_chunk`), so restart RSS = replay-window bound, dataset-independent.

**A cache miss is a bulk read** (`read_value_owned`, an exact `MSG_READ`),
falling back to `read_bytes_from_extent` for whatever the bulk path declines
(an EC block across two shards or on a Suspected shard's node, a stale layout,
failed replicas); an EC block inside one data shard is a bulk read of that
shard. The block travels as the frame's value, so
no frame CRC covers it — the block's own CRC32C, checked on decode with a reread
from the other copies, is its integrity check (the `autumn-rpc` CRC rule). The
copy path put the block in ctrl, so the same bytes went through two CRC passes.
**On TCP the block lands in the memory the cache keeps**
(`read_value_owned` → `ConnPool::call_into_owned` → `RpcClient::call_into_owned`):
the block's `Vec` belongs to the receive, so the value is put there once and
nothing is copied out of a pool buffer afterwards. On UCX the reply still goes
to a pool buffer and is copied out, because that memory is registered and a
fresh `Vec` per miss is not ("UCX is never handed memory to register itself").
**That copy lands on the HEAP** (`Bytes::copy_from_slice`), never in the PS's
arena, and that is a rule about what a block IS: a container, not a value.
Nothing ever hands a block to the transport. The only thing that leaves a
cached block is one entry's value, at most `VALUE_THROTTLE` (4 KiB) — under
`BULK_MIN_BYTES`, so it rides the stream, where `ucx_send_staged` copies every
part into a slab of its own and sends THAT slab's memh without ever reading the
source's (transport CLAUDE.md, "Stream sends leave from the registered pool").
A bigger block changes nothing there: it puts more 4 KiB entries in one
container, it does not make the thing sent bigger. `DecodedBlock.data` is
therefore a plain `Bytes`. The one path that WOULD read a block's memh is
`MSG_GET_AM`, which sends a value of any size as an active message and attaches
whatever memh it carries — so a block in the arena would save one ≤ 4 KiB
staging copy there, on the reads the SDK issues through `get_range_into_raw`,
and nothing on every other read.

An earlier version of this did hold blocks in the arena. It cost the arena's
4 KiB granularity on a ~62 KiB block, an arena mutex per miss on the partition
thread, and half the arena that SST building wants — for a memh nothing reads.
The rule it broke is the one `mem_tier.rs::hold` states in three lines: the
arena is for a value that leaves WHOLE (a memory-tier page of 64 KiB and up, an
SST segment); a smaller value, or anything only ever sliced, stays on the heap.
Same for the memtable, whose `MemEntry.value` is heap `Bytes` for the same
reason — a 4 KiB memtable hit is copied at the send too (`MSG_GET_AM`
excepted, above).

So the cache is heap memory bounded by `--sst-block-cache-bytes` alone, and the
PS's arena (`--sst-arena-bytes`, `new_sst_arena`, `PartitionServer::sst_arena`,
handed to builders by `sst_arena_handle`) serves SST building alone ("SST
segments"). They no longer compete, which is most of what made the arena hard
to size. Chunks are 256 MiB, made on demand, never unmapped, pinned whole under
UCX, OUTSIDE `--ucx-regpool-cap-bytes` and its budgets;
`autumn_ps_sst_arena_used_bytes` is what is handed out,
`autumn_ps_sst_arena_mapped_bytes` what has been mapped.

A block holds at most 64 KiB of entries plus its footer (entry offsets, count,
CRC), so a block of 4 KiB values is ~62 KiB. That is UNDER TCP's
receive-into-pool threshold, so the frame is decoded whole either way and the
copy the owned path removes is the SECOND one — pool buffer into the cache —
not the decoder's (`finish_into_dest_from_frame` puts the decoded value
straight into the block's memory). Measured (TCP, 8 partitions, 16 x depth 8,
4 KiB, compacted before the read, 12 s of PS stacks): the memcpy under
`sst_lookup_paged_retry` — the copy out of the pool buffer — is 8.8% of PS
samples on the pooled path and GONE on the owned one, read_loop's own memcpy
4.9% → 11.1%, so the decode copy is what is left, and the pool buffer's
acquire and drop (0.96%) go too. Throughput and PS CPU per read are unchanged
(306.0K vs 302.6K reads/s, 22.8 vs 22.6 us): 58-62% of the read's CPU is the
syscall, and the box was not PS-bound. A value the memory cannot take is
received into a pool buffer and copied in, which a block read cannot reach —
it asks for exactly `block_len`. The fallback copy path
(`read_bytes_from_extent`) copies its reply too: it hands back the received
value, which can share an allocation with other frames. The gain below is the CRC pass. The bulk path never hedges
(`autumn-ps --read-hedge-ms`, off by default); the copy path does.

What a miss costs is what separates a flushed 4 KiB read from a memtable one.
Same 4 KiB keys, TCP, 8 partitions, 16 x depth 8, uniform: a set that fits the
512 MB cache reads at ~83% of its memtable rate (1.44M → 1.16-1.23M ops/s);
a 1.6 GB set (33% hits) at 12% (1.39M → 0.17M), every partition thread
saturated: a miss fetches the whole ~64 KiB block for one value, ~65 us of
partition-thread CPU, 43% of it CRC. Dropping the frame CRC lifted that set to
0.225M (p99 2.0 → 1.13 ms, alternating builds) and left the in-cache set
unchanged; the remaining cost is the receive (~31%) and the block's CRC
(~26%), which scale with the block size.

INVARIANT: the replay chunks MUST use
`StreamClient::read_committed_bytes_from_extent` (committed-clamped), never the
plain explicit-length read — a replica's file legitimately holds speculative bytes
past `sealed_length`/min-commit, so a plain read ingests un-committed bytes and the
next chunk trips `StaleVpOffset`, permanently wedging the partition open.

Invariants:
- Point lookups go through `lookup_in_sst_via` (async): callers SNAPSHOT
  `Arc<SstReader>`s + stream_client under the borrow, DROP it, await, re-borrow.
  `lookup_in_sst` (sync) serves resident readers only and ERRORS on paged ones —
  never silently misses.
- Iteration is ASYNC (`AsyncTableIterator` / `AsyncMergeIterator`, fetch blocks on
  demand). `FetchMode::Cached` (range — per-block via the PS's BlockCache) vs
  `FetchMode::Window(8MiB)` (do_compact / split unique_user_keys — sequential bulk
  windows BYPASSING the cache, scan-resistant; one RPC per window; peak read memory
  = inputs × one window). The async API returns Result — a block-read error ABORTS
  the compaction (never silently truncates merge output). The sync
  TableIterator remains for Resident-only test use (builder round-trips).
- Diag seq_opt/fullscan report miss on paged readers (diagnostic-only).
- **A block that fails to decode (its CRC32C, or its structure) is read again
  from the other copies** (`SstReader::reread_block`), on both paths: a cache
  miss in `read_block_via`, and a block in a compaction/split window (the
  window is one read of one copy). `StreamClient::read_range_copies` returns
  every independent copy of the block's range — each lit replica, or for an EC
  extent one reconstruction per covering data shard with that shard left out
  and its node not asked — and the first that decodes is served (and cached,
  on the cached path). Replicas of a SEALED extent whose copy failed while
  another passed are reported in the background (`report_rotted_row_copies`,
  the partition's row stream, same fencing and evidence as the WAL replay's
  A5); an EC culprit is only logged — its node's scrub reports shard rot. No
  copy decodes → the first error, with what the others said. Why: nothing on
  the hot path checks a checksum sidecar, so a rotted row copy is in service
  until a scrub finds it (a week, on the policy), and a read that returned
  the CRC error instead turned rot on one copy into failed reads for every key
  in the block. Healthy reads pay nothing new (the CRC was always computed).
  Regression: `crates/manager/tests/system_sst_block_rot.rs` (replicated get +
  isolation, EC get, compaction window). Accepted limits (failure path only):
  the copies are read together and the reread waits for the slowest (a hung
  replica costs its read deadline per miss); concurrent misses on one rotted
  extent each refetch its layout and each report (the manager dedups; it stops
  once the isolation lands, as the fresh layout no longer lists the slot); the
  report is not retried — the good block is cached either way, so a refused
  report waits for the scrub; an open tail is read around, never reported.

### Values or positions: client direct reads (`GetReq::direct`)

A `MSG_GET` or `MSG_BATCH_GET` with `direct` set may be answered with where a
value is instead of the value (`get_value_inner`): a VP whose CLAMPED requested
range `r_len = (length==0 ? vp.len-r_off : min(length, vp.len-r_off))` is at
least `BULK_MIN_BYTES` (64 KiB) gets `ValuePosition { extent_id, value_offset =
vp.offset + offset, value_len = r_len, eversion, replica_addrs, ec_data_shards,
ec_sealed_length }` from `StreamClient::extent_read_descriptor`; the client
(`get_direct`, `get_many_direct`) reads that range straight from an EN with an
exact `MSG_READ` and reads through the PS on ANY failure. Invariants:
- The GC writer-pin check runs BEFORE the position decision, and the pin is
  held across the descriptor lookup. The client's read window is deliberately
  unprotected: a GC punch in the gap is a failed EN read → a read through the
  PS (extents unlink whole + eversion fence ⇒ never a torn read).
- An EC-converted extent gets an EC position (`ec_data_shards > 0` +
  `ec_sealed_length`), and `replica_addrs` then means something else: entry `i`
  is the node holding DATA SHARD `i`, holding only its slice — not an
  interchangeable copy. The client reads the shards its range covers and
  concatenates; no RS decode is needed to SERVE a read, only to RECONSTRUCT a
  shard whose node will not answer, which the client cannot do and the PS can.
- When the lookup DECLINES (a data shard's node is Suspected — no second home
  to rotate to; shards not in shard files — pre-CoW conversions kept them in
  `.dat`) or FAILS (manager unreachable, a GC punch racing a stale VP), a
  single `MSG_GET` resolves the value in the same call and answers with it. A
  batch does not (`KeyRead::resolve_large` false): it declines the item
  (`BATCH_GET_DECLINED`, as for a held value), because resolving it there
  would read the batch's large values one after another and gather them into
  one frame; the client reads each declined item with its own `MSG_GET`,
  concurrently. Declining is per ITEM: failing a whole batch on one decline was
  measured 3.5x slower than not attempting direct reads.
- A caller refused the position it was given re-asks with `GetReq::refused_*`
  (wire 98), and `get_value_inner` refreshes that cached layout from the
  manager right where it would otherwise build the position from it, so this
  same request answers fresh. `extent_info_cache` is pull-invalidated
  — the manager's EC layout flip notifies nobody — so otherwise the PS learns
  only by making the same failed read itself. Two properties bound it, and a
  review found the claim false without each: it is honoured ONLY where this
  key's own value lives in the named extent, so a report reaches no layout but
  the one this read is about to use (test: `direct_read_stale_position.rs`, red
  under a pre-pass over the request); and it REFRESHES in place rather than
  evicting, so a manager that cannot answer leaves the layout we had serving
  instead of failing every read of that extent. What it still costs is one
  manager call per reporting request, which a caller can repeat. A batch
  carries no such field — a refused item is re-asked with its own `MSG_GET`.
- Short reads under CODE_OK are FAILURES in `read_extent_value_direct` (an
  exact `MSG_READ` never answers one).
- Inline values / small VPs / sub-64 KiB ranges / an offset past the value's
  end: the value; a memory-tier value: the value from `MSG_GET`, declined in a
  batch if 64 KiB or more. Without `direct`: always the value.
- Served on the ps-conn task (`serve_get_local`) like every read.
Tests: `crates/manager/tests/direct_read.rs`;
`crates/manager/tests/direct_read_stale_position.rs` for the hint (a position
cached before an EC conversion, healed by the next read).

### Bulk read without application copies (`MSG_GET`)

The kvcache SDK's `get_into` issues `MSG_GET` so the value crosses
`EN → PS → client` with no FrameDecoder/encode copies (the client lands it in a
pool buffer, then one memcpy into the caller's dest). Each receiving hop still
pays its transport copy: the TCP kernel copy, or UCX Stream's unpack, which a
registered buffer does not remove. The seam is
`resolve_value`/`read_value_from_log` (`background.rs`) returning a
**`RegBytes`**, not `Vec<u8>`:
- **VP value (UCX + TCP)**: `read_value_from_log` calls
  `StreamClient::read_value_into_pooled`, which recvs the value straight into a
  `RegPool` `PooledBuf` (EN emits `[bulk head][value]` as 2 `Bytes`, value aliases
  the EN pread buffer — no encode copy). UCX Stream unpacks into the pooled
  buffer; TCP recvs via a compio owned read (`read_exact_into_pooled`) — only the
  kernel copy, no FrameDecoder copy. The PS hands the value onward as
  `pb.freeze()` (aliases the pool buffer and keeps its chunk's memh; returns to
  the pool when the last clone drops after the client write completes), through
  `GetOutcome::Value`, `handle_get` / `handle_batch_get` /
  `serve_get_local` and `AmOut::reframe` or `handle_get_am`'s `am.send`, so the
  reply hands UCX the registration; a TCP connection sends the plain `Bytes`.
  UCX, 8 MiB reads: the PS sent ~325 GB of replies, all with a memh. Falls back to the
  `read_bytes_from_extent` copy path for an EC value across shards / chunked /
  stale-eversion / length==0 (an EC value inside one shard is a bulk read of it).
  No value crc is verified (integrity is the transport's job).
- **inline value**: `resolve_value` returns a zero-copy `raw_value.slice(..)`.
- **`handle_get`** returns the response as TWO segments `(head, value)`:
  `head = [header][ctrl_len][code+message][crc]` (v28, built by `ps_bulk_head` →
  `frame::encode_bulk_response_head`; the crc covers header+ctrl, the value is a
  raw tail), `value` is the aliasing `Bytes`. The ps-conn inflight FU output
  type is `(Bytes, Option<Bytes>)`; `push_resp` pushes `head` then `value` into
  `tx_bufs` so ONE `write_vectored_all` emits them as a single wire frame with no
  concat copy. On-the-wire bytes are identical to the concatenated form, so the
  client read path (`call_into_pooled`) is unchanged.

`MSG_GET` (0x50) is the only point read (the rkyv point read, 0x41, is reserved
since wire v41: it copied a value into the archive four times on this server). A bulk
reply carries a failure as a `CODE_*` byte: translate the handler's `StatusCode`
with `partition_rpc::code_for_status`, never `status as u8` (the spaces diverge above 3;
a cast once turned a GC-pinned read's `Unavailable` into a terminal "value too large"). Net application copies of a VP value on `get_into` = **1**
(the client-side pool→dest memcpy; the PS/EN hops add none beyond each
receive's transport copy). A borrowed `&mut [u8]` is what costs that copy, not
the path: a caller that OWNS the memory for the call lends it instead and pays
none (`get_many_into_raw`, autumn-rpc "Receiving into caller memory"), which is
`unsafe` because the receive must be over before the caller touches the memory
again. Cancel-safety of the
registered recv lives in the read_loop that OWNS the `PooledBuf` (returns it to
the pool on cancel).

### PS bulk write receive (large values)

Symmetric on the WRITE recv side. The ps-conn reads into the decoder's own buffer
(`ps_read_window`; autumn-rpc "Receiving into the decoder"), and a bulk write at
the front keeps a fixed 64 KiB window so only its prologue and a bounded prefix
land there. `drain_bulk_writes` (`lib.rs`) runs right after the read, BEFORE the
normal decode: if the FRONT frame
is a bulk write whose raw tail is `>= --bulk-recv-min-bytes` (64 KiB), it
recvs that tail straight into a `PooledBuf` instead of letting `FrameDecoder`
accumulate (and copy) it. The buffer is taken against the pool's `Receive`
budget, never waited for (the wait would hold up the connection's other frames
and its pings); with none the tail is read past (`discard_value`) and the
request answered `Unavailable`, so the connection stays in step and the client
retries; a tail larger than a thread may hold of the budget is received
unbudgeted, as before (test
`a_bulk_value_with_no_buffer_is_refused_and_the_connection_goes_on`: this
thread's `Receive` share held, the value refused, the next frame admitted; red
with the unbudgeted acquire). All three write shapes qualify, each an rkyv ctrl —
`MSG_PUT` and `MSG_COMPARE_WRITE` (one value) and `MSG_BATCH_PUT` (tail = every
op's value back to back). The batch is where the biggest tails are, since the client sends any
individually-large value as its own `MSG_PUT` and a batch's tail is therefore a
SUM of small ones.
Mechanics:
- `peek_bulk_prologue` verifies the ctrl CRC and yields `ctrl_len` + tail length
  WITHOUT consuming, so the decision is made only on CRC-protected header fields
  and the stream stays alignable whatever the ctrl says. Gated on
  `part_id == owner_part`; part_id comes from `extract_part_id` (an rkyv
  decode, the same one the normal dispatch would have paid).
- Size band: both require `>= 64 KiB`; only the single-value form also requires
  `<= AUTUMN_PS_MAX_INLINE_BYTES_DEFAULT`, because `enqueue_put` rejects
  above it. A batch tail has no such ceiling (it is a sum over ops, each capped
  downstream) and needs none: declining does not make the bytes go away, it makes
  `FrameDecoder` reserve the same count plus a copy.
- Consume the prologue, `drain_into` any buffered tail prefix into the
  `PooledBuf` (the one application copy, ≤ one 64 KiB window — a whole 64 KiB
  value; 0.8% of an 8 MiB one), recv the remainder (UCX `recv_pooled` / TCP
  `read_exact_into_pooled` owned). Nothing follows the tail (v28 removed the
  per-value CRC — value integrity is the transport's job).
- The tail rides onward as `pb.freeze()` — a `RegBytes`, the bytes with the
  pool chunk's memh — via a `PartitionRequest.bulk_value: Option<RegBytes>`
  field; `payload` carries the ctrl. A frame value comes the same way
  (`Frame.value`, autumn-rpc). `enqueue_put` / `enqueue_batch_put` use
  `bulk_value` directly when present (a batch's items are `RegBytes::slice`s
  of it) — provenance-blind, so a frame behaves identically whichever path
  delivered it. The memh stays with the value through `WriteOp::Put.value`,
  `Conditional.value`, `ValidatedEntry.value` and the WAL segments
  (`encode_v1_head_and_crc` builds a record's head and CRC around the value,
  which is its own segment), so the PS→EN append hands UCX the buffer's
  registration (no lookup); TCP sends the same `Bytes`. The mem tier copies
  the value into memory of its own ("Value memory" under "Memory tier"). UCX, 8 MiB writes: the PS sent ~180 GB
  as active messages, all with a memh (`am_sent_bytes_memh` on its regpool
  log line; 0 without).
- Cancel-safe on both transports: `drain_bulk_writes` hands the `PooledBuf` to each
  recv by value (UCX keeps a dropped recv's buffer on its orphan list until the
  NIC is done; TCP compio retains the owned buffer until the read CQE lands).
  All replies use the bounded in-flight queue;
  receiving continues below the cap even when only one operation is pending.

Small writes (< 64 KiB) keep the unchanged FrameDecoder path — the only added cost
is one `peek_header` + size-check branch per frame. Bulk receive also works with
namespace/authz checks enabled (see authz section).

## Flush Pipeline

Triggered when `active` exceeds `--flush-mem-bytes` (256 MB).

```
P-log: background_flush_loop
  1. recv flush_rx signal
  2. snapshot front imm + vp + tables → FlushReq
  3. flush_req_tx.send(req)      ← cross-thread hand-off (capacity 1)
  4. oneshot resp.await

P-sst: flush_worker_loop
  1. recv FlushReq
  2. build_sst(imm, vp_eid, vp_off)               ← spawn_blocking (CPU)
  3. sst_sc.append_segments(row_stream_id, segments)  ← the table as built
  4. SstReader::open_paged_from_meta(meta, ...)
  5. resp_tx.send(Ok((new_meta, reader)))

P-log: continuation (under publish_lock)
  6. save_table_locs_raw(part_sc, meta_stream_id, part.tables + new_meta, vp)
  7. part.tables.push(new_meta)
  8. part.sst_readers.push(Arc::new(reader))
  9. part.imm.pop_front()
```

### SST segments (`--sst-segment-bytes`, 4 MiB)

`SstBuilder` writes each block straight into a segment buffer (taken once at
the segment size, so it never grows by doubling), starts a new one at a block
boundary once the segment can no longer take a whole block, so it stays within
`--sst-segment-bytes` (1–128 MiB): over UCX a segment is then one piece, where
a segment a block over 4 MiB went as two (a review caught it), and `finish`
returns `BuiltSst`: the segments, the last of which is the MetaBlock and the
4-byte length that closes the table, with `meta` a view into it.

**The segments are written into the PS's arena** (`SstBuilder::in_arena`,
`PartitionServer::sst_arena`), so each leaves with its
chunk's memh and the append to the extent nodes is sent as it lies. Without it
every byte of every SST is copied once more at the UCX send (`Staged::of`,
transport CLAUDE.md "UCX is never handed memory"): a segment is ordinary heap
memory far above `BULK_MIN_BYTES`, so it goes as a frame value and the staging
copy covers all of it, on the thread that sends it. Two consequences of arena
memory not being able to grow:
- the MetaBlock gets a **segment of its own** rather than extending the last
  data segment. It carries the bloom and the block index, so it can be larger
  than a data segment; appended to the open one it would have forced that
  segment back onto the heap. Every segment boundary is now a block boundary
  (`segments_join_into_the_same_table`).
- a block larger than a whole segment — legal: a single key is not bounded by
  `--sst-segment-bytes` — is written past the buffer taken for it, so that
  segment **spills to the heap** (`Seg::spill`, one copy of what it held) and
  is staged like any other heap value
  (`a_block_larger_than_a_segment_spills_to_the_heap`, red without the spill).
The arena is offered on UCX only (`sst_arena_handle`; a memh means nothing on
TCP), and a segment it has no room for is built on the heap, so the fallback is
exactly what this did before it — sizing the arena trades memory for copies,
never correctness. It is the arena's only user: the block cache's blocks are
heap memory, because nothing ever sends a block ("SST on-demand paging").

**What a build costs the arena**: its data segments at FULL
`--sst-segment-bytes` each, not their byte length. `freeze` slices the view, so
a segment holds the whole buffer it was given until its append completes and
the `RegBytes` drops. Closed segments are filled to within one block of their
size, so only the last is loose: a table costs about its own size, rounded up
by at most one segment. `Arena::used_bytes` is that figure live
(`autumn_ps_sst_arena_used_bytes`, beside the chunk-granular
`..._mapped_bytes`); it is what `--sst-arena-bytes` is sized against, and what
the tests assert, since `mapped_bytes` jumps to a whole 256 MiB chunk on the
first allocation and so cannot tell one arena-backed segment from all of them.
Tests: `segments_are_written_into_the_arena` (every segment's full allocation
in use, and the arena empty again once the table drops),
`an_arena_that_fills_mid_table_leaves_the_rest_on_the_heap` (mixed `Reg` and
`Heap` segments in one table, byte-exact),
`an_empty_builder_closes_its_table_from_the_arena`,
`a_full_arena_leaves_the_table_on_the_heap`. The first three go red together
when `Seg::start` is cut off from the arena, and every non-arena builder test
stays green — that ablation is what makes them discriminate.
**What the arena buys is SST-write CPU, not client throughput.** The staging
copy sits on P-sst and the per-replica connection writers, never on the path a
put is acked on (the WAL append's three-replica fsync), so perf-check ops/s does
not move and the A/B below says so in every cell. Measured instead against
`--sst-arena-bytes 0` on one 4 KiB leg, the compactions serialized one partition
at a time by `autumn-op compact --wait` so each had the whole arena: the write
phase staged 6.41 GB on the heap against 1.65 GB in the arena (eight partitions
flushing 256 MiB memtables overrun the 1 GiB default; the compactions staged
17.38 GB against NOTHING), and the PS burned 22.73 s of CPU over that compaction
window against 16.54 s, on 3782 MB against 3150 MB of SST output - 6.01 against
5.25 ms of PS CPU per MB written. One run per arm on a 37-partition cluster with
data in 8, so the CPU figure is indicative and the 17.38 GB -> 0 is categorical.
`autumn-op compact --wait` cannot time a compaction: its per-partition times come
back quantized to the heartbeat reconcile poll (4.93 s and 10.00 s repeated), so
the PS log's own completion timestamps and the CPU counter are the only usable
signal.

Flush and compaction append the segments as they are (`append_segments`;
compaction through P-sst's `RowAppendReq.sst_segments`) and open the reader
from the meta alone (`open_paged_from_meta`, the recovery path's), so no
buffer ever holds a whole table: before, flush copied it twice (the builder
joining its blocks, then `StreamClient::append`'s `copy_from_slice`) and
compaction once. Over TCP the segments go out as they are; over UCX each is
one frame-value piece, staged once into the pool. `from_bytes` / `into_paged` (a reader over resident
bytes) are test-only now. Test: `sstable::builder::tests::segments_join_into_the_same_table`
(1 MiB segments join into the bytes of one, each ends on a block boundary,
the paged reader from the meta matches the resident one). Measured (perf-check, 3 disks, 8 partitions, 20 s,
cpuset-isolated, alternating against the build before): UCX equal in every
cell (4K write 29.7/30.6K vs 31.3/26.4K, read 269/263K vs 273/271K; 8M write
2515/2728 vs 2563/2724 MB/s, read 12769/12540 vs 12268/13199); TCP 4K read and
8M equal or better (8M read 6719/6730 vs 6237/6590). TCP 4K write spread too
wide to call: six pairs 18.2–44.6K vs 28.2–44.7K (lower in four, equal and
higher in the last two); the same build at 4 MiB vs 256 MiB segments
31–36K vs 28–45K, and the PS's memory churn during the write phase the same
at both (bpftrace, 15 s: page faults 781K vs 752K, munmap 29 vs 21, remote
TLB shootdowns 50K vs 46K). One patched run stalled its reads (PS silent for
8 s at a time, 31 ops/s), right after a run killed mid-way left sockets
lingering; it did not recur in nine more runs, and its logs were lost.

P-sst spawn failure is fatal-for-this-partition: `open_partition` returns Err and
the manager reschedules. There is no in-thread fallback (see row_stream
single-writer invariant).

After flush, `save_table_locs_raw` writes `TableLocations` to `meta_stream` and
**truncates meta_stream before the extent that checkpoint landed in**
(`AppendResult.extent_id`) — only the latest checkpoint is kept. Not before the
stream's last extent: a meta-tail roll (`MSG_ROLL_TAILS`, the fence drain, which
takes no `publish_lock`) between the append and the truncate makes the last
extent an empty one, and that cut dropped the only checkpoint; the next open
loaded no tables and GC had already punched the log those SSTs covered
(`crates/manager/tests/system_meta_truncate_roll_race.rs`, sync point
`set_ckpt_truncate_pause`; red with the cut at the last extent). The
truncate is reclamation, not part of publishing: the manager refuses it while
another op (a recovery, an EC conversion) is in flight on one of the old extents
— nothing preempts (manager CLAUDE.md, "Extent arbiter") — or while a split
sibling sharing one of them is held by a split/merge (manager CLAUDE.md,
"Topology gate"), and either refusal is a transient conflict (`manager_says_retry_later`), so the checkpoint stands and the
next one truncates. Any other refusal (the owner fence) still fails it. Until
then the older records stay beside the new one, and recovery must not load
them: they can name tables a major compaction has replaced since, whose row
extents its row cut then dropped (the open retried forever on a missing SST,
`crates/manager/tests/system_meta_two_records_reopen.rs`). The row-stream prefix cut after a compaction
(`truncate_unreferenced_row_prefix`) defers the same way, and the partition
keeps `row_cut_deferred` set until a cut lands or there is nothing to cut (also
through a manager error or a split/merge hold): the compaction loop's tick
(5–7 s, under the maintenance gate) tries again. It used to wait for the next
compaction, which an idle partition never runs, so the replaced row extents
stayed (`system_row_truncate_live_refs::a_deferred_prefix_cut_is_made_on_an_idle_partition`,
deferral injected with the manager's `TRUNCATE_TEST_DEFER_STREAM`).

### Checkpoint kind: which records recovery loads

Each record carries `TableLocations.kind`: `CHECKPOINT_KIND_NORMAL`
from flush, compaction (real or no-op) and the merged open, which list every
table of the partition; `CHECKPOINT_KIND_FREEZE` from the split/merge freeze
drain (`publish_freeze_checkpoint`). Recovery reads the last record of each
non-empty meta extent and `select_checkpoint_records` keeps the newest normal
one alone, or the run of freeze records after it: a merge's sources (the
splice is `[survivor meta][victim meta]`), or one for a split child or an
aborted freeze. Any other kind refuses the open.

### The checkpoint record and what a copy of it can say

`autumn_rpc::checkpoint_record` is the one codec (the PS, the convert and
repair tools and the tests use it):

```text
[magic b"ACK2"][len u32 LE][len u32 LE][rkyv TableLocations][crc32c u32 LE]
```

The CRC covers the magic, one length and the payload. The length is written
twice because the payload has none of its own: with one, a length bit flipped
upward points past the extent's end, which is exactly what an append torn
before its ack looks like, and the record before it stood in with no other copy
asked. The CRC starts from the magic so that it says which form a record is
in: a damaged magic is still read through the CRC, and 0.4.x's `ACK1` record,
whose CRC covers no magic and whose `TableLocations` has no lease table, never
passes it. Read as this form, that payload could decode without an error and
mean something else; instead an intact `ACK1` record (its own CRC matches) is
refused, naming `autumn-convert checkpoint` (`WRITTEN_BY_0_4`), and a torn
`ACK1` append is a torn append. `TableLocations.leases` is the lease table
(`autumn_rpc::lease_rpc::LeaseCheckpoint`), empty until leases are issued.

A meta extent is read whole, over its committed length
(`read_last_checkpoint`, `read_committed_bytes_from_extent`), and walked from
its start (`last_record`). Each record is one of:
- readable — also when its magic or one of its lengths is damaged and the CRC
  still matches (`repaired`);
- a torn append — a prefix of a record, its lengths agreeing and running past
  the end;
- damaged — a CRC mismatch, two lengths that disagree with neither matching
  the CRC, or bytes that are no record.

The extent's last complete record is the checkpoint. A damaged record is
stepped over by its own lengths when they agree and forgiven only if a
readable record follows it (it is superseded). A damaged record with none
after it may be the checkpoint, and one whose end is unknown hides what
follows: either way this copy cannot say.

A copy is taken alone only when it reads to the extent's end. Otherwise every
full copy is read (`read_range_copies`) and the one that reads furthest is the
answer:
- the copy cannot say (above);
- it is shorter than the committed length — an extent node restarted on a
  truncated `.dat` answers short with code OK, and cut at a record boundary it
  decodes cleanly, to an older record;
- it ends in a torn append. A torn tail has no check of its own (both lengths
  damaged alike read as one), so a copy holding a whole record there shows it
  was not torn. When no copy reads further, the record before the tear is the
  checkpoint: the append was never acked. Replicas may differ in bytes past
  the acked point, so another copy can hold that append whole; taking it is
  the same gain a seal makes (manager CLAUDE.md, "Phantom-commit").

A copy holding an intact 0.4.x (`ACK1`) record refuses the extent whatever the
other copies read (`pick_copy`): its `ACK1` record with both lengths damaged
alike on another copy reads as a torn append, no checkpoint, and must not
stand for the copy that holds it whole (the converter then reads the extent
with `ACK1`'s rules, under which the whole copy reads further).

Every copy that cannot say or is short is logged at ERROR with its reason,
whichever copy the answer came from. Replicas that do not answer at all are
not waited for: the answer is the best of those that do, as for any read.

With no copy able to say, the open fails, naming the extent and what the
first copy was. An older record never stands in: the open used to skip such an
extent, or fall back to the record before it, and with the only checkpoint
rotted it opened with no tables and the next flush published that empty list.
There is no operator command to give a checkpoint up: the record before it
can name tables whose row extents are gone.

An extent that does not start with a record is refused (written before 0.4.0,
or damaged). An `ACK1` record is refused by name: `autumn-convert checkpoint`
(docs/ops.md) converts it, reading it with this module's reader
(`read_last_record` with `checkpoint_record::ACK1`), and refuses bytes that are
a record in neither form. The server reads one form.

Not done:
- A replica whose copy was damaged or short is logged at ERROR, not reported
  for isolation (the manager takes corrupt reports for log and row extents
  only), so it stays in service until a scrub finds it.

Tests: `autumn_rpc::checkpoint_record::tests` (every cut of a torn append;
every bit of both lengths and of the magic; every other byte of the last
record; superseded damage; both lengths damaged alike; the old form refused;
0.4.x's `ACK1` refused by name); `a_0_4_record_on_any_copy_refuses_the_extent`
(red when `pick_copy` lets a torn-looking `ACK1` copy stand);
`crates/manager/tests/system_meta_record_rot_reopen.rs` — the only copy rotted
fails the open, and opens once the bytes are back; the copy read first rotted
opens from another; one length flipped past the end on the only copy opens
with every key; the copy read first cut short at a record boundary opens from
a full one; a tail that reads torn on the copy read first is read from the
copy that reads further. Ablations red: one length only; the short copy not
noticed; no other copy asked; a damaged last record falling back to the one
before; a torn tail believed without asking.

INVARIANT: a freeze that succeeds leaves its record the only record of its
meta stream. Its cut after the append is never deferred: a deferral or a
missing extent fails the freeze, and the split or merge is retried. A victim
holding an older normal record beside its freeze record would splice as
`F_survivor, N_victim_old, F_victim`, and recovery would take `F_victim` alone
— every survivor table gone (`crates/manager/tests/system_merge_freeze_meta_cut.rs`:
40 of 40 survivor keys lost with the deferral allowed).

A freeze that FAILS after its append (the cut refused, a crash) still leaves
its record, so before appending it cuts the stream back to the extent holding
the newest record (`cut_before_newest_record`; a refusal fails the freeze with
nothing written). What precedes the freeze record is then that record alone:
a normal one, where recovery's run stops, or a freeze record listing the same
tables (only normal records change them). Without it, `[A: F_old]` after an
aborted freeze, then a major's `N` in B with its cut deferred, then the next
freeze's `F2` behind `N` in B with its cut refused, read as the run
`F_old, F2`: `N` hidden, the open loaded the tables the major replaced, whose
row extent was gone (`crates/manager/tests/system_freeze_failed_cut_reopen.rs`,
red without the pre-cut). The newest record is found as recovery finds it
(`read_last_checkpoint`): an extent holding no complete frame is passed over,
and one whose last record no copy decodes fails the freeze.

A merge source whose freeze is lifted before the takeover (TTL, a stale
unfreeze, a restart) can still publish a normal record (a compaction) without
moving its log; it would supersede the other source's freeze record in the
merged open. The freeze reply carries where its record ends in the meta stream
(`MergeFreezeResp.meta_tail_extent_id/meta_end`) and the manager refuses the
merge unless the captured meta stream still ends there (manager CLAUDE.md,
"Merge").

INVARIANT (checkpoint publication): only P-log may publish `metaStream`
checkpoints. P-sst may upload the SST and build the `SstReader`, but it must not
write `TableLocations` from the `FlushReq` snapshot. With
`--ps-bulk-inflight-cap > 1`, two in-flight flushes can complete out of order;
publishing from stale `tables_before` snapshots can drop older SSTs or emit
duplicate `(extent_id, offset)` entries. The authoritative checkpoint must be
emitted only after P-log merges `new_meta` into `part.tables`.

**vp snapshot semantics**: the meta_stream checkpoint records the vp
(`vp_extent_id/vp_offset`) captured at FlushReq send time on P-log — NOT the vp at
P-sst commit time. Correctness: during replay, logStream from the snapshot vp
forward re-inserts any records added after the snapshot (some may already be in the
just-flushed SST — duplicate entries with the same seq are idempotent). Trade-off:
avoids a second round trip; slightly more logStream retained until next flush.

## Compaction

Two modes, run in `background_maintenance_loop`. Public method:
`trigger_major_compact(part_id) -> Result<(), &'static str>` — enqueues via
`compact_tx` (capacity 1), non-blocking.

### Expiry-Triggered Major Compaction (automatic)
During each periodic tick, the loop checks all SST readers for
`min_expires_at > 0 && min_expires_at <= now`. If any SSTable contains expired
keys, a major compaction runs on all tables (drops expired entries + tombstones),
so TTL partitions eventually clean up without explicit triggers.

### Deletion-Triggered Major Compaction (automatic)

Every `--deletion-compact-check-secs` (default 300 s, TiKV's
`region-compact-check-interval`; the first check runs on the first tick after
open) the periodic tick sums `num_entries` / `num_deletions` over the
partition's SSTs and applies TiKV's rule (`region-compact-min-tombstones` /
`region-compact-tombstones-percent`, the region-level form of RocksDB's
`CompactOnDeletionCollector`): at least **10 000** tombstones AND tombstones at
least **30%** of all entries → it enqueues a major compaction on `compact_tx`,
exactly as a dispatched one, so that arm's memtable flush and
`unsettled_deletes` settlement apply. Memtable deletes are not counted (TiKV
counts SST properties only); they join the sum at the next flush.

Why: a range scan reads every tombstone and every value it shadows until a major
compaction drops them. Observed: a job deleted ~13 M keys while it kept
deleting, so the manager's SETTLE advisory (which waits for the deletes to stop,
and needs auto-policy armed) never fired; after the job restarted, its first
range page walked all 13 M tombstones for 185 s. Measured in a test cluster: 500 k deleted
4 KB keys, first page 2.9 s → 29 ms after one major compaction. The rule bounds
the rewrite cost: a compaction runs only once tombstones are a large share of
what it rewrites, and a successful major leaves none.
`crates/manager/tests/system_deletion_triggered_compaction.rs` (12 000 deletes
flushed, no external trigger, the partition settles itself; red with the rule
disabled).

The expiry major (and a minor compaction's shadowing) drops tombstones without
settling `unsettled_deletes`. The next dispatched major settles them either
way: it rewrites any table left (it never skips a single SST, see below), and
when the expiry pass dropped every entry there is no table at all, so the
major's skip settles too — after its flush no tombstone can exist. Without that
the count stayed up and SETTLE re-advised the no-op compaction every cooldown
(`a_major_after_an_expiry_pass_settles_the_deletes_it_dropped`, red without).

Cost to know: every partition evaluates the rule on its first tick after open,
so after a restart the tombstone-heavy ones all queue a major at once
(serialized by `major_compact_parallelism`); a partition that keeps putting and
deleting can re-cross 30% within an interval and rewrite itself each time, as
TiKV's would.

### Minor compaction — the partition's own, HBase-style

The partition decides its minor compactions itself, as an HBase RegionServer
does; nothing outside asks for one (the manager's advisories and `autumn-op
compact` are majors). A minor drops shadowed versions and out-of-range keys
but never tombstones or expired entries (older tables outside its window may
still hold what they cover); it rewrites only some tables, so it never clears
`has_overlap`; and it stamps no `last_compact_at` (that is the
manager's cooldown input for its major advisories; minors run every few
flushes and would hold them off forever).

**When.** `commit_flush_outcome` calls `request_minor_compaction(Flush)` after
the checkpoint is durable and the table is listed (HBase's
`requestSystemCompaction` after a flush); the 5-7 s tick calls it with `Tick`
for lists that grew without a flush (a merged or split open, a restart). It
runs `select_minor` on the table list (pure, no I/O) and, on a window, queues
`CompactTask::Minor` on `compact_tx`. The flush path pays one selection pass
over the list. The tick keeps its own 5-7 s cadence: a due tick is taken
before the channel, and a received task does not push it back. Under steady
writes `compact_rx` is nearly always ready, and when a received task reset the
tick timer (harmless while only rare dispatches arrived) the tick never ran —
no expiry or deletion major, no gauge refresh, no reclaim probe
(`a_mostly_dead_head_extent_is_reclaimed` with flushes running, red that
way). The task runs in `background_maintenance_loop`
(`run_minor_compaction`): the freeze check, `compact_inflight`, the
maintenance gate and the PS-wide permit as for any compaction, then the window
is chosen AGAIN under the gate, so it is a run of the list as it is then (only
a flush can change the list meanwhile, and a flush appends). Queued tasks
collapse: a major wins, a reclaim wins over a count minor. Every minor logs
`minor compaction: N → M tables` with its trigger (`flush` / `tick` /
`blocking` / `reclaim`) and window; `minor_compaction_runs()` counts them by
trigger for tests. Below `min_files` nothing is logged; with enough tables and
no window in ratio the tick logs it at debug, once a minute.

**Which tables** (`compact_policy::select_minor`, HBase's
`ExploringCompactionPolicy`): every window of `min_files..=max_files`
consecutive tables of the list; a window is accepted when its total is below
`min_size` or no table in it exceeds `ratio` × the rest of it; the most tables
wins, then the smallest total. At `blocking_files` mergeable tables (those
under the two bounds below; HBase counts every file, but large tables here
never merge and writes never wait, so counting them only forced pointless
windows — a growing table rewritten with every couple of flushes) the comparison
becomes tables removed per byte (a new window must be 5% better) and, with no
window in ratio, the smallest window is taken. Sizes are SST bytes
(`TableMeta.len`), the unit `do_compact` cuts outputs in (`encoded_len`).

**Output size.** Minor and major outputs are cut at `max_sst_bytes` =
max(`--compact-max-sst-bytes`, 2 × flush size); the flag defaults to 1 GiB
(a deliberate choice: bigger SSTs, fewer tables — a 50 GiB partition keeps ~50
after a major, it was ~100 at the old 2 × flush = 512 MiB). The floor keeps a
flushed table at no more than half the cap. Each running compaction holds its
open output in memory (about 1× the cap: `finish` allocates the SST at its
final size and frees each block as it copies it; growing a Vec held ~3×), up
to `--major-compact-parallelism` (4) at once, and every replica's extent node
receives each output as one append. Range 4 KiB-3 GiB (an SST's block offsets
are u32); tests that shrink the flush size set it to 2 × that, so compactions
still cut several outputs.

Two bounds keep tables out of every window:
- `large_size` (128 MiB, `--compact-large-size-bytes`): a table this large
  never joins. Merging flush-sized tables (4K inline values, 256 MiB SSTs)
  into bigger ones rewrites every byte once more for fewer tables. Doing it cost 4K writes ~15% and reads ~10%
  in the perf A/B (TCP, 8 partitions, 60 s, three replicas on one disk); the
  rule is that performance must not drop. Such tables are
  rewritten only by a major or the head-extent reclaim, as before this
  design. VP-heavy partitions, whose SSTs are small, merge normally.
  Consequences, accepted (no table-count backstop, by design): a
  partition of only large tables gets no minor at all and gains one table per
  flush until a major or its 50 GiB split; small tables alternating with large
  ones never form a run of `min_files` and stay. Bounding the count would cost
  one rewrite of every large flush table sooner or later (outputs are cut at
  `max_sst_bytes`), which is exactly the write cost refused above.
- `max_table` = 0.6 × `max_sst_bytes` (HBase's `compaction.max.size`, needed
  because HBase does not cut its outputs and `do_compact` does): k ≥ 3 tables
  each under it total under 0.6·k caps and cut into fewer than k outputs, with
  room for bloom, index and packing slack. Without it, windows of three
  ~500 MB tables merged back into three on every tick (perf A/B: 12-14 such
  minors per partition-set in a 60 s run, 1.2-1.5 GB rewritten each, when the
  cap was 512 MiB). It binds only when it is below `large_size`: both
  `--compact-max-sst-bytes` and 2 × flush under ~213 MiB, or `large_size`
  raised. Measuring both sides in encoded bytes matters: in
  raw bytes, half the cap put flush tables right on the bound (random keys
  encode slightly larger and never merged), and selection and cutter
  disagreed by up to 2× on small values. A merge's remainder output between
  the bound and the cap is left out of later windows until a major.
Defaults are HBase's — `--compact-min-files 3`, `--compact-max-files 10`,
`--compact-ratio 1.2`, `--compact-blocking-files 16` — plus
`--compact-large-size-bytes` (128 MiB, above), and except
`--compact-min-size-bytes` (1 MiB): HBase uses the flush size because its
flushes produce files that big; a flush SST here ranges from KBs (WAL-gap
flushes of large-value partitions) to the memtable size. A window under
`min_size` skips the ratio, so a `min_size` far above the flush SSTs let one
growing table join every couple of flushes and be rewritten each time — with
128 MiB and 4 MiB flushes a 125 MB table was rewritten 14 times per partition
in 30 s (4K writes 21K → 7.7K ops/s); at 1 MiB the same run merges by tiers
(12 → 24 → 44 → 92 MB windows, 14.4K ops/s, 2-3 tables per partition).
HBase's write back-pressure at `blockingStoreFiles` is not copied: writes do
not wait on compaction.

Effect: new small flushes merge at the tail; a merged table joins its older
neighbour once they are comparable; a big old table is left alone until the
tables after it add up to it.

**Head-extent reclaim** (`select_reclaim`, `MinorTrigger::Reclaim`). The row
stream is only ever truncated as a prefix, so one old table the ratio rule never
picks (a major's output, say) pins its extent and every extent after it, while
the flushes and minor outputs written beside it die around it. On the tick,
when no count window exists, at most once a minute (`--reclaim-check-interval-secs`),
(so under writes heavy enough to leave a count window at most ticks it waits
for a lull), a detached probe (`spawn_reclaim_probe`; `get_stream_info` + `get_extent_info`
are manager RPCs and must not stall the maintenance task) reads the row
stream's first extent; when it is not the tail and the live tables in it (their
SST bytes) are under 30% of its sealed length, it queues a reclaim of the run
from its first listed table through its last (at most `max_files`, possibly
one table, possibly with other extents' tables in between — the run must be
contiguous). The head's own share of the rewrite is under 30% of what it
frees; tables of other extents listed between the head's first and last table
are rewritten too, so the full cost can be higher. The truncate after it drops
the extent. A head cached as open (SST reads fetch its info while it
is the tail) is refetched once. The old selector folded this into the count
rule (a "head extent under 30% of all data" branch that, when it matched,
never fell back to the size rule) and returned nothing for one lone old head
table followed by any number of small ones; minors stopped for good and the
only one left was the >32-table trim, which hit the same branch.

Behind another partition's major the probe waits. A minor waiting for the
PS-wide compaction permit parks this partition's maintenance task, so no tick,
probe or reclaim runs here meanwhile (the reclaim is a minor and needs the
permit too). Once the permit is free, the probe still runs only on a tick that
finds no minor window, which takes until the minors have worked off the tables
that piled up. Measured with one permit, a 60 s held major and a flush every
300 ms: nothing during the hold, then the reclaim 53-57 s after it, against
0.3-3 s with no hold (`crates/manager/tests/minor_waits_behind_major.rs`, an
experiment). A partition whose minors never catch up with its flushes was not
measured.

Regressions: `compact_policy::tests` (the lone-head shape picks a window),
`crates/manager/tests/system_minor_compaction_triggers.rs` (60 quick flushes
stay under 16 tables — 60 without the flush request; a mostly dead head extent
is reclaimed and truncated — never without the probe).

### Table list order = recency order

INVARIANT: for every key, `p.tables` / `sst_readers` (and so a checkpoint's
`locs`) hold its newer versions later. Point reads (`sst_lookup_paged_retry`),
GC's liveness lookup and split's key sampling walk the list from the back and
stop at the first hit. The list order is the ONLY record of it — nothing
re-sorts the list: a flush appends; a compaction's outputs take its window's
place (`splice_compaction_outputs`, which refuses a window that is not one
contiguous run of the list); an open uses the checkpoint's order; a merged
open concatenates the sources' lists (their keys are disjoint, so any
interleaving reads the same). Disjoint because a merge is refused while either
side has `has_overlap` set (see note 13): a side still listing CoW parent
tables would, concatenated, put them after the sibling's newer tables of the
same keys, and a Get would read the pre-split value. Relaxing that
precondition breaks this invariant. Windows are runs of the list, never of
`last_seq`.

`last_seq` cannot order the list. After a merge the sources' seq counters
were independent (split siblings continue from the same parent value, so their
seqs overlap and tie), and an output's `last_seq` is its window's largest input
seq. Sorting by it (what `sort_tables_by_seq` did after every compaction and at
open) moved an output of `[V0, S1, S2]` whose seq came from S2 to after V1 when
S2 and V1 tied, and a Get read V0's old copy of a key V1 overwrote
(`system_merge_minor_tie_order`, reproduced on the sorting code; red when the
splice is replaced by push-and-sort). Appending outputs at the end broke on a
flush that committed during the compaction (the chaos fence+flush data-loss
bug); inserting at the first input's slot broke when windows were picked by
seq, not by list position (`system_merge_minor_compaction_order`). `do_compact`
orders its merge inputs by list position too (newest last); range scans
resolve versions by the seq inside the internal key and do not depend on
table order.

### Row-stream truncation = the first extent a live table references

INVARIANT: after every successful compaction (dispatched major, expiry major,
minor, reclaim) `truncate_unreferenced_row_prefix` drops the row-stream prefix
before `row_truncate_point` — the first extent, in STREAM order (first
occurrence; the manager truncates by first occurrence too), in the keep set
`row_keep_set`: the extent of every table in `p.tables`, plus the ROW FLOOR of
every queued imm. It runs after the compaction's checkpoint is durable, and
`p.tables` is that checkpoint's set plus later flushes, so no SST a recovery
could load is dropped. With nothing to keep, only the tail stays; a kept extent
the stream does not have stops the truncate with an ERROR.

The row floor (`PartitionData::imm_row_floors`, captured in `rotate_active`
beside `imm_vp_heads`, removed at the commit pop): the extent of the newest
table listed when the imm froze. A queued imm's SST may already sit in an
extent the list does not name yet — the table joins only at commit — and after
a roll that extent can be ahead of every listed one. The SST is appended at the
tail after the imm froze, so it lands at or after the floor; keeping the floor
keeps it. An imm frozen with no table listed has no floor, and then nothing is
cut. (A first version skipped the truncate whenever ANY imm was queued; under
sustained writes one nearly always is, so compacted-away SSTs were never
dropped.) The keep set is taken BEFORE the stream is read: a flush that commits
or starts after that appends at the tail, which is never cut, and every kept
extent is then certainly in the list read — reading the stream first made a
flush committing in between look like a missing extent.

Why: the truncate point used to come from the table list's ORDER — the head
extent's successor (minor) or the last input's extent (major) — and list order
is not stream order. A minor compaction skips a big full-memtable SST, merges
small ones after it, and the output is listed in its window's place, among
older tables, although it is written to the newest extent; a merged partition
lists both sources' tables. The cut then went past extents live tables still referenced,
the manager deleted them (files on every EN), and the partition failed to reopen
on the first missing SST — observed: the checkpoint listed 37
SSTs, 28 in three deleted extents, the row stream down to one. Those SSTs' data
is lost. An earlier patch that refused the cut only when the head extent was
partly consumed covered one ordering of the same flaw. The manager cannot check
this — it never reads checkpoints — so the PS is the only place.
`background::compaction_truncate_tests` (the production ordering is
`repro_truncate_point_skips_a_still_referenced_extent`; the floor is
`a_queued_flush_floor_stops_the_cut_before_its_sst`),
`crates/manager/tests/system_row_truncate_live_refs.rs` (multi-extent row stream
via `MSG_ROLL_TAILS`, a minor + major, reopen) and
`system_row_truncate_queued_flush.rs` (flush paused with an imm queued, expiry
major truncates anyway, the queued keys survive a reopen). Each truncate logs
`row stream: dropped the extents no live table references` with the cut.

No-op dispatched compactions retry the same safe prefix cut under the
maintenance gate. They first publish the current table snapshot with a replay
cursor from durable checkpoint / SST boundaries (never the active WAL tail),
moved off a sealed extent's end like any compaction's (see the GC floor).
If that checkpoint fails, truncation is not attempted.

### Checkpoint first, then the table list

INVARIANT: every change of `tables` / `sst_readers` is published to the meta
stream BEFORE it is made in memory. A flush appends a checkpoint listing the
current tables plus its new SST, and only after the ack pushes the SST and pops
the imm; a compaction appends the post-compaction list and only after the ack
assigns it. A failed append changes nothing: a flush's imm stays queued and is
flushed again (its uploaded SST becomes orphan bytes in the row stream), a
compaction's outputs become orphan bytes that a later compaction's truncate
drops. So the table list in memory is never ahead of the durable checkpoint, and
everything that reads it — GC's replay floor, the row truncate's keep set,
split's and merge's freeze checkpoints — sees only what a crash-time recovery
would load.

Why: both used to change memory first. A flush whose append failed left its SST
in the list, listed by no durable checkpoint, with its imm already gone; a major
compaction over it whose append also failed left one output stamped with that
flush's vp_head, and GC's floor rose there while recovery still replayed from
the older durable cursor. GC punched the log between them — inline values and
deletes, which have no ValuePointer to relocate — and a crash lost 20
acknowledged puts and brought 5 deletes back.
`crates/manager/tests/system_compact_checkpoint_fail.rs` (failpoints
`fail_nth_flush_checkpoint` / `fail_next_compaction_checkpoint`, armed in a PS
child process that is SIGKILLed): both failures red under memory-first, each
alone green either way, and a failed compaction must leave the inputs served
(red under memory-first).

`PartitionData::publish_lock` (an async mutex) is held by every checkpoint
publisher — flush commit, compaction, the no-op compaction's checkpoint, the
split/merge freeze checkpoint, the merged open — from its snapshot through the
ack to the memory change. Only publishers change the list, so a later snapshot
can never miss a change whose append is still in flight (without the lock a
flush could snapshot while a compaction's append is out and publish a list
without the outputs). The cost is that publishers wait on each other's meta
append: one small append on a healthy stream, up to the append timeout when a
meta replica is unresponsive (each publisher already awaited its own append
before). Reads are unaffected: the imm keeps serving until it is popped.

### Major Compaction (`compact_tx`, e.g. after overlap detected)
`do_compact(major=true)`: processes all tables, additionally drops tombstones
(op=2), expired entries, out-of-range keys (overlap cleanup), and clears
`has_overlap` on success.

**A dispatched major compaction flushes the memtable first** (under the same
`maintenance_gate` + compact permit as its `do_compact`, before the table
snapshot). A delete frees nothing until a compaction drops the value it killed
and records the discard GC reads — and the memtable rotates only on size or on
the WAL gap, so on an idle partition a few thousand deletes never leave it. A
major compaction over SSTs alone then discarded nothing: observed end to end,
270 deleted 64 MiB values sat unreclaimable indefinitely
(`kept=256, discarded=0`), and the same compaction after a forced rotation
discarded all 540 entries and GC reclaimed the 16 GiB extent unattended. A major
compaction never skips a single SST, even with no overlap or unsettled-delete
hint: it can be the only live bytes in a large dead row extent. A value and its
delete flushed from one memtable also need that rewrite to drop the pair.
Cost: every dispatched major now flushes, so
one on a quiet partition with a non-empty memtable writes one more SST and
rewrites it where it used to skip — bounded by the LSM size and by the
compaction cooldown.

Every non-empty major (including expiry) rolls the row tail through P-sst's
`RowInvalidateBarrierReq` before writing output. The worker drains all inflight
appends, seals/rolls its own StreamClient, then ACKs `Result<()>`; a failed roll
aborts the compaction, and `roll_tails` counts only successful rolls. Split's
invalidate-only barrier also checks this result. The maintenance gate and
`compact_inflight` keep split/merge from sealing concurrently. Queued flushes
may still retain an old extent through their rotation-time floor; rolling does
not permit blindly truncating everything before the new tail. A failed compact
leaves old extents intact. Regression: `system_row_truncate_live_refs` repeats a
single-SST major after reopen and verifies another reopen; the queued-flush
suite checks its old floor survives alongside the new output tail.

`PartitionMetrics.unsettled_deletes` counts deletes no major compaction has
covered: bumped per delete in Phase 3, seeded at open from the replayed
memtable (`Memtable::tombstone_count`, one walk) plus the loaded SSTs'
`num_deletions`, and reduced on success by the count read in the same
synchronous step as the flush's rotate — so deletes that land during the
compaction stay counted. The SST term is what makes deletes flushed before a
restart, split or merge still count (the counter itself is not persisted; red
without it in `system_deletion_triggered_compaction`). It ships as
`PartitionLoad.unsettled_deletes`; the manager's policy advises the settling
major compaction from it (manager guide, "Policy engine").

**The discard map always gets an output table.** `do_compact` seeds `discards`
from the INPUT tables' own maps and the swap removes those tables, so a map that
does not ride out on an output SST is gone for good. When every entry is dropped
(a major compaction over a partition whose data was all deleted — exactly the
one whose whole log is garbage) there used to be no output and the map was
thrown away, taking the inputs' earlier discards with it. Now it gets an SST
with no entries: the inputs' seq (next section), bloom with no key (point reads
skip it before any block), zero blocks (iterators bounds-check `block_count()`). Its key bounds are
empty, so both overlap checks — at open and in split's re-evaluation — skip
block-less SSTs; otherwise the empty key reads as out of every range and splits
are refused. `sstable::reader::discards_only_tests`,
`crates/manager/tests/system_compact_settles_deletes.rs` (reopen included).

### A table's seq covers what it dropped

INVARIANT: a compaction's final output SST carries `seq_num` (and `last_seq`)
= max(newest entry it kept, newest INPUT table's seq), via
`SstBuilder::cover_seq`. Recovery relies on "every record in the log is at or
below the loaded tables' max seq" twice: replay skips records at or below it,
and the open seeds `seq_number` from it. A major compaction drops a key's puts
together with its newest tombstone, and the records are still in the log; with
the output's seq taken from kept entries only (or 0 for a discards-only output)
the max fell below them. The next open then handed a new put of that key a seq
below the old tombstone, and a whole-log replay (no checkpoint cursor or SST
stamp resolves) let the tombstone through the lowered threshold to shadow the
acknowledged put. `crates/manager/tests/system_compact_seq_below_dropped.rs`
(both compaction cases red without `cover_seq`; the no-compaction control
green either way). The same threshold keeps a split child's whole-log replay
from taking its sibling's half of the parent's records back in (the child's
compaction drops them, they held the parent's highest seqs, and replay does not
filter by range): `system_split_replay_out_of_range.rs` (red without
`cover_seq`: the sibling's deleted key reads its pre-split value after a merge).

Only the final chunk is raised; raising it moves nothing, because outputs take
their window's place in the list rather than a place by seq (see "Table list
order"). Not covered: a compaction that keeps no entry AND carries no discard
emits no table at all. Every flushed SST carries its WAL dead bytes, so that
needs inputs whose log extents are all already punched; not reproduced.

### `do_compact` Logic (streaming)
```
  1. Read lock: collect SstReaders for selected tables, newest first by list position
  2. Create AsyncMergeIterator over AsyncTableIterators
  3. Streaming merge loop (ONE in-progress SstBuilder + Vec<new_readers>):
       - Dedup: skip if same user_key already seen (newest wins)
       - Range filter: skip keys outside partition range
       - Discard tracking: when dropping VP entries, accumulate {extent_id → bytes}
       - Major filter: skip tombstones and expired entries
       - If the builder's encoded bytes would pass `max_sst_bytes`: finalize, append to
         row_stream, push (TableMeta, SstReader) into new_readers, start fresh
       - Otherwise SstBuilder.add(key, op, value, expires_at)
       - After loop: attach aggregated discards to final SstBuilder, finalize,
         append, push to new_readers
  4. Under publish_lock: build the post-compaction list (remove inputs, add
     new_readers in the window's place) → save_table_locs_raw (single linearization point;
     a failure or crash before the ack leaves new SSTs as orphan bytes and the
     prior checkpoint) → assign the list to the partition
  5. Caller: truncate row_stream before the first extent a live table references
```
The merge never materializes all kept entries into an accumulator Vec — it streams
one builder at a time to keep peak compaction RAM ≈ inputs + one output builder.

### Compaction output vp_head = MAX(input vp_heads) by stream position

INVARIANT: `do_compact` stamps its output SSTs + meta checkpoint with the MAX over
the INPUT SSTs' vp_heads by STREAM POSITION (first-occurrence index into
`log_extent_ids`; extent_id order is non-monotonic post-CoW-split so a raw
`max(extent_id)` is wrong), NOT the live write cursor `p.vp_extent_id/vp_offset`.
Why: the live cursor points PAST acked-but-un-flushed writes in the active
memtable; a major compaction replaces the ENTIRE live SST set, so stamping all
outputs at the live cursor makes recovery start replay PAST the un-flushed tail →
silent data loss on crash. The merged SST holds every input's data up to the newest
input's `last_seq`, so recovery only needs the log AFTER the newest input's content
= the MAX. This ADVANCES the GC replay floor (reclaims the fully-merged log region)
while staying ≤ the live cursor → strictly safer. `log_extent_ids` is a hard `?`
(a swallowed fetch-failure → empty list → `(0,0)` → recovery no-replay = loss); the
abort is before any row_stream append so nothing is half-published.
`background::compaction_vp_head_tests`.

The meta CHECKPOINT the compaction publishes is not the output stamp: it is the
same position-MAX over the output stamp AND every table left in the partition
(`checkpoint_vp_head`, taken under the borrow that snapshots the table list). A
minor compaction can take older tables while a newer flush's SST stays live; publishing only the inputs' MAX moved
the partition's replay cursor back behind that flush, and the next open replayed
every WAL byte since. Safe for the same reason as the stamp: every listed table is
durable, flushes commit in order, so all WAL below the newest listed boundary is in
the listed set. `crates/manager/tests/system_restart_replay_cursor.rs`.

### Flush stamps the imm's ROTATION-time vp_head

INVARIANT: `rotate_active` captures `p.vp_*` at the FREEZE instant (the imm's true
content boundary) into `PartitionData.imm_vp_heads` (`RefCell<HashMap<usize,
(u64,u64)>>` keyed by `Arc::as_ptr`; INSERT at push, REMOVE at the single
`commit_flush_outcome` pop, kept on flush ERROR since the imm stays queued for
retry). The flush reads the imm's captured vp — NOT the live cursor — for the
stamped SST/meta vp_head. Why:
background flush lags the writer; foreground writes landing between an imm's
`rotate_active` and its claim push the cursor forward, so a claim-time cursor is
AHEAD of that imm's own content → on crash before those writes flush, recovery
starts past them → silent loss. This is also the premise the compaction-MAX rests
on (each input's vp_head must be its TRUE content boundary). Test-only affordances:
`params().flush_mem_bytes.set(..)`, `set_flush_test_pause`, `flush_commit_count`.

Companion: recovery seeds `p.vp` = the committed log TAIL (tracks each replayed
extent's committed end), kept SEPARATE from the replay start. Without it, an
idle-restarted partition's recovered active rotates with a BACKWARD vp_head → the GC
floor can't advance without a fresh write. SAFE because reads are committed-clamped
(the tail is ≥ every replayed record) and the recovered active is always flushed
into an SST containing its data. `crates/manager/tests/system_recovery_vp_seed.rs`.

## GC/compaction merged loop (`background_maintenance_loop`)

Compaction and GC run on ONE P-log task. A unified `select` waits on `compact_rx` /
`gc_rx` + two per-kind deadline timers; whichever fires runs to completion before
the next select, so compaction and GC are **structurally serialized** — never
concurrent. This is load-bearing for the GC replay-floor guard (GC never observes
`sst_readers` mid-compaction-publish). They share one `maintenance_gate` vs split;
each section acquires its PS-wide cap (`acquire_compact` / `acquire_gc`) inner to
the gate. Flush stays a separate loop — it only ADDS forward-vp_head SSTs, which
can't lower the replay floor, so it needs no serialization with GC.

### GC WAL replay-floor guard — never punch what recovery replays

INVARIANT: GC only punches NON-EMPTY log extents STRICTLY BEFORE the replay floor
(empty `sealed_length==0` extents are always eligible). Punching an extent that
crash recovery still replays from loses un-flushed writes (small inline values not
yet in any SST; or, if the vp_head extent itself is punched, `chosen_pos==MAX` → no
replay at all). Relocating live large VPs (seq+1) is fine; the danger is punching
the replay window.

The same floor decides what may become EC: every GC tick stores the extent at
the floor in `PartitionMetrics::replay_floor_extent`, the load report carries it
(`PartitionLoad.replay_floor_extent`), and the manager converts no log extent at
or after it (manager CLAUDE.md, "Extent arbiter"). So an extent holding records
that are in no SST keeps its full replicas, and a replay heals a bad record from
another replica. Replay can still walk a converted extent when a checkpoint
cursor does not resolve and it starts earlier (next section); every record there
is already in an SST and is skipped by seq.

`gc_replay_floor` / `gc_extent_punchable` (used for both Auto and Force): compute
`replay_floor_pos = min` stream-position (FIRST-occurrence index into
`log_extent_ids`, matching recovery's `first_pos_by_eid` for CoW-shared extents)
over the live SSTs' vp_heads — the FALLBACK floor, used only while no durable
checkpoint cursor is known (below). `floor=0` (protect all non-empty) when no
vp_head resolves. The rule in one line: **the floor is the latest durable
checkpoint's cursor; the MIN over SST vp_heads only when there is none** —
the same order recovery uses to pick its replay start (next section).

**Raise the floor to the durably-ACKed flush checkpoint vp**
(`gc_floor_raise_to_durable_ckpt`, a `max`): the MIN-over-live-SST floor is
over-conservative (drags back to the OLDEST live SST's vp_head, so GC can't reclaim
the fully-covered `[MIN, newest-flush-vp)` region). After `gc_replay_floor`, raise
to the position of `PartitionData.durable_ckpt_vp` when it resolves.
`durable_ckpt_vp` is the vp_head of the newest FLUSH-published, **durably-ACKed**
meta_stream checkpoint — set in `commit_flush_outcome_inner` AFTER
`save_table_locs_raw` returns Ok, and seeded at open from the recovered
checkpoint's cursor when there is exactly ONE checkpoint record (it is durable
and recovery replays from it). With several (a merge's sources, see
"Checkpoint kind") the open
publishes one merged record before serving and sets it from that; until the
append acks it is `(0,0)` — the MIN. Freeze checkpoints (merge/split) set it to
the frozen log tail. Every publisher holds `publish_lock`, so it is always the
newest record's cursor, and a compaction (real or no-op) REPUBLISHES it
(`compaction_checkpoint_cursor`; moved only off a sealed extent's end, below)
instead of rebuilding a cursor from the
tables' vp_heads: a rebuilt one fell behind a merged/freeze cursor (the log
tail, past every SST header) and behind a flush that rolled the log after the
compaction fetched its extent list, while the floor stayed here — GC then
deleted the extent the newest record names and the next open needed the
whole-log fallback. Only `(0,0)` falls back to the tables. Every log record strictly
below a durable checkpoint vp is in that checkpoint's persisted SST set (or
compaction-dead), so `[MIN, durable-vp)` is safe to punch.

**A compaction moves a cursor off a sealed extent's end**
(`advance_sealed_anchor`, `anchor_seals`). With no write after the last flush
the cursor stays `(E, off)`; once the log rolls, E is sealed with
`sealed_length == off`, holds nothing to replay, and sits AT the floor — GC
keeps it forever, with all its garbage. Every compaction (major, minor, no-op)
republishes such a cursor as `(next, 0)`, the same replay start, and sets
`durable_ckpt_vp` after the append acks; the next GC's floor is past E. It
checks the extent list fetched right before publishing (the log may have rolled
during the compaction) and the authoritative seals (`authoritative_sealed`),
looked up while holding `publish_lock` (cached; nothing else can change the
tables or the cursor meanwhile). Unchanged when E is the tail (nothing to
free; no extent is sealed or allocated for this), when E holds records past
`off` (a replay brings them back), or when a seal it needs is unknown.
Sealed-empty successors are skipped: the manager's sealed-empty sweep reclaims
them, and a cursor naming a reclaimed extent no longer resolves.

A `(T, 0)` cursor — this move onto an empty tail, or a freeze drained on one —
still becomes unresolvable when T later rolls empty (split, merge, roll_tails,
a failover seal; an ordinary restart keeps an open tail) and is reclaimed.
Republished, it held GC at the MIN-over-SST floor for the rest of the
incarnation. So a compaction treats a durable cursor whose extent is missing
from a list fetched AFTER it read the cursor (`durable_cursor_swept`; a cursor
published after the fetch may name a newer extent) like `(0, 0)` and rebuilds
it from the tables it lists, then moves that off a sealed end. A reopen before
that takes the whole-log path, which after GC is only the extents left. The
rebuild is never ahead of what the tables cover (flushes commit in order), but
it can land behind the lost cursor — on an older stamp when GC already punched
the newest one's extent, or when a deposed ex-leader still inside its
leaderless window (`ensure_routable`) answers `MSG_STREAM_INFO` with a stale
list — which only lowers GC's
floor until the next flush (inferred, not reproduced).
`background::sealed_anchor_tests`,
`crates/manager/tests/system_compact_advance_anchor.rs` (major, GC, SIGKILL,
reopen; a probe roll after a restart with no write — the reopened PS had
cached the extent open, see the stream guide's cache table),
`system_compact_advance_anchor_minor.rs` (a minor, log rolled
mid-compaction) and `system_compact_swept_anchor.rs` (red when the swept
cursor is republished).

INVARIANT (why ack-gated, never in-memory): a floor derived from in-memory state
(`p.vp_*`, the live write cursor past un-flushed writes) could run AHEAD of what a
crash-time recovery loads — GC punches `[V_old, V_new)`, the process crashes
before a `V_new` checkpoint acks, recovery loads the `V_old` checkpoint (whose
SSTs don't cover `[V_old, V_new)`) → silent loss. The ack-gated
`durable_ckpt_vp` is immune, and so is the MIN over `sst_readers`, because the
table list changes only after its checkpoint acks ("Checkpoint first, then the
table list"). `background::gc_replay_floor_tests`.

### Recovery replay start = the checkpoint's cursor

`recover_partition` walks the log from the cursor of the checkpoint it loaded,
to the end, each extent once at its first occurrence (a merged log lists
CoW-shared extents more than once; positions, never extent ids, order it).
Records with seq <= the loaded SSTs' max seq are skipped as already in an SST.

Split and merge stop writes and drain first (`try_complete_freeze_drain`), and
the drain ALWAYS ends with `publish_freeze_checkpoint`: the SSTs and the lease
table at the source's committed log end, while writes and maintenance are
stopped — also when the drain flushed nothing. So nothing before a split or
merge ever needs replay:

- A split child starts at that checkpoint (it inherits the parent's meta
  stream) and replays only its own writes; a lease record committed since the
  last flush is in the checkpoint's lease table.
- A merged survivor loads one freeze record per source (see "Checkpoint
  kind") and starts at the LATEST cursor by stream position. The log is
  `[survivor][victim][new tail]` and each record covers its own source up to
  its end, so what follows is only the merged partition's own writes, whose
  seqs start above both sources' maximum — one max-seq skip is sound. Starting
  at the earliest cursor (the survivor's) re-read the victim's whole log on
  every merged open (`system_merge_single_checkpoint`: 1,065,000 bytes instead
  of < 64 KiB when ablated). A record whose cursor does not resolve is
  ignored — a drain on an empty tail points at `(T, 0)`, and the sealed-empty
  sweep or GC may reclaim T once the merge sealed it behind newer extents;
  replay then starts at an earlier cursor, or with none resolving walks the
  whole log, and the max-seq skip drops every flushed record on the way (it
  must: a superseded record in a flushed region would otherwise shadow the
  newer value in an SST). Merges made by builds whose drain did
  not always write this checkpoint are not supported. The open then replaces
  the records with one (`publish_merged_checkpoint`, below), whose cursor is
  the log tail.

The manager keeps no replay state for this; split and merge only seal and
splice.

The vp_heads stamped on the SSTs a record lists do NOT lower the global start: the
record's cursor is at or past all of them (flush FIFO + `checkpoint_vp_head`), so
they could only move the start back. They stand in only for a record whose own
cursor does not resolve (`vp_extent_id == 0`, or its extent left the stream); with
no cursor at all the whole-log `chosen_pos==MAX` fallback still applies. Why: one old SST that no
compaction touched anchored every open at its own flush, and GC never punches a
log extent holding live large values, so nothing ever moved that anchor — an open
after a CLEAN drain re-read the whole WAL since (observed: ~190 s, a 15.75 GB tail
extent read from an 780 MB-old cursor). The earlier rejection of "MIN→MAX" was
about a MAX over SST stamps, which can land where no durable checkpoint says; this
is the checkpoint itself, the same invariant GC's durable raise rests on.
`recover_partition: replay plan built` reports the records loaded and the
extents planned.
`recover_partition: log replay done` logs the real start, bytes, records kept vs
already covered, and time; `replay_read_bytes(part_id)` exposes the bytes to tests.
`crates/manager/tests/system_restart_replay_cursor.rs` and
`crates/manager/tests/system_merge_single_checkpoint.rs`.

## GC (Garbage Collection)

Targets the **logStream** where large values (ValuePointers) are stored.

**Trigger**: the `Maintenance` RPC is the ONLY thing that dispatches a GC —
`GcTask::Auto` (`rpc_handlers.rs`, sent by the manager's auto-policy, by
`autumn-op gc`, or by the dashboard button) and `GcTask::Force` (an explicit
extent list). There are no `trigger_gc` / `trigger_force_gc` methods and no
PS-local GC scheduler; all three were removed. The periodic 5-7 s tick
(`random_delay`) dispatches NOTHING — it only refreshes the debt gauges, which
is exactly why the basis it reads has to agree with selection (below).

**Candidate selection** (Auto arm):
1. Candidates = all `sealed_extents` (`extent_ids[..len-1]`), sorted by reclaimable
   bytes desc (includes empty sealed extents that no SST ever referenced).
2. For each candidate, `get_extent_info(eid)`:
   - `sealed_length == 0` → push to holes (empty slot, no rewrite). `run_gc(eid, 0)`
     skips the read loop and goes straight to `flush_gc_batch` (no-op) + `punch_holes`.
   - Else multi-tier filter: skip if `empty_only`; skip if `max_size` set and
     `sealed_length > max_size`; then `gc_selects(dead, sealed_length, refs,
     effective_ratio, dead_bytes_high)` decides. `effective_ratio` starts at
     `params.ratio` (default `--gc-discard-ratio`), halved when the stream's
     discard before the replay floor ≥ the `stream_debt` high-water. Before
     the floor, not all of it: the manager fills `stream_debt` from the same
     `gc_debt_high` the advisory fires on, and the advisory reads `gc_debt`,
     which is pre-floor — the relief pairs with the number that asked for it.

     `gc_selects` is the ONE definition of "will GC take this", shared with
     `collectable_debt` — the gauge the advisory fires on. EVERY writer of
     `gc_debt_bytes` goes through it: the dispatch-top store (which runs on
     every dispatch and is all the Force path ever writes), this selection
     pass, and the idle refresh tick (`Sel::GcTimeout`, re-arms every 5-7 s) —
     the last two via the basis selection publishes to
     `PartitionData.gc_debt_basis`, and the `store(0)` early exits aside, which
     mean "no sealed prefix, no debt". The idle tick overwrites selection's
     store within seconds, so agreement has to hold at all three or the
     advisory reads a raw dead-byte sum almost all the time.

     The basis stores the QUESTION the gauge asks, never one dispatch's ANSWER
     to it: `ratio_base`, the `stream_debt` high-water, and the absolute floor.
     Whether the stream is over that high-water is a fact about how much is
     dead RIGHT NOW, so the halving is re-derived on every read; storing a
     pre-halved ratio froze a live fact into standing policy, and the gauge
     went on reporting a relaxation that had since turned off. The extent FACTS
     (sealed length, refs) any pass may refresh. The POLICY only a pass the
     manager marked `gc_policy_is_standing` may define.

     That signal is EXPLICIT because inference does not work. A dispatch
     carries whatever knobs its caller passed — `autumn-op gc PART` named none,
     `--empty-only` asks for empties only (the unreachable `INFINITY` gate is
     PS-local, derived from that bool), and
     `--ratio 0.9 --dead-bytes 100G` carries a perfectly real floor — so no
     shape of the params separates the controller from an operator. Two
     earlier rules (publish unconditionally; publish whenever a floor is
     present) each let a one-off command permanently redefine the gauge: the
     idle tick re-answers from the basis every 5-7 s, so the pile scored 0
     forever, the advisory went quiet, and the bytes sat until the partition
     reopened. That is the SILENT direction of the very loop this basis exists
     to close, and it is worse than the raw sum it replaced — the raw sum at
     least corrected itself within seconds. `next_gc_debt_basis`.

     KNOWN LIMITATION, deliberately not patched: the stored policy is refreshed
     only by a standing dispatch, and a standing dispatch is raised only by the
     advisory, which reads the gauge computed FROM that stored policy. So a
     policy STRICTER than the manager's current `gc_debt_high` is a fixed point
     — gauge under-reports, advisory stays quiet, nothing refreshes it — until
     the partition reopens or someone runs a bare `autumn-op gc PART`. The
     `None` fallback covers "never had a policy", not "had one that went
     stale". Reaching it needs `gc_debt_high` to DROP between incarnations,
     which only `--policy-fast-mode` does (1 MiB), so it takes a manager
     restart or failover where that flag differs — dev and chaos, not
     production. The structural fix, if it is ever wanted, is the manager
     pushing its standing policy on the load-heartbeat reply instead of the PS
     latching it off a dispatch. A basis TTL would be hardening against a state
     we cannot produce.

     Agreement holds at the SELECTION predicate and at the replay floor: the
     gauge sees only discards before the floor (`split_at_replay_floor`), the
     same extents the punch guard allows. One gate runs AFTER both and is
     invisible to the gauge: the per-extent failure cooldown. So "no eligible
     extents to reclaim" can still coexist with a non-zero gauge — the
     over-report direction, bounded by the cooldown.

     Selection and the gauge used to be two separate expressions and they
     disagreed: the advisory fired on absolute
     dead bytes while selection asked for a ratio those bytes could not reach,
     so the policy asked every cooldown and GC answered "no eligible extents to
     reclaim" every time. Three ways to qualify:
     - RATIO — `dead / sealed_length > effective_ratio`, the original rule.
     - ABSOLUTE — `dead >= dead_bytes_high`, whatever the fraction. 3 GiB inside
       a 16 GiB extent is 0.195, under every common ratio gate, and it is
       still 3 GiB. The manager sources it from the advisory's `gc_debt_high`,
       so both ends ask the same question. `Some(0)` means no floor.
     - SHARED — `refs > 1` halves the ratio bar. The FILE is freed only at
       `refs == 0`, so collecting this side's reference is what lets the extent
       become independently owned. `refs` rides on the `get_extent_info` this
       step already does, so it costs no extra RPC — but ONLY the seal is
       authoritative: `extent_info_cache` is not invalidated by a split or by a
       sibling's punch, so `refs` can be stale-low on a split parent and
       stale-high on a child whose sibling already collected. It weights a
       heuristic; it never gates correctness. Deterministic, not
       probabilistic: an operator must be able to answer "why was this not
       collected". It is a weighting, not a promise — if the sibling never
       collects, this side has paid a rewrite and `refs` stays at 1.
3. Cap at `--gc-max-extents-per-run` (3) per dispatch.

INVARIANT (never punch on a stale/open `extent_info`): the destructive
`sealed_length == 0` fast-punch branch keys on `get_extent_info(eid)`, a CACHED read.
A now-sealed extent can linger in `extent_info_cache` as its pre-seal OPEN snapshot
(`sealed=false, sealed_length=0`); trusting that would punch a sealed extent full of
live ValuePointers as if empty → silent big-value loss. `authoritative_sealed`
(used by BOTH Auto and Force, carrying the validated `(eid, sealed_length)` to `run_gc`
so there is no check/use re-read split): `sealed` is IMMUTABLE once set, so a cached
`sealed=true` is trustworthy; a candidate that reads NOT sealed is SKIPPED — refusing to
GC anything not authoritatively known sealed (an OPEN extent reports `sealed_length==0`
but is NOT empty). The reclamation gap this could leave is closed at the SOURCE:
`StreamClient::alloc_new_extent` (seal-and-roll) EVICTS the OLD tail from
`extent_info_cache`, so GC's next `get_extent_info` fetches the authoritative sealed
state and reclaims it. We EVICT, not synthesize `sealed_length = seal_commit` locally
(the manager's `already_sealed` branch keeps the existing `L ≥ seal_commit`, so a
synthesized smaller value would make GC punch committed `[seal_commit, L)`).

INVARIANT (GC punches only after PROVING it scanned the whole extent): `run_gc`
reads exactly `want = min(sealed_length - cur, chunk)` bytes per chunk and a
short answer is an error, because an extent node whose `.dat` was truncated
answers a read past its end with code OK and a short (or empty) payload, which
`StreamClient` hands back without failing over, and the `.ck` sidecar can vouch
only for whole blocks. Stopping on a record boundary (or at offset 0) leaves an
empty carry and nothing else to notice; hence `ensure_gc_scan_complete`
requires `scanned == sealed_length` before `punch_holes`. Relocation without a complete scan would drop every live VP the
scan never saw. A LIVE node refuses such a read with an internal error (its in-memory
length still exceeds the file, so the pread fails), so the short-OK shape only
appears after the node restarted and loaded its length from the shortened file.
`crates/manager/tests/system_gc_truncated_replica.rs` (both replicas truncated
three ways, with and without `.ck`, nodes restarted; refuse, then restore,
relocate, punch, SIGKILL the PS, verify byte for byte).

INVARIANT (GC liveness is FULL VP identity, not extent_id): a scanned record is the
live version of its key ONLY if the current live VP matches `extent_id` AND `offset`
AND `len` — it points at THIS record's exact bytes. Comparing `vp.extent_id` alone
and relocating the *scanned* record's value drops a lost-update for a key with two
large versions in the SAME sealed extent (relocate old A, then scan of new B sees
the live version pointing elsewhere → skip → punch drops B). The scanned record's
absolute value offset = `buf_base_offset + record_start + val_off`, where `val_off`
comes from the single source of truth `wal_record::value_offset_in_record`
(`22+key_len`). Recovery's VP reconstruction (`lib.rs`) uses the
SAME helper. `crates/manager/tests/system_gc_multiversion_same_extent.rs`.

INVARIANT (GC never relocates a key with an in-flight WAL write): the liveness
lookup sees only the memtable + SSTs, but the write pipeline is 3-phase — Phase 1
`start_write_batch` bumps `seq_number` + encodes the WAL record, Phase 2
`append_batch` makes it durable, Phase 3 `finish_write_batch` inserts it into the
memtable. A Put/Delete between Phase 1 and Phase 3 is seq-ASSIGNED but NOT yet in
the memtable → invisible to the lookup. Because Phase 1 already bumped
`seq_number`, GC's relocation seq would be HIGHER and shadow
that write (silent lost-update / a Delete would resurrect the value). So the write
path maintains `PartitionData.inflight_write_keys` (a refcounted set of 64-bit
`inflight_key_hash(user_key)`, add in Phase 1 under the seq-assign borrow, release
in Phase 3 under the memtable-insert borrow — no await between insert and release,
so every key is always in EITHER the memtable OR the set), and a relocation's own
Phase 1 (`relocation_verdict`, under the borrow that would assign its seq) ABORTS
the extent's GC round (no relocation, no punch; retried next tick) if the key is
in the set.
Aborting (not skipping) is required: the in-flight write may never commit, so the
scanned value could stay live and must not be punched. A hash collision only costs
a spurious abort (safe). Cost is ~a couple HashMap ops + one FNV hash per key on
the hot write path. `crates/manager/tests/system_gc_inflight_wal_put.rs`.

Timing — the in-flight set and the post-await re-check are COMPLEMENTARY; neither
subsumes the other. A write moves through: Phase 1 (seq assigned + `set.add`) →
Phase 3 (memtable insert + `set.remove`) → later flushed into a new SST. GC's
verdict can land at any point, and the guard that catches it depends on where the
write is (`V_old@5` is the value GC scans; the racing Put is `K = V_new`):

```
Case A — Put still in the WAL pipeline → the in-flight SET fires:
 GC (background_maintenance_loop)                partition_loop (Put K = V_new)
  T1 lookup_in_sst_via(K).await ── yields ─────▶ Phase 1: seq 5→6; inflight_write_keys.add(hash K)
                                                 Phase 2: append (durable); Phase 3 PENDING
  T3 resume; re-check: appeared_in_mem = FALSE   (K not in the memtable yet)
     VP-identity: live VP == (E,O,L) → MATCH
  T4 relocation queued; its Phase 1:
     relocation_verdict: set.has(hash K) → YES
     ⇒ Abort, the extent round ends              Phase 3: insert K@6=V_new; set.remove(hash K)
     (no seq alloc, no relocate, no punch; retried next tick)

Case B — Put finished during the await → the RE-CHECK fires:
  T1 lookup_in_sst_via(K).await ── yields ─────▶ Phase 1→2→3 all run: insert K@6=V_new
                                                 (set add THEN remove → now in memtable, not in set)
  T3 resume; re-check: appeared_in_mem = TRUE ⇒ continue
     retry: mem branch finds K@6=V_new; VP-identity: V_new ≠ scanned V_old → skip (V_old is dead)
```

INVARIANT (no gap): Phase 3 does `insert` then `set.remove` under ONE borrow with
NO await between them, so at every instant K is in EITHER the set (Phase 1→3) OR
the memtable (post-Phase 3) — never neither. A GC verdict landing before Phase 3
is caught by the set (Case A); one landing after is caught by the re-check
(Case B). Deleting the re-check re-opens Case B; the set alone can't (it's cleared
at Phase 3). Without the set, at T4 the relocation took seq 7 and moved `V_old`
over `K@6 = V_new`.

### GC relocations go through the write pipeline

INVARIANT: a relocation is a `WriteOp::Relocate` in `partition_loop`'s pending
writes, never an append GC makes itself. GC (`flush_gc_batch` →
`submit_relocations`) queues a batch in `PartitionData.gc_relocations` and wakes
the loop (`split_wake_tx`); the loop moves it into `pending` behind the writes
already there (`take_gc_relocations`; refused while frozen for split/merge). Phase 1
runs `relocation_verdict` under the seq-assign borrow: out of range or shadowed
in the memtable → `Dead` (nothing to move), the key in `inflight_write_keys` →
`Abort`, not in the memtable and either a table GC's lookup read was replaced
since (a compaction can drop a newer delete together with the value) or a table
appended since (a flush) may hold the key (range + bloom,
`SstReader::may_contain`) → `Retry` (`newer_table_may_hold`; with an empty
snapshot any table is a `Retry`, as an empty prefix survives a compaction). GC found the value newest among the
tables it read, so with only appends a newer version can only be in an
appended one. Today GC and compaction share the maintenance gate, so only
flushes append during a GC round; the replaced-table rule does not rely on it (GC looks again, up to 4 rounds, then aborts), else it takes a seq and
rides the batch like a Put. Phase 3 inserts it in log order and answers
`Moved`. GC punches only after every relocation of the extent answered `Moved`
or `Dead`. Relocations are paced by GC's own rate limit, not counted as
foreground bytes, and never touch the memory tier (`applied` is not called).
A relocation's key enters `inflight_write_keys` like any write's, so while it is
in flight a memory-tier put of that key goes durable and a conditional write of
it drains first.

Why: GC appended its batch itself and inserted the new ValuePointers after the
append returned. That return can wait (the append that fills an extent quiesces
the stream and allocates the next one), while foreground batches leased after
it are acked, inserted and rotated. The frozen memtable's cursor was then past
records it did not hold; its flush published that cursor, GC punched the
source, and a reopen replayed from the cursor and lost every moved value
(`crates/manager/tests/system_gc_relocate_rotate_race.rs`, 8/8 lost with the
old path; sync point `set_gc_relocated_pause`). Seqs had the same flaw: GC took
its seq at the verdict, so a later-launched batch could commit higher seqs
first, and replay skips records at or below the loaded tables' max seq.

**`run_gc` for one extent (streaming)**:
```
  1. Single-VP loop (streaming): until cur >= sealed_length:
       a. read_bytes_from_extent(eid, cur, --gc-read-chunk-bytes)
       b. concatenate carry + chunk → buf
       c. process_gc_chunk(buf):
          - decode complete records left-to-right; on partial record at tail stop,
            save buf[consumed..] as carry for the next chunk
          - per record (single-VP, in_range): `gc_live_readers` looks up the
            current live version (active → imm → SSTables); if the live VP still
            points to (eid, offset, len), the value joins the batch as a
            relocation, sent through the write pipeline when the batch fills
            (see "GC relocations go through the write pipeline")
       d. cur += chunk.len()
  2. the whole extent was scanned (`scanned == sealed_length`); a carry left at
     the end is a torn tail (see "WAL-FAILSTOP") and is logged, a damaged
     record was read from another copy or aborted the scan above; the last
     batch is sent and every relocation answered
  3. punch_holes([eid]) on log_stream → manager decrements refs; extent physically
     freed when refs → 0 across all CoW-shared streams
```

**Discard map**: each SSTable's MetaBlock holds `HashMap<extent_id,
reclaimable_bytes>`, written at two points. The GC loop aggregates across all
SstReaders.
- **Flush** stores the memtable's `wal_dead`: per log extent, every WAL record
  byte except a ValuePointer's value. An inline value (<= `VALUE_THROTTLE`) is
  copied into the SST, so its record is dead once the flush is durable; a VP
  record's header and key are too. The write path tallies it once per appended
  batch (`batch_log_bytes - VP value bytes`), GC relocation the same way, and
  recovery replay per kept record (records an SST already covers were counted by
  that SST's flush; lease records are not counted on replay). The tally rides the
  memtable into the imm and `build_sst` attaches it.
- **Compaction**: dropping a VP entry (dedup/range/tombstone/expiry) adds its
  extent_id + value length. The two never count the same bytes: flush leaves
  the VP value out, compaction counts only the VP value.
- **Major compaction re-counts** (`recount_extents`): for every sealed extent
  before its inputs' cursor (moved off a sealed end, as above), the output's
  discard is SET to `sealed_length - Σ len of the ValuePointers it keeps there`.
  A major's inputs are every table, and every record below that cursor is in
  them or dead, so this is exact; it replaces the running sum, which misses
  bytes no write counted (WAL written before flushes recorded `wal_dead`,
  records whose append failed after landing). Later drops add to it as usual —
  those values were counted live. A CoW-shared extent counts only this
  partition's values as live, so after a split each child's major makes the
  extent collectable for it: each child relocates its own values and drops its
  reference, and the file goes when the last one does (one extra rewrite of
  the live data per split). Cost: one `get_extent_info` per sealed log extent
  per major, serial — cached, but after a restart each is a manager RPC once —
  and one map lookup per kept ValuePointer.
  `crates/manager/tests/system_compact_recount_discard.rs` (the tally switched
  off by `set_wal_dead_off`; red without the re-count).

Why flush and not compaction: an inline entry does not record where its WAL
record is, so by compaction time nothing knows which extent to charge. Before
this, a log extent of small values never showed a dead byte and auto GC never
took it — observed: a partition whose 4 KiB benchmark keys
were all deleted and compacted (SST 5 KB) held 204 GB of sealed log extents with
an empty discard map. `crates/manager/tests/system_gc_inline_wal.rs` covers the
write path and the replay path (each goes red without its tally). Extents
written before this change carry no such record until a major compaction
re-counts them (above).

Cost: for a small-value workload every sealed log extent is ~100% dead once its
flush checkpoints, so auto GC now reads each one end to end (finding nothing to
relocate) before punching — one extra read of the WAL volume, paced by the GC
rate limit. Do not shortcut that scan with "dead >= sealed_length ⇒ punch
without reading": the scan is what relocates a live ValuePointer.

**Discard snapshot RPC** (`MSG_GET_DISCARDS = 0x48`): `handle_get_discards` reads a
live snapshot of the partition's discard map without manager state — snapshots
`sst_readers` (no await while borrowed), calls `background::get_discards(&readers)`,
fetches `log_stream extent_ids`, filters via `valid_discard` (drops already-punched
extents), returns `(extent_id, reclaimable_bytes)` pairs. Used by `autumn-client
info`.

**Multi-tier params** (`GcTask::Auto(GcAutoParams)`): `ratio: Option<f64>` (default
0.4), `max_size: Option<u64>`, `stream_debt: Option<u64>` (halve ratio when total
reclaimable ≥ threshold), `dead_bytes_high: Option<u64>` (absolute per-extent floor —
never consulted under `empty_only`, which skips every rewrite candidate before the
predicate), `empty_only: bool`, `policy_is_standing: bool`.
External controllers compose tiers by issuing multiple back-to-back dispatches; the
PS executes exactly the params each dispatch carries. `MaintenanceReq` carries
`gc_ratio` / `gc_max_size` / `gc_stream_debt` / `gc_dead_bytes_high` /
`gc_empty_only` / `gc_policy_is_standing`.

`policy_is_standing` is the one that is NOT a tier. Every other param shapes what
THIS dispatch collects; that one says these params ARE the cluster's standing
policy, so the PS may also judge its debt GAUGE by them. Only the manager sets it —
for its own auto-policy actuation, and for a submitted op that named no gc knobs at
all, which it then fills in from cluster config so that "just GC this partition"
means the usual GC. An operator override runs exactly as asked and changes nothing
about what the gauge means; inferring the difference from which fields happen to be
populated does not work, because `autumn-op gc --ratio 0.9 --dead-bytes 100G PART`
carries a perfectly real floor.

**Busy extents are skipped before relocation.** The manager refuses a punch while
any op is in flight on the extent (a recovery, an EC conversion — nothing
preempts it), so a GC run asks first: one `MSG_EXTENTS_IN_FLIGHT` for its
candidates (`StreamClient::extents_in_flight`), right before relocating, and
skips the busy ones with the soft cooldown (`GC: skipping extents with an op in
flight`). A marker taken after the answer still refuses the punch; when the
manager cannot be asked, the punch decides.

**Cooldown classification** (`classify_gc_failure_cooldown`,
`gc_failure_cooldown: HashMap<u64, (Instant, Duration)>`): soft window (30 s) when
the failure chain contains `"precondition failed"` (the manager refusing
`punch_holes` while an op is in flight on the extent) or `"eversion mismatch"`
(stale `extent_info_cache` after an EC bump); hard window (300 s) for everything
else.

**Tunable**: `--gc-read-chunk-bytes` (default 8 MiB) — chunk size for the
streaming read inside `run_gc`.

## Admission: rate limiting + concurrency control

Background-IO admission is split into two orthogonal mechanisms mirroring the
physical resource they protect: **rates** are per-partition (IO patterns are
partition-local); **concurrency** is PS-wide (the protected resource is process RAM
— each compact/GC operation holds hundreds of MB of buffers).

| Type | Scope | Controls | Defaults | Code |
|------|-------|----------|----------|------|
| `RateController` | per-partition | fg bytes/s + fg iops + compact bytes/s + gc bytes/s | fg 1 GiB/s + 30K iops; compact 256 MiB/s; gc 128 MiB/s | `lib.rs` |
| `ConcurrencyController` | PS-wide (`Arc<>`) | compact + gc concurrency permits | compact_max=4, gc_max=4 | `lib.rs` |

`PartitionServer` carries one `Arc<ConcurrencyController>`; each `PartitionData`
carries its own fresh `Arc<RateController>` plus a clone of the PS-wide concurrency
Arc.

### RateController — per-partition rate caps

Four independent rate dimensions in one 1-second lazy fixed-window token bucket:

```rust
struct RateState {
    window_start: Instant,    // updated only when elapsed >= 1 s
    fg_bytes: u64, fg_ops: u64, compact_bytes: u64, gc_bytes: u64,
}
```

Public methods (all async, all sleep OUTSIDE the lock):

| Method | Semantics |
|--------|-----------|
| `account_fg(bytes, ops)` | fg write hot path. EITHER bytes OR ops cap reached → sleep (larger wins). Catches both 8 MiB-Put bytes-bound and 4 KiB-Put IOPS-bound workloads. |
| `account_compact(bytes)` | compact write. Sleeps until BOTH own compact rate AND fg-aware-yield allow. |
| `account_gc(bytes)` | gc write. Symmetric to compact, separate counter. |

**fg-aware yield** (inside `account_compact`/`account_gc`): yields the remainder of
the 1-s window when `fg_observed_bytes_rate > 0.8 × fg_rate` OR `fg_observed_iops >
0.8 × fg_iops` (disabled per-dimension when that fg cap is 0). Each partition checks
its OWN fg counters — a cold partition's compact doesn't yield to a hot partition's
fg pressure. INVARIANT: compact and gc counters are INDEPENDENT (saturating compact
does not throttle gc, and vice versa), so operators can budget them separately
(compact is bulk/burst; gc is sustained). Per-partition also aligns with
thread-per-core — each partition has its own io_uring and admission state on no
shared Mutex.

The lock guards synchronous accounting only; the sleep happens OUTSIDE (holding a
non-async mutex across `.await` would deadlock the compio runtime — same thread =
recursive lock = futex_wait on self):
```rust
let sleep_for = { let mut s = self.state.lock();
    Self::maybe_reset_window(&mut s); s.<dim>_bytes += bytes; compute_sleep(&mut s) };
if let Some(d) = sleep_for { compio::time::sleep(d).await; }
```
Trade-off vs continuous-refill: at the 1-s boundary you can burst 2× rate over a
~2 ms window — a feature for our 256 MB compact chunks / 4 MiB GC batches (a chunk
never gets sliced across windows).

### ConcurrencyController — PS-wide RAM cap

Each `do_compact` holds ~2× SST bytes; each `run_gc` holds one `--gc-read-chunk-bytes` (8 MiB) chunk-read +
rewrite staging. Without a global cap, `autumn-op compact ALL` would launch N
concurrent compactions and multiply peak RSS by N.

```rust
pub struct ConcurrencyController {
    compact_max: usize, gc_max: usize,
    compact_inflight: AtomicUsize, gc_inflight: AtomicUsize,
}
```
`acquire_compact() -> CompactPermit` / `acquire_gc() -> GcPermit` — atomic counters
+ 50 ms backoff loop; drop decrements. Atomic CAS (not a Mutex) is right here
because acquisitions are inherently cross-thread (multiple partition threads share
the same Arc).

### Call sites

| Path | Call |
|------|------|
| `start_write_batch` (fg hot path) | `rate_ctrl.account_fg(bytes, ops)` |
| `do_compact` (chunk + final emit) | `rate_ctrl.account_compact(chunk_bytes)` |
| `flush_gc_batch` (write side) | `rate_ctrl.account_gc(batch_bytes)` |
| `run_gc` (chunk read side) | `rate_ctrl.account_gc(chunk_len)` |
| `background_maintenance_loop` compaction section | `maintenance_gate.acquire()` then `concurrency_ctrl.acquire_compact()` |
| `background_maintenance_loop` GC section | `maintenance_gate.acquire()` then `concurrency_ctrl.acquire_gc()` |
| `handle_split_part` | `maintenance_gate.acquire()` + `concurrency_ctrl.acquire_compact()` |

A per-partition `GcRateLimiter` survives as a deprecated inner cap layered before
`account_gc`, kept for the `--gc-rate-bytes-per-sec` flag (distinct from
`--admission-gc-rate-bytes-per-sec`).

### Configuration

Every PS tunable is declared in `crates/params/src/ps.rs` (`PsParams`) and lives
in one process-wide instance, `autumn_partition_server::params()`; `autumn-ps
--help` lists them all. No PS tunable is read from the environment.

`[runtime]` parameters are read on every use so an override applies at once:
the five admission caps (`RateController::caps`, each accounting call),
`--major-compact-parallelism` / `--gc-parallelism` (`ConcurrencyController::caps`,
each acquire), `--gc-rate-bytes-per-sec` (`GcRateLimiter::account`, each batch)
and the `--compact-*` minor policy (`minor_policy()`, each selection). Tests
build fixed-cap controllers with `RateController::new` /
`ConcurrencyController::new`. Startup-only parameters can be read once where
they are consumed (block cache size at `PartitionServer` construction, extent
size at partition open).

The overrides come from the manager (`autumn-op config set ps.<flag> <v>`):
`fetch_runtime_config_once` runs at startup and on every authz poll
(`--config-poll-secs`, and on an authz refresh request), and installs the `ps.`
entries through `autumn_params::Installed` — only when they changed, so an
unchanged poll logs nothing. A fetch that fails keeps what is installed; an
entry dropped from the set goes back to the flag value. An entry that fails
`PsParams`'s cross-field check against this process's flags is refused (logged
`runtime override refused`) and keeps the old value; the other entries apply.

`0` on any rate flag = unlimited for that dimension (per-dimension opt-out).

**`--max-extent-size-bytes`**: the threshold at which a stream's tail rolls a fresh
extent. Enabled by widening every extent byte position on the read+append path from
`u32` to `u64` (wire `AppendReq.commit` / `AppendResp.offset/end` /
`ReadReq.offset/length` / `CommitLengthResp.length`; persisted `ValuePointer`
16→24 B, `SstLocation`, `TableLocations.vp_offset`, SST `MetaBlock.vp_offset`,
`TableMeta.offset/len`). Bigger extents = fewer extents = less manager/etcd metadata
pressure. Flows through `params().max_extent_size_bytes` → `max_extent_size_bytes()`, read
at both `StreamClient::new_with_owner_epoch` sites (P-log + P-sst). With EC + 16 GiB
extents a shard exceeds 4 GiB, so `read_shard_from_addr` chunks internally to keep
each `MSG_READ` under the frame's `payload_len: u32` ceiling.

## Partition Split

`handle_split_part` runs on a task spawned on the P-log runtime (its awaits
would otherwise block `partition_loop`, which must run the drain), so all
partition-state mutations stay on the partition thread.

**One split per partition, refused at entry.** `split_pending` is set on the
handler's first line and cleared at its return; a second split is answered
`split already in progress` at once. Checked any later, it queued on the
`maintenance_gate` behind the first and then cut the partition again, so a
retry of a split whose reply was lost became a second split
(`split_op_outcome.rs`, `a_second_split_on_a_partition_with_one_pending_is_refused`).

**A split that froze and did not finish poisons its partition; it never
unfreezes.** Every exit of `split_part` after `frozen_for_split` is set, except
the success reply, sets its `poisoned` cell, and `check_freeze_ttls` does the
same for a freeze held past `FREEZE_TTL` (a wedged handler). The partition
stays frozen (writes refused) and `split_pending` stays set (no second split
on a partition about to reopen); the split task sends its reply, waits until a
load report the leader accepted (`CODE_OK`; a standby answers
`CODE_NOT_LEADER`, and the report goes to the leader once the heartbeat loop
has found it) has carried the failure outcome
(`PartitionMetrics::outcome_reported`, at most `SPLIT_OUTCOME_REPORT_WAIT`,
15 s, and no longer than the freeze TTL, which poisons first; no wait for an
untracked split), then `poison_partition`: the loop exits
and region sync reopens the partition from the manager's layout, split or not
(fresh owner epoch, takeover fence and seal, so nothing is acked on a tail the
manager sealed). That covers the drain, `commit_length` capture and P-sst
barrier failures, every commit-phase failure — a lost reply or timeout, a
refusal such as `already ended` or `captured tail moved`, the freeze budget
running out. A refusal after an
attempt whose reply was lost proves nothing: that attempt may have committed,
and an unfrozen partition then served the old range on the sealed tails, every
write it acked there gone at the next open. The cost is the partition's
unavailability for the wait and the reopen on a failed split.

**The layout the reopen reads is not final while the commit is in flight.**
The PS gives a split up when its freeze budget runs out, not when the
manager's commit has an outcome: the manager may still be inside its etcd
txn, or settling one whose reply was lost (etcd already split, its memory not
yet). The reopen then reads the pre-split region and the commit lands, or
reaches memory, during the open. So the open reads its region again after
acquiring the owner epoch (`fetch_regions`, one more `MSG_GET_REGIONS` per
open) and refuses the open when this partition's `(rg, three stream ids,
region_epoch)` differs from what region sync handed it, or the region left
this PS; the open backoff applies and the next region sync opens the new
layout. That re-read is current because the manager answers a
`partition/<id>` acquire only once any partition-layer commit in flight is in
its memory (manager CLAUDE.md, "`multi_modify_split`"), and because it asks
the manager that granted the acquire: another one (a deposed leader still
routing from its memory) may not have the commit. Without either the reopened partition served the old
range at the old region epoch until the next region sync, and every
right-half write it acked was gone
(`crates/manager/tests/split_late_commit_reopen.rs`: the split's etcd write
held past the freeze budget, or sent with its reply lost and the settlement
held; the open parked by the test sync point `set_open_pause` before its
acquire or while it waits at the manager (`ACQUIRE_LAYER_WAITS`); 84-86 of
84-86 writes lost on the code before; ablations: no re-read → all three cases
red, the acquire not waiting → the settled case red with writes lost, and the
case committing during the acquire red only on its "split committed"
assertion: the split's owner-lock compare refuses that commit, nothing lost).

The wait is what gets the PS's reason into the op: a partition that exits at
once takes its reply and outcome along, and the manager, finding the
partition's owner epoch moved, ends the op with only "partition N was reopened
... before the split committed" — on any PS's next report, before the reopened
partition's own. When the split did commit, region sync sees the new layout
and reloads the partition within ~2 s, so it is unavailable only that long
(the split task's wait runs on to its bound and poisons the old, dropped
cell); the op has already succeeded. Outcomes no accepted report carried by the time
`sync_regions_once` drops a handle go to the partition's next open
(`carried_outcomes`; pruned, with a warning, if the partition left this PS).
That is best effort: the manager usually settles the op on the owner-epoch
move before the reopened partition's first report.

Regressions: `crates/manager/tests/split_lost_reply_unfreeze.rs` (the split
reply dropped by a proxy; 40 of 40 writes acked over 20 s afterwards lost when
the failure path unfreezes; and the PS reopening the partition itself, both
halves served), `split_op_outcome::a_split_failing_after_its_reply_timeout_reports_the_ps_reason`
(the op's error is the PS's).

**A submitted split reports its failure on the load heartbeat.**
`SplitPartReq.op_id` (0 = untracked) rides into `multi_modify_split`, where the
manager closes the op on commit. Every `Err` of a tracked split is also pushed
to the outcome ring (`push_maintenance_outcome`, kind split), because the
manager may have stopped waiting for the reply; success is not pushed, the
commit already ended the op. The phase sample carries the op id too, which is
how the manager knows a split it stopped waiting for is still running. It has
its own slot (`PartitionMetrics::split_phase`): a split waits at phase 1 on the
maintenance gate while a compaction or GC publishes and then clears the shared
slot, and a submitted split left unreported for 30 s is judged not running
(`a_split_queued_behind_a_maintenance_op_keeps_its_phase`).

**It reports a phase on every load heartbeat** (`MaintenancePhaseGuard`, six
phases; see the manager guide for why they are phases and not bytes). Two things
about it are load-bearing:

- The guard clears the slot **on drop**, not at each exit. This function has a
  dozen ways out — three `?` through `poison_on_err`, two barrier timeouts,
  the TTL aborts — and a list of clear-sites goes stale the first time somebody
  adds an early return. A missed one is worse than no reporting: the slot rides
  every later heartbeat, and the NEXT split on this partition spends its whole
  pre-freeze stretch (gate wait, median scan) with no sample of its own, so the
  stale phase gets stamped onto it and then walks backwards.
- Phase 1 is published **before** `maintenance_gate.acquire()`, deliberately.
  That wait, and the SST median scan after it, are where a split actually sits —
  including through the `has_overlap` retry loop — and it is not frozen there.
  Phases 2–3 are the frozen ones, bounded by `FREEZE_TTL` (30 s).

```
handle_split_part(req):
  1. Reject if part.has_overlap == 1 (run major compaction first)
  2. Fetch authoritative range from manager via MSG_GET_REGIONS
       (`StreamClient::get_regions`, the manager rotation) — PS-local part.rg
       is set at open and NOT refreshed for already-open partitions, so after a
       previous split it still spans the pre-split wide range; picking mid_key
       against the stale rg yields keys the manager's narrowed range rejects.
  3. mid_key SELECTION — two sources:
       EXPLICIT (req.at_key = Some(key)): validate key STRICTLY inside auth_rg
         (start, end) (== start / == end / out-of-range → InvalidArgument), use
         verbatim. SKIPS the SST scan AND the `>= 2 keys` gate — an empty / near-
         empty partition can be split (presplit primitive). at_key is a RAW byte
         string; the PS is namespace-agnostic (CLI assembles the prefix).
       MEDIAN (req.at_key = None): user_keys = unique_user_keys(part).filter(
         in_range(auth_rg)) (sorted, dedup, tombstone-/expired-filtered; auth-rg
         filter drops CoW-shared SSTable keys spanning the old wide range)
  4. MEDIAN only: if user_keys.len() < 2 → FailedPrecondition
  5. flush_memtable_locked(part): rotate active + flush all imm via P-sst
  6. mid_key = user_keys[len/2] (MEDIAN) or req.at_key (EXPLICIT)
  7. commit_length on each of {log, row, meta} stream
  8. multi_modify_split(mid_key, part_id, sealed_lengths) on manager
       (retried with backoff 100ms → 2s until the freeze budget runs out;
        stops at once on "split captured tail moved", on the manager's
        refusal of an op it has already ended, and on an EC conversion or
        recovery in flight on a source extent ("in flight on extent") — those
        run for minutes, and waiting here held writes frozen for the whole
        budget; the manager waits for them before dispatching)
  8b. Row-stream invalidate BARRIER to P-sst (see below), INSIDE the critical
       section BEFORE the manager seal; await the ACK. Then invalidate the log +
       meta stream workers (part_sc.invalidate_stream) — the manager sealed the old
       tails; without invalidation stale workers keep appending past sealed_length
       and recovery misses that data.
  9. Narrow PS-local part.rg to [auth_rg.start, mid_key), re-evaluate has_overlap
       (each sst_reader's smallest/biggest vs new rg), bump p.region_epoch locally,
       publish the new tuple to opened_with_shared (see region_epoch section).
```

After split, both children's on-disk SSTables still span the pre-split range (via
CoW-shared extents), so the left (source) immediately observes `has_overlap = 1` and
refuses subsequent splits until major compaction drops the out-of-range keys. The
right (new) partition is opened by `sync_regions_once`, where `open_partition`
evaluates overlap against its authoritative range and likewise sets `has_overlap = 1`.

**Split serialisation (single `maintenance_gate`):** `handle_split_part` acquires
the per-partition `maintenance_gate` (a `CompactionGate::new(1)`, max=1, held by
`background_maintenance_loop` around BOTH its compaction and GC sections) before
`flush_memtable_locked` / `commit_length`. Holding it guarantees neither a
`do_compact` (`compact_row_append` racing the row_stream seal) NOR a `run_gc`
(log_stream append racing the log seal) is in flight while split seals — the merged
loop runs only one at a time. RAII-held through `multi_modify_split` + the P-sst
barrier ACK, then `acquire_compact` (PS-wide RAM cap) is acquired inner. **Lock
order**: compaction/split are gate-first (`maintenance_gate → acquire_compact`); GC
is **permit-first** (`acquire_gc → maintenance_gate`) so a GC queued on the global gc
permit doesn't hold the gate and block a same-partition split. Acyclic because GC
uses `acquire_gc` (GC-exclusive) and split/compaction use `acquire_compact`
(`acquire_gc → maintenance_gate → acquire_compact` has no back-edge). Compaction MUST
stay gate-first to match split, else `acquire_compact ↔ maintenance_gate` cycles.

## Crash Recovery (`open_partition`)

```
  0. Wait until every stream's tail answers a commit_length probe — infinite retry,
       5s backoff (an extent node may still be starting); then the takeover fence
       (`fence_tail`, below); then SEAL every open tail (`StreamClient::seal_tail` →
       `MSG_SEAL_TAIL`) at the min over the replicas that answer, without a new
       tail (the first write allocates one). Replay reads exactly the sealed
       length and no later append can truncate or extend what was replayed
       (docs/seal_length_design.md §2). With an extent node down, the wait loop
       and the seal each pay its 5 s probe timeout per stream. Before this, replay read an OPEN tail to
       the min over the replicas it reached while the next append computed its
       commit over ALL replicas: a replica missing at open and back by then got
       a replayed (already read) record truncated off the log — red in
       `crates/manager/tests/write_outcome_settled.rs` without the seal. The seal
       comes AFTER the fence: sealed first, the previous owner could still append
       past the seal and be acknowledged.
  1. Read the last TableLocations record of each metaStream extent holding one
     (another copy when it does not decode, else the open fails); load the ones
     `select_checkpoint_records` keeps (see "Checkpoint kind")
  2. For each location: read SST bytes from rowStream (META TAIL only), open SstReader
  3. Compute max seq_number + VP head from SSTables
  4. Replay logStream from VP head forward (committed-clamped, 64 MB chunked-carry):
       decode WAL records, re-insert into recovered memtable (active); large values
       (>4KB) via VP; records with ts ≤ max_seq (already in SSTables) skipped
  5. PartitionData.active = recovered memtable (preserves unflushed entries)
  6. Log final state (`open_partition: ready` with tables/sst_readers/has_overlap/
     max_seq/vp_extent_id/vp_offset)
  7. Spawn P-sst OS thread (flush_worker_loop on own compio runtime)
  8. More than one checkpoint record (a merge's sources): publish one merged record
     before serving (`publish_merged_checkpoint`)
  9. Spawn P-log background tasks on this thread (maintenance loop, flush loop,
     accept loop, dispatch)
```

The logStream replay + GC both read via `StreamClient::read_bytes_from_extent`, which
chunks internally so a >2 GiB sealed extent never EINVALs.

INVARIANT (concurrent opens): `sync_regions_once` fans out the opens via
`futures::stream::iter(to_open).buffer_unordered(--open-parallelism=64)` so a PS
inheriting N partitions (full takeover) doesn't pay ~N× the single-partition recovery
wallclock (each recovery runs on its own thread/core and is latency-bound). Race-free
because port ordinals are reserved synchronously per open
(`used_port_ords.borrow_mut()` before any await) and owner locks are per-partition
keys, so no cross-open shared-RefCell borrow is held across an await. Gating
(already-open / backoff) is applied UP FRONT; results (insert handle + backoff
record) as each open completes. `--open-parallelism` caps only the manager-RPC burst;
there is no core budget (P-logs share cores past the cpuset's length).

Corrupt historical checkpoints are repaired out of band (a one-off `repair-metastream`
that appends a fresh checkpoint record); `recover_partition` stays strict and
authoritative — do not add silent normalization to the reopen path.

## Fault Recovery: poison and reopen

If `partition_loop` receives `CODE_LOCKED_BY_OTHER` from the stream layer (a newer
partition owner took the lock), it sets `poisoned`; the loop checks it each
request and exits, preventing split-brain.

A failed log append whose outcome is unknown poisons the partition too
(`background::must_reopen`). The stream worker does not retry a failed append:
it seals the tail at its acked length and moves on, which makes the batch
certainly not applied — unless that seal did not land there (manager
unreachable, another seal in place). Then the error carries
`APPEND_OUTCOME_UNKNOWN`: the batch may sit on some replicas of a tail that is
still OPEN, so only a seal decides whether it counts. Keeping the partition serving left that open for as long as
the stream took no further append, while reads said the key was absent; a crash
then made the write appear (`write_outcome_settled::a_failed_write_reads_the_same_after_a_crash`,
red without the marker check). Poisoning reopens the partition at once, and the
open seals the tail before replay. A failure that is not applied (nothing
sent, or sealed out by the worker's roll) does NOT poison: after the
reopen sealed the tail, every write with RF = node count and a node down fails
that way, and reopening for each took reads down with it
(`writes_failing_before_they_are_sent_leave_the_partition_serving`, red when
every failure poisons). The writers get `OutcomeUnknown`
(`WriteResponder::send_outcome_unknown`; batch status `CODE_OUTCOME_UNKNOWN`) when the
batch was sent, `Unavailable` (`send_unavailable`; `CODE_UNAVAILABLE`, "not applied")
otherwise; the reply to a poisoning
batch is usually lost with the partition's own connections when its thread
exits (`ConnectionClosed`). The SDK retries puts, deletes and batch ops on both
and reports `OutcomeUnknown` to the caller when the write still fails after an
attempt that may have applied (a conditional write: at once; client CLAUDE.md
"Write outcomes"). A request handed
to a partition that went down gets `Unavailable` ("partition thread closed") from
`delegate_round_trip`; one still in the request channel or in flight when it went
down, `OutcomeUnknown` ("partition response dropped"). A request still in the
channel was never read, so this
over-states it — a `compare_put` among them reports `OutcomeUnknown` where a retry
was safe. Answering them before the thread exits does not reach the client: the
runtime is dropped right after, before its io_uring submits the replies. Every drain that awaits
completions (`drain_and_shutdown`, the compare-write admission drain) stops at
the first poisoning one; a fence poison from the flush path (`poison_for_fence`)
likewise drops the batches still in flight unanswered. The classifier
`background::is_locked_by_other` matches the "LockedByOther" substring across the
WHOLE anyhow chain (`{e:#}`, not plain `{e}` which shows only the outermost
`.context`). It fires for BOTH fence layers: the EN's native `CODE_LOCKED_BY_OTHER`
AND the stream client's typed `ManagerError` fence for a manager-side
`ensure_owner_epoch` rejection (stale `owner_epoch`). INVARIANT: the poison → reopen
→ fresh-epoch re-acquire path is the ONLY sanctioned recovery — never re-acquire a
stale epoch in place.

**Liveness closure**: the poison makes `partition_loop` break → `partition_thread_main`
returns → the runtime drops (accept loop, ps-conn tasks, flush loop). But the
`PartitionHandle` would SURVIVE in `self.partitions`, so with an unchanged `(rg,
streams, region_epoch)` tuple `sync_regions_once`'s `contains_key` skips the reopen
forever (zombie: safe fencing but not live). So `sync_regions_once` DROPS any handle
whose partition thread `is_finished()` (one atomic load per partition per ~2 s tick),
making the manager's region map the arbiter that same tick:
- still assigned here → reopen → `acquire_partition_owner_epoch` gets a FRESH epoch →
  partition resumes;
- moved away (rebalance) → not in `wanted` → stays closed. Also self-heals a crashed
  partition thread.

**No region sync across a graceful shutdown.** `PartitionServer.shutting_down`
(set first thing in `shutdown()`) makes `sync_regions_once` a no-op and empties
the heartbeat's `open_parts`. Two things make that hold:
- It is `Rc<Cell<bool>>`, like `current_mgr`: region sync and the heartbeat run
  on CLONES of the server, and a by-value `Cell` never told them about the
  shutdown. Region sync then reopened a partition the drain had just closed —
  through the dead-thread path above, or because its region tuple changed — and
  `shutdown()` waited out its thread-join deadline on the new handle.
- A pass already past its flag check would act on the regions it fetched after
  the drain. Each pass holds `sync_pass` (an async mutex) for its whole run, and
  `shutdown()` takes it after setting the flag and before snapshotting the
  partitions to drain, so the in-flight pass finishes first and anything it
  opened is drained with the rest. An open retries its stream checks without
  limit, so that wait has the drain's deadline (`SHUTDOWN_TIMEOUT_MS`); past it
  the drain proceeds and the WAL covers what the pass opens. So a stop spends
  the drain's deadline up to three times before `graceful shutdown: complete`
  (pass wait, drain, thread join): 180 s at the default. The lock also
  serializes the heartbeat's re-register sync with the 2 s tick.
`crates/manager/tests/system_ps_shutdown_region_sync.rs`: a clone's sync after
shutdown (red with a by-value flag), and a pass held in its `get_regions` call by
a pausable proxy while the region changes under it (red without the wait).

## Heartbeat must outlive `sync_regions_once`

Every heartbeat also reports `open_parts` (`(part_id, region_epoch)` of each
handle whose thread is alive; empty once `shutting_down`), and `shutdown()`
sends one such beat before draining. That is what the manager judges readiness
by — an early heartbeat is exactly why liveness alone cannot mean ready
(`crates/manager/CLAUDE.md`, "PS liveness").

`finish_connect` spawns `heartbeat_loop` immediately after `register_ps` succeeds,
BEFORE the (potentially 10+ s with hundreds of MiB unflushed WAL) `sync_regions_once`
— else the first heartbeat lands AFTER the manager's `--ps-dead-timeout-secs` (10 s) evicts
the PS, leaving every region's `ps_addr` permanently `unknown`. `heartbeat_loop` also
decodes the manager `CodeResp`: on `CODE_NOT_FOUND` (unknown `ps_id`) it WARN-logs and
re-runs `register_ps` + `sync_regions_once`, so a transient eviction self-heals.
That re-sync takes `sync_pass` like any pass, so while a tick's pass (opens
included) runs, the heartbeat task waits for it and sends no beat.

## Data-plane authz enforcement (`authz.rs`)

The PS is the KV-layer enforcement point for principal grants. It holds
ONLY the manager's PUBLIC keys (fetched via `MSG_GET_AUTHZ_CONFIG`, cached in
`PartitionServer.authz: Arc<AuthzState>`, refreshed by `authz_config_poll_loop` every
`--config-poll-secs`, 30 s). A write to a namespace the config does not know, or a
CLIENT_AUTH with an unknown kid, asks for an early fetch (at most once a second). A
namespace's first miss is answered `Unavailable` (the SDK retries and a just-created
namespace is admitted); it becomes the terminal `NamespaceUnknown` only against a config
installed after that first miss (`AuthzState::on_miss`, `MissLedger` — "fetched
recently" is not enough). An unknown-kid CLIENT_AUTH is still refused (PermissionDenied);
the SDK's retry binds once the fetch landed. Until the first config is installed the
loop retries every 5 s.
It verifies a capability token ONCE per connection and enforces a byte prefix + `exp`
check per request — it NEVER calls the manager to enforce.

Until a CLIENT_AUTH succeeds on a Client connection while authz is on, its frames
are capped at `CLIENT_CONTROL_MAX_PAYLOAD` (1 MiB, `ConnGateState::frame_limit`, set
after each read and before each decode in `push_frames_to_inflight`): every PS
client opcode is keyed and refused anonymously anyway, and the decoder reserves a
frame's whole announced length from its header (crates/rpc/CLAUDE.md "Receiving
into the decoder"). The idle read branch pushes its first frame before decoding the
next, so a pipelined CLIENT_AUTH lifts the cap for the frame behind it
(`an_unauthenticated_client_s_large_frame_drops_the_connection`).

**OPT-IN.** `AuthzState.is_enabled()` is a single relaxed `AtomicBool` load; false (no
signing key configured cluster-wide) ⇒ the whole gate is skipped, so fuse / kvcache /
dev pay nothing. `enabled` flips true only after the config poll installs a keyring.

INVARIANT: handle_ps_connection accepts mandatory VERSION_HELLO before its
business decoder or keepalive dispatch. No silent/legacy admission exists.
ConnGateState carries the negotiated protocol and authenticated principal.
authz_gate checks the service/role/opcode before business DTO decoding, then
performs existing authorization. Bulk checks occur before value allocation and
again after receive so expiry/revocation during await cannot bypass them.

- Peer/Admin connections prove the cluster secret (PEER_AUTH) right after
  VERSION_HELLO in `handle_ps_connection`. split / maintenance are outside the
  client surface, so that is their gate: there is no admin-token prefix.
- protocol admission uses the client interval or exact peer/admin wire. The
  real socket test a_client_outside_the_window_is_refused_before_its_write_reaches_the_partition
  runs with authz OFF. A refused client sends its Hello and a Put in ONE write,
  so the Put is already buffered when the Hello is judged, and it must never
  reach the partition loop; an admitted client's Put is answered, and its
  MSG_SPLIT_PART is refused PermissionDenied without reaching the loop.
  Ablations: admitting a mismatched client, or skipping `check_opcode` in
  `authz_gate`, each turn it red.
- handles `MSG_CLIENT_AUTH`: `verify_client_auth` (sig + `aud == cluster_id` +
  `nbf`/`exp`) binds the per-connection `principal: Option<BoundPrincipal>`. When
  authz is OFF, CLIENT_AUTH is a no-op OK so an authz-aware client still works against
  a non-authz PS.
- else runs `authz_check(msg_type, payload, principal, …)`: per the request's user
  key(s), `check_key` (EVERY key ⇒ require an unexpired token whose
  `allowed_prefixes` covers it; kid still in the live keyring; anonymous ⇒ denied —
  there is no protected-prefix list) / `check_range`
  (whole scan interval ⊆ one allowed prefix). Reject ⇒ a `PermissionDenied` frame is
  emitted and the frame NEVER reaches serve/delegate.

**Bulk writes retain authorization and pooled receive together.** A pre-receive
rejection leaves the frame in the decoder for normal consumption/rejection; an
admission-time rejection replies after pooled receive and drops its value without
enqueueing it. The inline depth-one round trip and single-inflight receive pause
are gone: a single received frame does not establish client pipeline depth.
Cached GET handlers that finish on their first poll append their replies directly
to the output batch. Suspended handlers remain pinned in the in-flight queue, so
the first poll never cancels an operation or blocks receive. A single output
buffer uses `write_all`; multiple buffers retain the chunked vectored writer.

**Load-bearing INVARIANTS (breaking 1 or 2 = silent access outside a principal's grants):**
1. Any new frame-dispatch path (a new local-serve fast path, a new inline handler off
   the ps-conn task) MUST route through `authz_gate` before serving — the gate is the
   only enforcement point.
2. Any new client data-plane msg_type carrying a USER KEY MUST get an arm in
   `authz_check` that extracts the key and calls `check_key`/`check_range`. The
   catch-all `_ => None` admits ungated (correct only for non-keyed admin ops).
3. Any new CLIENT-facing msg_type MUST be classified in
   `autumn_rpc::client_hello::is_client_surface_ps_msg`. Missing there is not a
   permission hole but a compatibility one: the message lands outside the client
   window silently, so a future floor move would not cover it.

Wire: `MSG_CLIENT_AUTH` (0x55) + `ClientAuthReq/Resp`; `StatusCode::PermissionDenied`
(7). SDK auto-mints/renews the token and sends CLIENT_AUTH on each PS connection
(`ClusterClient::set_principal_credential`); `AutumnError::PermissionDenied` is terminal
(not retried).

### Layer-A — a client's put must target a REGISTERED namespace

`authz_gate` runs TWO checks, both against one `snapshot()` of the installed
config, so a config refresh can't pair a flag from one config with data from
another.
- **Layer-A** (`check_layer_a`): a **put-class** frame (`MSG_PUT`/
  `MSG_BATCH_PUT`/`MSG_COMPARE_WRITE`) from a **client** connection whose key falls
  under NO registered namespace prefix (`AuthzInner.namespaces`, from
  `GetAuthzConfigResp.namespaces`) is rejected with `StatusCode::NamespaceUnknown` (8).
  TOKEN-FREE — pure `starts_with` against the registry; anonymous connections checked
  too. Always on, INDEPENDENT of the signing key: an empty registry (nothing is
  registered by default) admits no client write. A miss against a config that may
  be older than the namespace (or no config fetched yet) asks for a fetch and answers
  `Unavailable`, so the SDK's retry is judged against the fresh config.
  Admin and peer connections proved the cluster secret and are not held to
  namespaces (the in-process test suites write bare keys over them).
  delete/get/range are NOT Layer-A gated (Layer-A only prevents creating UNOWNED
  data via writes; reads/deletes are Layer-B's job).
- **Layer-B** (`authz_check`) runs after, gated by `snap.enabled`.

## Range memtable window

`handle_range` sees a WINDOW of the memtable, not all of it:
`collect_mem_items_for_range(part, seek, cap)` takes `[seek, ...)` from the
active memtable and each imm, at most `cap = max(4 x limit, 4096)` entries per
run, and does NOT clone values (`RangeEntry.value` is always empty — range
answers keys).

The full snapshot it replaced (`collect_mem_items` → `snapshot_sorted`, still
used by the split path, which genuinely needs everything) cloned every key and
every value in the memtable AND every imm, then sorted the result — O(memtable)
per REQUEST, independent of the page limit. Measured in release: 66.5 ms at
500k entries of 64-byte values, 124 ms at 512-byte values, 212 ms at 1M
entries. That fixed per-page cost is what made a full-prefix walk quadratic: a
2M-key wipe spent 588 s, nearly all of it re-snapshotting. Windowed, the same
page costs a flat ~215 µs and the wipe is bounded by the partition's write
ceiling instead.

**The BOUND is correctness, not tuning.** When a run truncates,
`collect_mem_items_for_range` returns the MINIMUM last-key over the truncated
runs — the first point past which ANY run goes blind. Reading past it would
serve SST entries whose newest version is a memtable entry the scan never
loaded: in the wipe workload, keys whose tombstone is outside the window.
Ablation: with the bound removed, 1024 deleted keys come back starting exactly
at the window boundary.

**The window MUST NOT be visible on the wire.** At the bound the merge REFILLS —
another window from `Excluded(bound)` — and keeps going; it never returns a
short page because it ran out of window. `has_more` stays `out.len() == limit`
and a short page still means the prefix is exhausted. Reporting truncation
instead silently drops keys two ways, both verified in-repo: the two fuse
extent loops page by `n < limit` and never read `has_more`, so they stop early; and
`ClusterClient::range` advances its cursor to the partition's END key on a page
it believes complete, so a truncated page in a non-last partition leaves a
permanent gap in the middle of the scan.

Exhaustion is the subtle case: with a bound set, BOTH iterators running dry
proves nothing, because the memtable may hold more past the window. So
exhaustion refills too, and only a refill that comes back empty ends the scan.
Ablation: one user key with more unflushed versions than the window holds, and
nothing in an SST — stopping at the bound returns a 1-entry page and calls the
prefix finished while every later key is still in the memtable. Refills
terminate because each one starts strictly past the previous bound.

## Range paging: `start` is INCLUSIVE; "after K" = `K ++ 0x00`

`RangeReq.start` begins the scan at that key, inclusive. To resume strictly
after key K, pass `K ++ 0x00` — exact for arbitrary user keys, because:

- `K ++ 0x00` is K's immediate successor in user-key byte order (every user
  key > K is ≥ `K ++ 0x00`), and
- the internal-key comparator orders by user key FIRST, so the seek lands
  after every MVCC version of K and at-or-before every version of every later
  user key — a real `K ++ 0x00 ++ …` key included (start is inclusive).

Nothing is double-counted and nothing is skipped. The range paging tests pin
the page-boundary property.

History: under the old separator encoding (raw-byte order over
`user ++ 0x00 ++ suffix`) this idiom was a trap — `K ++ 0x00` seeked BEFORE
K's own versions (boundary key re-served, silent double-count at every page
boundary), while `K ++ 0x01` silently LOST any `K ++ 0x00 ++ …` key — so
callers had to pass the previous page's last key and drop the duplicate. The
comparator removed that whole class of construct-a-key-just-after-K bugs.

## region_epoch check (TiKV-style)

Each `PartitionData` carries `region_epoch: u64`, populated at open from
`MgrRegionInfo.region_epoch` (manager bumps on every `rg` rewrite — split / merge).
Hot-path handlers compare the request's stamped `region_epoch` against
`p.region_epoch`; mismatch returns `StatusCode::FailedPrecondition` so the SDK's
`Err`-arm refresh path engages. Check sites: `handle_get` / `handle_head` (before
in_range), `handle_range` (at top — **load-bearing**: without it a stale-epoch range
silently filters out-of-range keys and returns a partial `Ok(RangeResp)` the SDK
can't detect), `enqueue_put` / `enqueue_delete` / `enqueue_stream_put`
(`handle_incoming_req` snapshots `(region_epoch, part_id)` under one `borrow()`).
`0` on the wire = "skip check" (tests/bench/legacy); production callers always stamp
non-zero from `ClusterClient.lookup_epoch_for_part`.

`RangeResp.cur_end_key` carries `p.rg.end_key` as a ResumeSpan cursor; the SDK uses
it to advance across partition boundaries within one `range()` call, so a split
mid-scan auto-resolves. `PartitionHandle.opened_with` is `(rg, log/row/meta,
region_epoch)` so `sync_regions_once`'s drop+reopen check catches an epoch bump even
if rg byte-matches.

INVARIANT: `handle_split_part` MUST bump `p.region_epoch` locally (in-place) AND
publish the new tuple to `opened_with_shared`. The manager bumps the region epoch in
lock-step with rg rewrites, but the partition thread can't see that until the next
`sync_regions_once` drops+reopens (seconds, expensive) unless it updates its own copy.
- Without the in-place bump: a `range()` in the gap routes to a partition whose
  `p.region_epoch` still matches the SDK's stale cached epoch — the check passes,
  `handle_range` filters against the just-narrowed `part_rg`, returns left-only
  entries with `cur_end_key = mid`, and the SDK loops back to the same partition → the
  user sees an empty list. (SDK also falls back to `refresh_regions` + retry on the
  cursor-non-advance trip as a second defensive layer.)
- Without publishing to `opened_with_shared`: the next `region_sync_loop` tick sees
  the stale snapshot `!= latest` and drops+reopens the SOURCE partition (full
  `recover_partition` + a new port) even though its in-memory state is already
  correct → a 5–60+ s outage on every split. `PartitionHandle.opened_with` is
  `Arc<parking_lot::Mutex<(Range, u64, u64, u64, u64)>>` shared with
  `PartitionData.opened_with_shared`; `handle_split_part` writes the post-split tuple.

Only the **right child** still has an inherent open window (a brand-new partition
opened from scratch on its assigned PS, ~2 s tick + `open_partition`). The SDK
absorbs it via TiKV-style retry (`MAX_PS_REFRESHES = 10`, base 100 ms, cap 2000 ms,
cumulative ~9 s), deliberately NOT large enough to mask multi-minute PS-side bugs of
this shape. INVARIANT: any future in-place updater of `PartitionData.rg` /
`region_epoch` (e.g. a merge-survivor widening) MUST follow the same pattern (update
local fields → release `borrow_mut` → fresh `borrow` + lock `opened_with_shared` →
write the new tuple), else the partition gets needlessly torn down next tick.

## SSTable Format

### File Layout
```
[Block 0][Block 1]...[Block N][MetaBlock bytes][meta_len: u32 LE]
```
The last 4 bytes are `meta_len` — used by `SstReader::open` to locate the MetaBlock.

### Block Layout (64KB target, max 1000 entries)
```
[Entry 0]...[Entry N][entry_offsets: N×4B LE][num_entries: 4B LE][crc32c: 4B LE]
```

### These formats do not evolve; a change is an exceptional event

**SST, WAL record and checkpoint formats do not change in the normal course of
work.** Not "change them with a `VERSION` bump", not "keep a
parser for the old shape".

The reason is the migration rule for persisted data (`crates/manager/CLAUDE.md`,
"Cluster identity, version, and capacity"): a persisted format change is delivered by a conversion (a
subcommand of the one conversion binary) run once against a stopped cluster, never by
compatibility code in the servers.
These bytes live inside every extent, at terabyte scale, so rewriting them is a
decision of its own, made only for one specific need.

It has been taken twice: MetaBlock v2 added `num_entries` / `num_deletions`
(the tombstone count) for the deletion-triggered compaction, and v3 dropped a
per-table list nothing read. The server reads **only v3**: another version
fails to decode with the actual and supported versions, so such a partition
does not open. The `VERSION` field is the
tripwire that makes a mismatch loud; the decoder also refuses missing or
trailing MetaBlock bytes.

### Entry Layout (prefix-compressed)
```
[EntryHeader: 4B = overlap:u16 LE + diff_len:u16 LE][diff_key][op:1B][val_len:4B LE][expires_at:8B LE][value]
```
`overlap` = bytes shared with the block's **base key** (its index key, stored in
the MetaBlock). Only the diff suffix is stored (prefix compression).

### Block index key

A block's base key is any key in `(previous block's last key, its first key]`;
with any such choice, `find_block_for_key` (last block whose base <= target)
followed by the in-block search and, when that runs off the block's end, the
next block's first entry finds the first entry >= target. `builder::block_base_key` picks: when the
boundary falls between two user keys, the first key's user key with the
all-zero suffix (`key_with_ts(user, u64::MAX)`, exactly what a point lookup
seeks to); inside one user key's versions, the real first key (the newer
versions are in the block before, and the search must stay there); the first
block, its first key.

Why: with the real first key as the base, the lookup target `user ++ BE(0)`
sorts before `user`'s every version, so a key at the head of block i+1 landed
in block i, which was read to its end before the hop to block i+1 — two
block accesses. Measured block accesses per 4K read at 64K / 16K / 4K blocks:
1.067 / 1.333 / 1.996 (≈ 1 + 1 / entries per block), so the smaller the block
the more it cost: in-cache reads at 16K were 20% below 64K. Now 1.000 at both
(TCP, 8 partitions, 16 x 8, uniform 4K, alternating): 16K in cache 1.01–1.04M
→ 1.19–1.23M ops/s (64K: 1.23–1.25M either way), past the cache 64K 0.260M →
0.274M, 16K 0.309M → 0.380M (docs/ops.md, the core-path read check).

The bytes did not change: the base key only steers the search and is the
decoder's compression base, so tables built before keep working and keep the
hop (`read_sst_entry_via`'s, mirrored by the test-only `lookup_in_sst`) until a
compaction rewrites them. The hop is not old-format code: it is the lookup for
any table whose base keys lie in that interval, which old tables satisfy too;
dropping it would need every table rewritten, with nothing to detect one that
was missed (stale reads). Before hopping, `next_block_may_hold` checks that the
next block's base key is a version of the wanted user key — otherwise that
block starts at a later user key and the key is absent — so an absent key
between two blocks reads one block. In a new table no lookup takes the hop:
the check passes only when the next block starts inside the wanted key's
versions, and then the block before ends with one of them. A block's first entry now shares its
user key (or its whole key) with the base, where it used to share nothing;
later versions of that user key in the block share up to 7 fewer suffix
bytes. Not shortened further (RocksDB / HBase store a shortest separator):
here the index key is also the block's compression base, and a shorter base
shrinks every entry's shared prefix.

Tests: `lookup_block_boundary_tests` — each block's head key searches to that
block (red with the real first key); the newest version is read across a
version boundary (red with the zero suffix there); a table indexed the old way
(`SstBuilder::with_first_key_index`) is read through the hop by both
`lookup_in_sst` and the production `lookup_in_sst_via` (red without it);
`reader::window_tests::an_absent_key_between_blocks_does_not_read_the_next_block`
(the next block corrupted; red without the check).

### MetaBlock Layout (v3)
```
MAGIC "AU7B" (4B) | VERSION (2B) = 3
num_blocks (4B)
  per block: [key_len:2B][base_key][relative_offset:4B][block_len:4B]
bloom_len (4B) | bloom_data
smallest_key_len (2B) | smallest_key
biggest_key_len (2B) | biggest_key
estimated_size (8B)
seq_num (8B)
vp_extent_id (8B) | vp_offset (8B)
compression_type (1B, always 0)
discard_count (4B)
  per entry: [extent_id:8B][size:i64 8B]
min_expires_at (8B, 0 = no expiring keys)
num_entries (8B)    every entry, tombstones and shadowed versions included
num_deletions (8B)  tombstone entries
crc32c (4B)
```
Every field is mandatory; the decoder rejects any other version, a short
payload and trailing bytes.

### Bloom Filter
Double hashing with xxh3: `h1 = xxh3_64(user_key)`, `h2 =
xxh3_64_with_seed(user_key, SEED)`, `hash_i = (h1 + i * h2) mod num_bits`. Operates
on **user keys only** (8-byte MVCC suffix stripped before hashing). 1% target FPR,
sized for `SstBuilder::new`'s required `expected_keys`: a flush passes the
memtable's entry count, a compaction `compaction_chunk_keys` (the inputs'
entries at their average size per output chunk, capped by their total). No key
or hash buffer — at a 512 MiB chunk of small entries that would be ~16M keys x
16 B per running compaction. More keys than expected only raises the FPR.
The chunk estimate assumes the inputs' entry sizes are roughly uniform: a
chunk made only of small entries in a mixed-size partition holds more keys
than estimated (not measured).
~1.2 B/key stays resident per paged reader (MetaBlock state). Encoding:
`[num_bits:4B LE][num_hashes:4B LE][bits...]`, so older SSTs (whose filter was
sized for 512 keys and passes every key) still decode.

A get probes every table newer than the one holding the key, and the filter is
what skips a table; with no working filter each probe reads a data block, so the
block cache's working set is readers x tables.

### Block cache eviction
CLOCK over a slot array (`clock.rs`): a hit sets
the slot's reference bit, a new block starts unreferenced, and on overflow the
hand clears set bits and evicts the first clear slot; it skips empty slots and
the block just inserted. Every entry is reachable by the hand. The earlier sampled
LRU took the first 16 entries of `HashMap` iteration order, which is fixed
for a given table layout (Rust randomises the hash seed, not the iteration
start), so entries outside that window were never evicted: once full, only
~16 slots turned over, and a sequential read whose working set exceeded that
fell from ~3.4K to ~210 gets/s per reader (32 MiB cache, 4 partitions x 7
SSTs; 1 GiB cache or exact LRU: flat). Worst case for CLOCK is one full turn
after every slot was hit (~45 us at 8192 slots, under the cache lock), at
most once per turn; the slot count is cap / block size, so it scales with
both.

### Iterators
- `BlockIterator`: scan entries within one decoded block; `seek` via binary search
  over entry offsets.
- `AsyncTableIterator`: spans all blocks; advances to next block when current
  exhausted. (A sync `TableIterator` exists for tests only.)
- `AsyncMergeIterator`: N-way merge of AsyncTableIterators; for duplicate internal
  keys, the lower-index (newer) iterator wins; `next()` advances ALL iterators at
  the current minimum key.
- `MemtableIterator`: a sorted `Vec` of memtable entries; `partition_point` for
  seek. It does NOT own a view of the whole memtable — what it holds is whatever
  the caller collected. The range path deliberately gives it a WINDOW (see
  "Range memtable window"); the split path gives it everything.

## Key Constants

| Constant | Value | Meaning |
|----------|-------|---------|
| `VALUE_THROTTLE` | 4 KB | Large value threshold (store as VP); replay classifies records by it, so it is not a flag |
| `BLOCK_SIZE_TARGET` | 64 KB | Target SSTable block size |
| `OP_VALUE_POINTER` | 0x80 | Op flag bit for ValuePointer entries |

The memtable, imm-queue, WAL-gap, group-commit, shutdown, compaction and GC
sizes that used to be constants are parameters (`autumn-ps --help`): e.g.
`--flush-mem-bytes` 256 MiB, `--max-imm-depth` 4 (RocksDB
`max_write_buffer_number`), `--max-wal-gap` 1 GiB (force-rotate when un-flushed
LOG bytes exceed it, value included; RocksDB `max_total_wal_size`),
`--group-commit-cap` 3072, `--gc-discard-ratio` 0.4 (halved when stream discard ≥
`stream_debt`, and again for a shared extent; bypassed by `dead_bytes_high`),
`--compact-reclaim-live-percent` 30 probed every `--reclaim-check-interval-secs`.

## Bounded recovery replay

Three fixes bound the restart replay window (worst case per partition =
`--max-imm-depth × --flush-mem-bytes + active.bytes` = 1.25 GB):

1. **imm depth cap + back-pressure.** `partition_loop` reads `imm_full = part.imm.len()
   >= --max-imm-depth` at top of loop. When full it skips both batch launches (B) and
   `req_rx.next()` (D), only polling `inflight.next()` and `imm_drained_rx`.
   `flush_one_imm` signals `imm_drained_tx` after each successful `imm.pop_front()` so
   the loop wakes and resumes intake.

2. **WAL-gap forced rotate.** After each `partition_loop` iteration, if `gap =
   active.log_bytes() + Σ imm[i].log_bytes() > --max-wal-gap` AND `imm.len() <
   --max-imm-depth`, call `rotate_active`. INVARIANT: the gap MUST be the un-flushed LOG
   bytes, not the memtable footprint — for a large-value (VP) workload the memtable
   holds only the ~24-byte ValuePointer while the 8 MB value lives in log_stream, so a
   `mem_bytes` gap never trips → active never force-rotates → the un-flushed replay
   window grows O(dataset). `Memtable.log_bytes: AtomicU64` tracks the actual appended
   log bytes (value included), incremented in THREE places — group-commit Phase 3
   (`finish_write_batch`), the GC multi-frag rewrite, and recovery-replay — travels
   with the memtable through `rotate_active` into imm, and disappears from the sum when
   the imm flushes (durable in an SST → no replay needed). A fresh active starts at 0.

3. **Graceful shutdown.** `PartitionServer::shutdown()` sends a `DrainAck`
   (`oneshot::Sender<Result<(), String>>`) per partition through `drain_tx`.
   `partition_loop` picks it up via select, sets `drain_ack`, exits the main loop, runs
   the tail-drain (in-flight + pending), rotates `active`, loops `flush_one_imm` until
   imm empties or a flush fails, replies with that outcome, exits. `shutdown()` logs
   `drained`, `flush failed ... replay on restart: <error>`, or `drain timed out` per
   partition — a failed flush used to reply the same as a clean one.
   `serve_until_shutdown(addr, shutdown_signal)` wraps `serve()` with a future the
   binary drives from SIGTERM/SIGINT. `cluster.sh stop` waits up to 60 s before SIGKILL.

## Programming Notes

1. **Flush is 3-phase** — never hold the write lock during SSTable construction or
   stream I/O. Take the write lock only for the final reader swap.

2. **Minor selection is two independent rules** (`compact_policy.rs`):
   `select_minor` bounds the table count, `select_reclaim` frees the row
   stream's head. Both return a run of the list, never of `last_seq`.

3. **Discard map pipeline**: compaction drops a VP entry → accumulates size in a local
   `discard` map → attaches to the last output SST's MetaBlock (an entry-less SST
   when nothing was kept) → persisted to metaStream → aggregated by GC from all
   SstReaders. Break any link and GC won't collect dead VP data. Upstream of all
   of it: a delete still in the memtable is invisible to compaction, which is why
   a major compaction flushes first. The WAL bytes themselves enter at flush
   (`Memtable::wal_dead` → `build_sst`); a new path that appends to the log
   or fills a memtable from it must tally them too, or its extents never become
   collectable.

4. **`has_overlap` blocks split but not reads** — `range()` with `has_overlap` set
   range-filters; `get()` does NOT filter (point lookups are exact). Write it ONLY
   through `PartitionData::set_has_overlap`, which also stores the `PartitionMetrics`
   mirror the main thread reports to the manager (`PartitionLoad.has_overlap`, which
   is how the policy knows a split would be refused). Two independent stores would
   eventually disagree, and the disagreement is invisible until a policy acts on the
   stale half.

5. **No local WAL file** — logStream is the sole WAL. All writes (small and large) go
   to logStream via `append_batch`. If no checkpoint exists (tables empty AND
   vp_eid == 0), recovery replays logStream from the first extent, offset 0 (covers
   partitions killed before their first flush). Unflushed imm tables in memory are
   covered — logStream contains all records newer than the last SSTable flush.

6. **Group commit batching + durability.** `partition_loop` drains up to
   MAX_WRITE_BATCH (256) requests per RPC cycle. Durability is settled by the
   append itself: each extent node's per-extent owner `sync_data`s a burst before
   it acks, and the log append needs every replica's ack, so a record is on disk
   on every replica before Phase 3 puts it in the memtable (an append that fails
   inserts nothing). Replay after a restart reads only up to the replicas'
   commit length, which is their fsynced high-water (`last_synced`), and GC
   relocation inserts only after its own append returns. So a flush never
   re-checks durability before publishing an SST: the flush-time barrier that
   asked every replica for its fsynced length re-asked for that same
   watermark, and its only effect was to fail every flush while one replica of
   the imm's log extent was down, wedging the partition until the node came
   back or was fenced. It was removed. Every write follows the same durability
   path.

7. **Per-partition StreamClient** — each `PartitionData` holds its own
   `stream_client: Arc<StreamClient>` (no Mutex) via `new_with_owner_epoch`.
   StreamClient is internally concurrent via per-stream locking (`DashMap<stream_id,
   Arc<Mutex<StreamAppendState>>>`): different streams (log/row/meta) are fully
   concurrent; the same stream is serialized. `split_part` makes its manager
   calls (range lookup, commit) through this per-partition client.

8. **`start_write_batch` / `finish_write_batch` lock scope** — the write lock is held
   only for seq assignment + block encoding (Phase 1), released before the
   `append_batch` RPC (Phase 2), re-acquired for memtable insert + VP head update
   (Phase 3). Prevents the partition write lock from blocking reads/flushes/compaction
   during network I/O.

9. **`sst_readers` and `tables` are always aligned by index** — `tables[i]` and
   `sst_readers[i]` refer to the same SSTable. Compaction's atomic swap replaces
   slices, not individual elements.

10. **Memtable backing = `parking_lot::RwLock<BTreeMap>`** — the active memtable has
    exactly one writer (the P-log thread's Phase 3) and N readers (ps-conn
    `handle_get` + P-log). Correctness:
    - Writer holds the write lock for one `insert_batch` call (up to 256 entries) then
      releases; subsequent readers take the read lock AFTER → linearisable
      Put-then-Get.
    - Rotation (`rotate_active`) replaces the whole `Memtable` via `std::mem::replace`
      on the owning `PartitionData` — safe because it runs exclusively on P-log inside
      a `RefCell::borrow_mut`.
    - `imm: VecDeque<Arc<Memtable>>` — frozen memtables are read-only from P-log (flush
      + GC + compaction) and P-sst (`build_sst`); multiple readers acquire the
      read lock concurrently.
    - Hot path uses `insert_batch(iter)` (one write lock per 256 inserts) and
      `for_each(closure)` (read lock held for the iteration). The `bytes: AtomicU64`
      counter is outside the lock, so `mem_bytes()` / `maybe_rotate` stay lock-free.

11. **Metadata-publish ordering.** Every `meta_stream` checkpoint publisher (flush
    commit, `do_compact`, the no-op compaction's checkpoint, the freeze and
    merged-open checkpoints) holds `PartitionData::publish_lock` from its table
    snapshot through the append's ack to the change of `tables` / `sst_readers` it
    publishes; see "Checkpoint first, then the table list". So meta_stream record
    order = lock order, and the LATEST record always lists every change made in
    memory: a change is made only after its own record acks, and the next snapshot
    is taken only after that. Never publish a checkpoint, or change the table list,
    outside the lock — a snapshot taken while another publisher's append is in
    flight misses its change, and the later record would drop it (a compaction's
    outputs, or a flush's SST, then exist in memory but not in the durable state).

12. **Metrics export.** `PartitionMetrics` and the PS's `/metrics` rendering
    (`PsMetrics`) live in `metrics.rs`. Each `PartitionData` carries an `Arc<PartitionMetrics>` whose
    AtomicU64 counters are bumped by `partition_loop` (req_count on each
    `handle_incoming_req`, imm_full_count on imm-cap stalls). The same Arc is cloned into
    the `PartitionHandle` on the main thread; `report_load_loop` (5 s) snapshots all live
    handles, computes /sec rates, ships `ReportPartitionLoadReq`. Maintenance-debt gauges
    on the same struct feed `compute_maintenance_advisory`: `gc_debt_bytes` (refreshed
    each GC tick from `get_discards` before the replay floor — see
    "`open_tail_dead_bytes`"),
    `pending_compaction_bytes` (each compact tick: total SST bytes if `has_overlap==1`,
    else the `select_minor` window), `gc_inflight` / `compact_inflight` (0/1 around the
    awaits), `last_gc_at` / `last_compact_at` (unix-epoch, drives per-kind cooldown),
    `unsettled_deletes` (deletes no major compaction has covered — see Compaction),
    and `has_overlap` — the cross-thread mirror of the partition thread's `Cell`, which
    `PartitionData::set_has_overlap` keeps in step. It ships because the manager's
    split/merge advisories must not propose an op `handle_split_part` will refuse; the
    partition thread's `Cell` is unreachable from `report_load_loop`.
    `compute_pending_compaction_bytes(part)` lives in `background.rs`.

    **Async-op outcome reporting.** `PartitionMetrics.maintenance_outcomes` is a
    bounded ring (cap 8) of terminal `MaintenanceOutcome{op_id, kind, state, error,
    message}` for manager-submitted compact/gc/forcegc ops (those carrying a
    non-zero `MaintenanceReq.op_id`; `op_id == 0` = the PS-local scheduler / legacy
    SDK, recorded nowhere). `background_maintenance_loop` records the outcome at
    each terminal exit (compact Ok/Err/skip/freeze-defer; the GC holes loop's
    aggregate success / first-error) via `record_maint_outcome`. `report_load_loop`
    copies the ring onto `PartitionLoad.maintenance_outcomes` every heartbeat
    (idempotent retransmit — the ring isn't drained; the manager reconciles by
    op_id once, so a dropped report self-heals). This is the ONLY channel that
    carries a maintenance op's failure reason back — without it, a gc/compact error
    dies in a `tracing::error!` invisible to the operator.

    NOTHING in this crate dispatches off these gauges; they exist to be REPORTED:
    `report_load_loop` ships them and the manager's advisory engine decides the
    majors and GCs. What originates work here is the partition's own maintenance
    loop — minor compactions (after each flush and on the tick, see "Minor
    compaction"), the expiry-triggered and deletion-triggered majors — plus
    whatever arrives over the `Maintenance` RPC. The compact channel carries
    `CompactTask::Major { op_id }` (`Maintenance`, the deletion rule) or
    `CompactTask::Minor(trigger)`. The GC timeout branch dispatches nothing at all;
    it is a gauge refresh, which is exactly why the basis it reads has to agree with
    selection (see the GC section).

13. **Partition merge (manager-orchestrated, TiKV PrepareMerge + PS-side write halt).**
    The merge primitive is a manager-side atomic etcd txn (manager CLAUDE.md note 16);
    the PS closes the merge-window data-loss gap with a write halt. Wire: client →
    `MSG_MERGE_PARTITIONS { survivor, victim }` → manager → `MSG_MERGE_FREEZE { freeze:
    true }` to victim PS → same to survivor PS → 6× commit_length under freeze →
    `multi_modify_merge` atomic etcd txn → return. PS-side state:
    `PartitionData.merge_freeze: Rc<MergeFreezeState>` — the write halt and the
    freeze's stage together (`Idle → WaitingForGate → Draining → Drained`), so no
    exit can clear one without the other. A freeze=true starts `merge_freeze_task`,
    which waits for `maintenance_gate` with writes still flowing (a compaction can
    hold it for minutes), halts writes once it holds it, and answers. The drain
    used to await the gate inside `partition_loop`: a freeze arriving during a long
    major compaction stopped the whole partition — writes, the TTL check and the
    manager's freeze=false (a stress run; `manager/tests/merge_freeze_waits_for_gate.rs`
    is red that way). `partition_loop` never awaits the gate now. `MergeFreezeState::end`
    is the one exit (freeze=false, TTL, failed drain, an OK that cannot be
    delivered): it ends any stage and the task answers that the freeze was
    cancelled; freeze=false used to clear only the halt and leave a draining
    answer parked, with no TTL left to clear it.
    Each attempt carries a number, and its task touches the stage only while
    the stage still holds that number (`start_draining`, and `end_attempt`
    when its OK cannot be delivered): an unfreeze and a new freeze can be
    handled in one loop pass between an attempt's wake-up and its next poll,
    and its cleanup used to end the newer attempt. A retry answered OK from an
    already drained freeze takes it over (`rejoin_drained`), so the earlier
    attempt's late cleanup cannot end the freeze the retry was just told is in
    place. A split refuses while a merge freeze is active in any stage,
    including the wait. Unit tests: `merge_freeze_tests` (red when `end` leaves
    the stage, when an ended attempt may take over a newer one's stage, when a
    failed answer ends a newer attempt's freeze, or when a retry does not take
    over the drained freeze).

    `handle_incoming_req` short-circuits Put / Delete with `CODE_UNAVAILABLE` while
    halted; reads + maintenance flow normally. `partition_loop` top-of-loop:
    - if the freeze is `Draining` and `pending` / `inflight` are empty:
      rotate active + flush every imm via `flush_one_imm`, publish a checkpoint at the
      committed log end, then hand that position to the task, which answers OK (the strict precondition
      for the orchestrator's commit_length capture to be race-free). A flush or
      checkpoint failure answers `CODE_UNAVAILABLE` and unfreezes at once, without
      waiting for the manager's rollback. Left frozen, that side refused writes
      until `FREEZE_TTL`, and a retried merge inside the TTL was
      answered "already drained-frozen" with no new drain while the failed imm was
      still queued — the merge committed and lost its writes (100 acked writes in
      `a_merge_retried_after_a_failed_drain_flush_loses_nothing`).
    - if halted longer than `FREEZE_TTL` (30 s): `MergeFreezeState::end`
      (orchestrator-crash backstop; happy path completes < 1 s). The wait for the gate
      has no TTL: it halts nothing, and the manager's freeze=false ends it.

    Recovery on success: the merge txn deletes victim's region and widens survivor's;
    `region_sync_loop` sees both on its next ~2 s tick, drops the frozen `PartitionData`
    for victim, reopens survivor with a fresh `MergeFreezeState` (no explicit unfreeze).
    The splice leaves one checkpoint record per source in the survivor's meta stream,
    each written by that source's drain at its committed log end; recovery starts
    at the latest of them and replays nothing from either source ("Recovery replay
    start"). The survivor's open, before it serves, replaces them with one
    (`publish_merged_checkpoint`): an empty memtable (the normal case) gets a record
    listing the loaded tables with the log tail as its cursor; a non-empty one — only
    writes from an earlier merged open that crashed before this step — is flushed.
    `save_table_locs_raw` truncates meta_stream to the extent holding it. A crash
    before the append leaves the records and the next open repeats it. Regression:
    `crates/manager/tests/system_merge_single_checkpoint.rs`.
    The union max-seq skip is unsafe the moment a source holds a record outside
    its SSTs at commit (independent counters: a survivor record at seq 101 is
    skipped against a victim at 2000), so the drain above is what makes it
    sound. `system_merge_replay_reachability.rs`: a failed drain flush refuses
    the merge, the side takes writes at once, and an immediate retry loses
    nothing (red when the drain answers OK anyway, and both red when the failed
    side stays frozen); a merged open whose two cursors were both reclaimed
    replays the whole log and loses nothing (red when the drain does not
    flush: the survivor's 100 unflushed writes are skipped, the victim's above
    the union survive). The raw merge
    txn had no drain and lost a source's unflushed writes, so its opcode
    (0x34) is retired: `handle_multi_modify_merge` runs only inside
    `handle_merge_partitions`.
    The freeze alone does not keep a write out of the merge: a restart, a stale
    `freeze=false` or `FREEZE_TTL` lift it. The freeze OK carries the drained log
    position (`MergeFreezeResp.log_tail_extent_id/log_end`, = `durable_ckpt_vp`,
    also on the "already drained-frozen" reply); the manager then takes the
    partition over (`partition/<id>` acquired, all three tails fenced), so the old
    open's appends and stream ops are refused from then on, and refuses the merge if
    the log no longer ends at the drained position (manager CLAUDE.md, Merge).
    Recovery on failure: manager sends `MSG_MERGE_FREEZE { freeze: false }` to every side
    it sent a freeze to, including one whose freeze failed (its OK may have been lost);
    the FREEZE_TTL backstop fires if even that fails. Once taken over, the partition's next
    append is refused and it reopens under a fresh epoch (`poison_for_fence`). Merge wallclock is ~2–3 s (bounded by
    the region_sync tick) but write loss is 0. This model avoids cross-thread plumbing
    (each `PartitionData` is `Rc<RefCell<>>`, `!Send`) that a PS-orchestrated design
    would need.

    **Merge requires both sides physically separated (`has_overlap == 0`).** The
    `MSG_MERGE_FREEZE` handler refuses with PRECONDITION otherwise, before freezing.
    A CoW child's tables still hold keys outside its range, and only the SIBLING knows
    how stale they are. The merged partition unions both sources' tables in meta-stream
    order (survivor's extents, then victim's; first occurrence of a shared table wins)
    and a point read takes the first hit newest-table-first, so an un-separated side
    re-exposes its out-of-range keys over the sibling's own history: pre-split values
    read back, and a key the sibling deleted after the split comes back PERMANENTLY once
    the sibling's major compaction has dropped the tombstone (the next
    compaction of the merged partition fixes the overwritten keys but has nothing to
    stop the resurrected one). Both directions are real — survivor-only compaction
    leaves the victim's record pointing at the parent table; victim-only compaction
    leaves it in the survivor's. With both sides separated the two sources' key sets are
    disjoint and neither table order nor per-source seq counters matter. Regression:
    `merge_refuses_{victim,survivor}_still_carrying_parent_tables` (`crates/manager/tests/system_merge.rs`).
    Every merge (client, `autumn-op merge`, the policy) goes through
    `MSG_MERGE_PARTITIONS`, which freezes both sides; the merge txn itself has no
    PS in the loop and does not check.

14. **Background-loop supervision — no loop dies silently; durability loops fail-stop.**
    Every PS background loop runs under a supervisor wrapper, never a bare
    `spawn(..).detach()` (which swallows panics → a dead loop with no signal). Two
    helpers in `lib.rs`:
    - `spawn_supervised(name, make)` — catch_unwind + ERROR-log + 1 s restart. For
      RESTARTABLE loops that re-derive state each tick and own no moved resource:
      `heartbeat_loop`, `report_load_loop`, `region_sync_loop`.
    - `spawn_failstop(name, fut)` — catch_unwind; NORMAL return is the expected shutdown
      (no-op); PANIC → ERROR-log + `std::process::exit(1)`. For NON-restartable loops that
      own a moved channel receiver / `TcpListener` and are durability/serving-critical:
      per-partition `background_flush_loop` / maintenance / the per-partition accept loop.
      Fail-stop (not restart) because the moved receiver can't be re-acquired and
      re-running on a mid-panic half-mutated `PartitionData` could double-apply; exiting
      lets the manager evict + reopen from the durable streams (log_stream WAL = source of
      truth → no committed loss).

    INVARIANT: never reintroduce a bare `spawn(..).detach()` for a PS background loop —
    pick supervised (re-derive-safe) or failstop (moved-resource / durability). Per-conn
    `handle_ps_connection` spawns are intentionally NOT wrapped — a panic there drops one
    request-scoped client connection, not a background loop. The explicit `catch_unwind`
    is for observability + decisioning (log, restart, exit); compio's own
    spawn-catch_unwind only keeps the runtime *thread* alive (which is exactly what made
    silent loop death possible — the caught panic was dropped with the detached
    JoinHandle). The two layers are not bug-redundant; don't "remove the duplicate."

15. **`flushing_imm_ptrs` claim MUST be released on EVERY flush error path, and reads
    (RANGE/HEAD) MUST be served off `partition_loop`.** `flushing_imm_ptrs` is a per-imm
    "who is flushing this" latch shared by the two flush drivers on the P-log runtime
    (`background_flush_loop` lazy, `flush_one_imm` eager — called inline by split / merge
    / graceful+freeze drain) so the same imm is never double-flushed. CONTRACT: the
    claimer always reaches `commit_flush_outcome`, which pops the imm + removes the ptr.
    If a flush ERRORS without removing the ptr, the imm is orphaned (claimed but no-one
    flushing) → every later attempt sees it "already claimed" → the imm NEVER drains →
    `partition_loop` stays imm-full parked FOREVER.
    - **Release on every error.** `run_flush_async_phase` AND `commit_flush_outcome`
      remove their `src_imm_ptr` on any Err (idempotent). `background_flush_loop` also
      releases the ptr of a *successful* outcome it must DROP because a FIFO-earlier imm
      in the same batch failed, and retries pending imm every `--flush-retry-backoff-ms` (2 s)
      so a failed flush self-heals once the cluster recovers (a parked loop produces no
      rotate → no `flush_tx`). INVARIANT: any new flush error path must release the claim.
    - **Reads off the write loop.** RANGE + HEAD are served LOCALLY on the ps-conn task
      (`serve_read_local`), mirroring `serve_get_local` for GET.
      `handle_range`/`handle_head` brief-`borrow()` to snapshot then `drop` before
      iterating, so a flush-wedged (back-pressured) `partition_loop` halts WRITES without
      taking READS down. INVARIANT: read handlers served locally must never hold a
      `RefCell` borrow across an `.await`. (This relaxes per-connection read-your-writes
      for a read pipelined behind an in-flight delegated write on the same connection —
      the same gap GET-local already has.)

16. **row_stream single-writer is type-level; split invalidates P-sst via a SYNC
    BARRIER.** All `row_stream.append` MUST go through P-sst's `sst_sc` — flush
    via `FlushReq`, compaction via `RowAppendReq` (see the row_stream single-writer
    invariant in the P-sst section). `part_sc` is for log/meta append and row_stream
    non-append ops only. P-sst spawn failure is fatal-for-this-partition;
    `flush_req_tx`/`row_append_tx` are non-`Option`.

    Split invalidates P-sst's stale row_stream worker via a synchronous P-log → P-sst
    barrier (a lazy per-message invalidate flag is racy with P-sst's `FuturesUnordered`
    cap=2 — a post-split FlushReq could enter the FU concurrently with the invalidating
    RowAppendReq and append to the stale worker BEFORE the invalidate took effect → SST
    past sealed_length → orphan SST on recovery):
    1. `RowInvalidateBarrierReq { row_stream_id, resp_tx }` on
       `PartitionData.row_invalidate_tx` (capacity 1).
    2. `flush_worker_loop` consumes the barrier on a priority-biased
       `select_with_strategy` (PollNext::Left) and sets a `pending_barrier` slot.
    3. The next iteration drains `inflight` `FuturesUnordered` to ZERO, then
       `sst_sc.invalidate_stream(row_stream_id)`, then signals `resp_tx`. No new SQ
       message is picked up until the barrier completes.
    4. `handle_split_part` sends the barrier INSIDE the critical section BEFORE
       `multi_modify_split` (after drain + commit_length, before the manager seal) and
       AWAITS the ACK.

    Same-partition compact-vs-split serialization is by the per-partition
    `maintenance_gate` (see Split serialisation).

    **INVARIANTS:**
    1. Any control message that mutates row_stream from P-log MUST travel through
       P-sst's channel set — never `part_sc`.
    2. `handle_split_part` MUST await the barrier ACK BEFORE releasing `maintenance_gate`
       or clearing `frozen_for_split` — a freshly-resumed compact/flush loop could
       otherwise send a P-sst request before `sst_sc` is invalidated.
    3. The barrier channel is capacity 1 and `handle_split_part` is the sole sender; a
       new sender must prove the sender count stays 1 or convert to unbounded.
    4. `flush_worker_loop`'s `pending_barrier` MUST drain `inflight` to ZERO before
       invalidating + ACKing (else an in-flight append on the stale worker lands after
       the invalidate ACKed).
    5. The priority-biased select (PollNext::Left) is DEFENSIVE — under today's gate
       discipline the SQ queue is empty when the barrier arrives, but the bias keeps it
       race-free if a future refactor relaxes the gates.
    6. `handle_split_part` sends the barrier BEFORE `multi_modify_split`; failure of the
       send / ACK must abort split with the manager not yet committed. Post-seal
       placement would leak an unrecoverable window (manager-committed seal + local state
       not converged + freeze cleared).
    7. Any new do_compact / split-shaped dispatch site MUST acquire `maintenance_gate`
       first, then `acquire_compact`.
    8. BOTH the barrier `send().await` AND the ACK `recv().await` MUST be bounded by
       separate timers (5 s send + 10 s ACK). The total (15 s) MUST stay well under
       `FREEZE_TTL` (30 s), past which `check_freeze_ttls` poisons the partition and
       the split fails: a wedged P-sst would turn every split into a reopen. Both
       timeouts poison the partition + return `FailedPrecondition`. If tuning changes
       either, `send + ack < FREEZE_TTL` MUST hold.

    P-sst readiness handshake: `spawn_sst_thread` returns `(JoinHandle,
    oneshot::Receiver<Result<()>>)` and sends `Ok(())` only AFTER compio `build`,
    `StreamClient::new_with_owner_epoch`, and `set_reporter_part_id` all succeed;
    `partition_thread_main` awaits it before publishing `flush_req_tx` / `row_append_tx`
    / `row_invalidate_tx` — a partition is never half-opened with a live Sender to a
    dropped Receiver (thread abort surfaces as `Err(Canceled)`, not a hang). INVARIANT:
    any change to the in-thread init order MUST send the ready signal only after ALL
    `flush_worker_loop` preconditions are met.

17. **`part_addr` self-heal in `sync_regions_once`.** The manager's `part_addrs`
    (per-partition listener addresses served to clients for routing) is in-memory only
    and LOST on manager restart; registration happens once inside `open_partition`, so an
    already-open partition never re-reported → a manager kill+respawn under a healthy
    cluster left clients unable to resolve any partition listener. `sync_regions_once` now
    compares the just-fetched `resp.part_addrs` against open partitions'
    `PartitionHandle.part_addr` and re-sends `MSG_REGISTER_PARTITION_ADDR` for any
    missing/stale entry (zero steady-state cost; convergence one ~2 s tick). INVARIANT:
    any code path that binds/re-binds a partition listener must keep
    `PartitionHandle.part_addr` equal to the ACTUALLY advertised address — the self-heal
    trusts it as source of truth.

18. **Heartbeat-loss exit is a 90 s last resort, not a 10 s tripwire.**
    `heartbeat_loop`'s `--heartbeat-failure-exit-secs` is 90 (45 missed 2 s beats). The
    `std::process::exit(1)` on sustained heartbeat failure guards only the narrow
    "partitioned from the manager but not from clients" stale-serving case — it is NOT the
    primary fencing (owner_epoch fences writes at the ENs; region_epoch fences client
    routing). At a lower threshold, any manager outage longer than it (including the ~60 s
    TIME_WAIT bind retry after a manager respawn) makes the entire PS fleet exit
    simultaneously — a self-inflicted, unrecoverable data-plane outage. While the manager
    is down NO reassignment can happen, so serving through its outage is safe.

    **Reads are not linearizable across an owner change** (user, 2026-12-02, as in
    HBase). A PS keeps answering reads of a partition it lost until its own region sync
    drops it, so a read sent to it can return a value older than one the new owner has
    acknowledged: a PS frozen past its eviction and thawed answers the reads queued on
    its sockets before its region sync runs (reproduced with no hook); one cut off from
    the manager serves until the 90 s exit (900 s when it reaches only non-leaders); a
    rebalance races the two PSes' region syncs. Writes are fenced at the extent nodes
    (owner epoch) and acknowledged data is never lost. The fix that was weighed and not
    taken: a heartbeat read lease shorter than `ps_dead_timeout`, checked on every read,
    plus a manager gate that grants the new owner's lock only once the old PS reports
    the partition closed — it would stop every read after ~8 s without a leader.

19. **Owner locks are PER-PARTITION, acquired fresh at every `open_partition`.**
    `owner_key = "partition/<part_id>"` — ONE stable logical key per partition, NO ps_id
    in the key (a per-PS key shape would leave the old owner's key valid at the manager
    after takeover, so its lingering GC punch_holes/truncate could mutate streams owned
    elsewhere; with a stable key the takeover acquire bumps THE SAME key and the old owner
    fails `ensure_owner_epoch` everywhere). P-log's `part_sc` and P-sst's `sst_sc` share
    the ONE epoch acquired for that open (via `new_with_owner_epoch`). The epoch must be
    newest-at-TAKEOVER, not newest-at-process-start — a standing PS inheriting partitions
    from a PS that acquired LATER would sit below the EN fence floors forever. Per-partition
    keys scope fencing exactly: an open of partition X bumps only X's key; siblings keep
    their epochs; X's previous owner alone is fenced and self-evicts via LockedByOther. The
    PS-lifetime `server_owner_key`/`server_revision` ("ps-<id>") remains ONLY for
    split-coordination RPCs.

    **EAGER takeover fence (the takeover "SIGSTOP zombie writer" fix).** Acquiring E_new only
    fences the previous owner at the MANAGER (`ensure_owner_epoch` equality) — the EN
    per-extent `owner_epoch` floor is raised LAZILY, by the new owner's FIRST append
    (stream note 23). So on an IDLE takeover (E_new acquired, no write yet), the EN floor
    stays at E_old, and a paused-then-resumed old owner's in-flight append carrying E_old
    PASSES the EN fence (`E_old == stored`), lands in the log extent, and is silently
    ACKed — a lost update the new owner never sees. `partition_thread_main` closes this:
    right after the initial `commit_length` loop and BEFORE the tail seal and `recover_partition`, it calls
    `part_sc.fence_tail(sid, owner_epoch)` for each of log/row/meta, EAGERLY raising the EN
    floor to E_new via `MSG_FENCE_EXTENT` (a control op, not an append — so routing all
    three through `part_sc` respects the row_stream single-writer rule). Best-effort +
    lenient (append is all-replica-ACK, so one fenced replica already blocks the zombie);
    a transient fence failure is logged and the open PROCEEDS (never wedge). This makes the
    append-path fence EAGER, not first-append-lazy; it does not replace it. Regression
    guard: `crates/manager/tests/system_sigstop_zombie_writer.rs` (asserts the old owner
    can no longer cleanly ACK a stale-epoch write). A read the old owner answers before it
    closes the reassigned partition can be stale; that is accepted (note 18).

20. **Manager-list rotation invariants (keep all four or HA failover silently dies).**
    (a) `PartitionServer.current_mgr` is `Rc<Cell<usize>>` (the struct is cloned once per
    supervised loop; a plain Cell gives each loop a PRIVATE rotation index, so only
    heartbeat's rotates while region_sync + part_addr self-heal hammer the dead manager
    forever; `shutting_down` is `Rc<Cell>` for the same reason).
    (b) Every StreamClient manager RPC routes through `manager_call` (rotate on transport
    failure) or `retry_manager_call`; decode sites call `note_manager_code` (rotate on
    CODE_NOT_LEADER). Never add a raw `pool.call_timeout(self.manager_addr(), ..)` site.
    (c) `MSG_GET_REGIONS` + `MSG_HEARTBEAT_PS` are leader-gated; the PS heartbeat Ok-arm
    rotates on NOT_LEADER and COUNTS it toward the 90 s stale-serving budget (only a real
    leader ACK resets — a follower-only-reachable PS is partitioned from the leader);
    `sync_regions_once` rotates on NOT_LEADER. A follower answering OK pins the shared
    rotation to itself while serving stale `part_addrs`.
    (d) Client SDK `refresh_regions` rotates + retries on NOT_LEADER.

21. **Latency histograms + /metrics.** `PartitionMetrics.write_lat/get_lat` (`LatHist`:
    9 finite ns buckets 0.5ms..250ms + sum + count, non-cumulative storage, cumulative
    `le` at render). PUT observes the ALREADY-MEASURED `BatchStats.end_to_end_ns` once
    per batch with `n = ops` (zero new hot-path timing); GET adds one `Instant` pair +
    RefCell borrow in `serve_get_local`.

    The buffer pool's counters follow, from `autumn_transport::render_regpool_metrics`
    (`autumn_ps_regpool_*`, a `use` label on the per-use series; the EN's
    `/metrics` carries the same under `autumn_en_`).
    **`/metrics` is PS-wide only — no partition label.** Per-partition detail goes to
    the manager on the load report, for scheduling; Prometheus sums PSes. The binary
    serves it on its own thread and compio runtime, pinned to no core
    (`autumn_common::metrics_http`, port `--port` + 500 unless `--metrics-port`), and
    the render reads atomics there directly: `PsMetrics` (Send + Sync, held by the PS)
    keeps every `Arc<PartitionMetrics>` `open_partition` created. Counters stay per
    partition, so different partitions' hot paths never share a cache line, and the
    render sums them. When the list is the only holder of one — the partition closed,
    moved or reopened and its thread is gone, so nothing can count into it — its counts
    move into `retired`: the PS-wide counters never step back, which Prometheus would
    read as a reset. Gauges sum the partitions still open (`PartitionHandle::drop`
    sets `closed`). Emission is metric-major (all samples of one metric contiguous
    after its `# TYPE` line — the format requires it). Only monotonic counters are
    exported as counters (`req_count` is swap-reset by `report_load_loop`; the export
    reads `req_count_monotonic`).

    What is exported (all `autumn_ps_*`), and where each value is written:
    - `block_cache_{hits,misses}_total`, `_bytes`, `_capacity_bytes`
      (`BlockCache::stats`, the counters it always kept under its lock).
    - `partitions`, `size_bytes`, `sst_tables`, `partition_sst_tables_max` (the worst
      partition — a sum hides one stuck at 35 tables), `memtable_bytes` (active +
      queued), `imm_memtables`: per-partition gauges set by
      `PartitionData::publish_lsm_gauges` per write batch (after the memtable insert),
      on rotate, flush commit, compaction commit and open. Three relaxed stores per
      batch; summed at scrape time from those stores, since the memtables live on the
      partition thread.
    - `flushes_total`, `flush_bytes_total` (flush commit); `major_compactions_total`,
      `compaction_write_bytes_total{kind=minor|major}` (`do_compact`'s publish);
      `minor_compactions_total{trigger=flush|tick|blocking|reclaim}`
      (`run_minor_compaction`, the same cause its log line names, `MinorCause`).
    - `get_sst_checks_total{result=skipped|hit|false_positive}`: per point lookup
      (GET and HEAD, `sst_lookup_paged_retry`) the SSTs excluded by key range or bloom,
      the one read and found, the ones read and absent — a bloom false positive, since
      the range check passed and blooms have no false negatives. Counted locally and
      added once per lookup; a lookup answered by a memtable counts nothing.
    - `vp_reads_total`, `vp_read_bytes_total`: large values `get_value_inner` resolved
      from the log stream (PS-proxied; a `Redirect` is read from the EN and not counted).
      This path has no PS cache.
    - `requests_total`, `write_bytes_total`, `read_bytes_total`; the latency
      histograms `write_duration_seconds` / `get_duration_seconds`.
    The maintenance gauges of note 12 are scheduling inputs and travel only on the
    load report.

    The binary hands the PS the address others reach `/metrics` at
    (`set_metrics_addr`: the host the listener is bound to — `--metrics-listen`,
    else `--listen` — when it names one, else the advertised host); every
    heartbeat carries it, `autumn-op info --file-sd` lists it for Prometheus, and
    the dashboard scrapes it.

## MSG_ROLL_TAILS (`handle_roll_tails`) — rolling a LIVE partition's tails

The manager's fence-drain sweep asks the serving PS to seal+roll open tails whose
replica set includes a Fenced node. Two load-bearing rules (their violation was
the chaos acked-write-loss family; repro
`crates/manager/tests/system_roll_tails_live_writer.rs`):
- **The roll goes through the LIVE stream worker.** log/meta roll via
  `part_sc.seal_and_roll_tail`, row via the P-sst barrier (`seal_and_roll=true`,
  drains the FU to zero first) — and `seal_and_roll_tail` itself is
  live-writer-aware (stream CLAUDE.md note 32): with a worker present it sends
  `RollTail` (drain → authoritative seal pinned to that tail → fresh extent). A
  bare probe-seal behind the live writer lets it keep appending + ACKing onto
  the manager-sealed extent (ENs learn seals lazily), stranding acked bytes
  above `sealed_length` — silently lost to any recovery/CoW child. THIRD
  manifestation, no child needed: a LARGE value acked into the ghost window is
  stored as a ValuePointer into `[sealed_length, …)` of the sealed extent, so
  once the reader's extent-info cache refreshes to the sealed view, every GET
  of that key is refused (`stale_vp_offset_past_sealed_length`) FOREVER — the
  serving parent itself cannot read its own acked big values, while equally
  ghosted SMALL values keep reading fine from the memtable. In chaos this wore
  the "big-values-only persistent not_found/timeout" mask (kid%8==0, both
  writer prefixes — both partitions' tails were rolled) until the verifier
  stopped swallowing frame-level GET errors.
- **Deferred while `frozen_for_split` / the merge halt.** Split/merge
  capture per-stream commit lengths and the manager seals whatever extent is
  the CURRENT tail at commit time; a roll inside that window swaps the tail so
  the captured length gets stamped onto the roll's fresh empty extent (sealed
  longer than any replica holds → CoW child unreadable). The roll is
  best-effort + sweep-retried, so deferring just delays it past the freeze.

## WAL-FAILSTOP — mid-stream log_stream corruption fails recovery, not silent skip

INVARIANT: the log_stream replay decoder must FAIL LOUD on a `DecodeOne::Corrupt`,
not `skip + continue` — skipping drops an ACKed-but-unflushed write AND holes the
replay sequence → silent data loss.

`wal_record::decode_one(bytes, more)` is the one classifier, on the bytes of
whatever copy was read (`more` = how many bytes of the extent lie beyond the
buffer, 0 at its end). A record is `[0xff][length][payload][crc]` and the payload
header repeats the lengths (`17 + key_len + val_len`), so there are three
outcomes:

- **Readable.** The CRC matches under the envelope length; or the length field
  is damaged and the CRC matches under the payload header's length
  (`length_repaired`: read through, logged with extent and offset, no replica
  marked; a scrub reports the block when its checksum was recorded before the
  damage). A length flipped larger or smaller costs nothing, on one copy.
- **Torn tail** (`Incomplete` with `more == 0`): the start of a record that runs
  past the extent's end, its two lengths agreeing once both are there. An extent
  node loads an extent's length from its file size, so after a power loss a
  replica can end in part of an append that was never acked (acks follow fsync),
  and the open's seal over reachable replicas (min) keeps that prefix. Replay
  ends before it (the tail cursor stays at the sealed end, no replica marked) and
  `run_gc` counts the extent fully scanned — on one copy, and on an EC-converted
  extent, since nothing but the bytes is consulted. Under 26 bytes there is no
  whole record to lose.
- **Damage** (`Corrupt`): a first byte that is not `0xff` (there is no other
  record form), a whole record failing its CRC — the last record of the extent
  included — or two lengths that disagree with no CRC match under the payload
  header's. `decode_records_chunk` returns `Err`; replay and GC read the window
  from another copy (below), and with no clean copy the open fails and GC keeps
  the extent.

`Incomplete` with `more > 0` means "wait for bytes". A length is waited for
only when it could give a record: inside the extent and at most
`wal_record::MAX_PAYLOAD` (twice the inline value cap; every writer refuses a
larger value and a key is far smaller). So no damage makes replay or GC buffer
more than one record of that size, and both callers pass the real remainder —
the self-heal too (`select_clean_replica_chunk(.., more)`; with "unknown" there
a copy with a rotted payload header read as clean and was picked again every
chunk). A length field damaged at a chunk edge, before its payload header is in
the buffer, waits for the header.

Not told apart on one copy: a record whose envelope length and payload header
are both damaged into agreeing on one length that reaches past the extent's end
(and is at most `MAX_PAYLOAD`). It reads as a torn tail wherever it is, so that
record and every record after it in the extent are dropped (replay) or punched
(GC). Agreeing on any other length is damage.

**Damage is read from another copy** (`heal_log_window`, the one path for replay
and GC). `StreamClient::read_range_copies` gives every independent copy of the
window that starts at the damaged record: one per lit replica, or for an EC
extent one reconstruction per data shard the window covers with that shard
left out. The question is asked about that ONE record (`select_best_copy`): a
copy that decodes it is read on from — one with no damage in the window first,
else the one that decodes furthest — and when the reader reaches that copy's
own damage it asks again. Judging the window whole was wrong: with an earlier
record rotted on one replica and a later one on all, no copy's window is
clean, and the earlier record — intact on the others — was offered to the
operator for dropping. A replica is named corrupt when its copy is damaged at
a record the chosen copy decodes, at the record in question or further on in
the window (or came back short), the extent sealed; a copy damaged where the
chosen one has not decoded either is not named, and when no copy decodes the
record nobody is. An EC culprit is only logged: a scrub isolates the
shard when its checksums predate the damage, otherwise the shard stays in
service until its node is fenced and the shard rebuilt (stream CLAUDE.md note
33) — the partition serves meanwhile, so "isolated before serving" holds for
replicas, not for an EC shard.
- Replay (`replay_window` → `self_heal_replay_chunk`): from the damaged record
  to the end of the chunk window, then decoding goes on over the clean copy's
  bytes (a truncated serving replica is replaced whole first); the named
  replicas are reported and isolated before the partition serves (A5). An open
  tail is sealed and rolled first (A4). A replica is named only against a copy
  that decodes: when none does, nothing says which is wrong.
- GC (`run_gc` → `gc_window_from_another_copy`): from the damaged record to the
  end of the buffer, then the scan goes on over the clean copy's bytes. The
  named replicas are reported right before the punch, only when the extent
  is shared (`refs > 1`) and its layout is still the one they were read under:
  the manager takes a report only for an extent still on the reporter's stream,
  and an extent the punch frees needs no rebuild. If the recovery tick takes
  the rebuild's marker before the punch lands, the punch is refused and the
  next GC pass scans the extent again. No copy decodes → the operator decides
  (below); unconfirmed, `WAL-FAILSTOP … (tried […]) — keeping the extent`.
- Rot in different records on different replicas is therefore healed record by
  record; a record damaged on every copy that answers is not.
- The heal runs on the partition's thread and holds one window per copy; it is
  the failure path only.

**No copy decodes it: the operator decides** (`operator_drop`). The reader
reports the record to the manager (`StreamClient::report_wal_damage`: extent,
offset, length, readable records after it, the copies tried) and stops: the
open fails with `WAL-FAILSTOP … no copy that answers decodes it (tried […]).
Nothing is dropped: bring another replica of the extent back, or see autumn-op
wal-drop-record <part>`, GC keeps the extent. The report's answer lists the
drops an operator confirmed on that extent; the reader skips a record only
when a confirmed drop has exactly the offset and length it computes itself,
logs who confirmed it, and goes on with the next record. Another copy is
always tried first, on every attempt, so a confirmation is not applied while a
copy that answers decodes the record. "Answers" is the limit: a confirmation
standing while the only good replica is down is applied at the next attempt,
so it is withdrawn before waiting for a replica (docs/ops.md).

The operator is consulted only on that answer. When the copies could not be
read at all (layout fetch or read failure, an open tail that cannot be sealed)
`self_heal_replay_chunk` is an `Err` and the open fails without looking up any
confirmation.

The length comes from the record's own length fields only
(`wal_record::damaged_record_span`): both agreeing give its end (content rot,
or a damaged sentinel); disagreeing, the one whose end lands on a record that
decodes or on the extent's end. The bytes are never searched for the next
record — a value can hold bytes that look like one — so a record whose lengths
are both lost has no known end and cannot be dropped by command (manager
CLAUDE.md, "Unreadable log records"). What counts as landing: a whole record
that decodes, the extent's exact end, or at the extent's end the start of a
record (a torn tail). The answer is three-way (`DamagedSpan`): `Known`,
`Unknown` (the lengths do not say, whatever is read), or `NeedMore` — a
candidate end past the bytes read, or on the start of a record with more of
the extent to come, is not judged yet. A record the decoder calls damage
before it is whole in the window (a damaged sentinel, disagreeing lengths) is
such a case: the reader carries it and reads on (`OperatorWord::NeedMore`, up
to two records of `MAX_PAYLOAD`) and reports only once its end is told or
cannot be, so the length reported does not depend on where a read window
happened to end.

Tests: `crates/manager/tests/system_wal_drop_record.rs` — one record rotted on
every replica of the log tail: not served, reported with its offset, length and
the 34 readable records after it, a confirmation for another offset refused;
confirmed → served with every other key and no replica isolated. Confirmed
while no PS runs, then one replica restored: the open reads the record from it
and nothing is dropped. The record in a flushed extent: GC keeps it and reports,
reclaims it after the confirmation, and the confirmation goes with the extent.
An earlier record rotted on the first-read replica only and a later one on
all, in one window: only the later one is reported, the earlier key is there
after the drop, and exactly the first-read replica is isolated.
`system_wal_drop_record_chunked.rs` (1 MiB replay chunks, 300 KiB values): a
record cut by the read window with its sentinel damaged everywhere is reported
with its length and can be dropped. Ablations red: a confirmed drop never
applied; the operator consulted before another copy; replicas named when no
copy decodes (the open then fails its isolation report forever); a copy taken
only when its whole window is clean (the earlier record is reported); the end
of a damaged record never waited for (length 0).
`wal_record::tests::a_damaged_records_span_is_what_its_lengths_say`,
`tests::the_copy_that_decodes_the_record_is_taken_whatever_follows` (a copy
damaged later in the window is named too; one only waiting for bytes proves
nobody wrong).

Tests: `crates/manager/tests/system_log_damaged_record.rs` — the replica a
replay reads first rotted mid-log: the partition serves every key and exactly
that replica is dark; two replicas rotted at different records of one window:
both are dark, only the clean one serves (red when only a copy damaged at the
first record is named); an EC log extent with a rotted data shard (its sidecar
gone) is reclaimed by GC; a replicated extent shared by a split's children, the
replica GC reads first rotted: the left child drops it and that replica is
isolated. `system_gc_damaged_record_relocation.rs`: live large values before
and after a damaged record that sits behind a carry (512-byte GC chunks) are
relocated and read back after the extent is freed. (The first-read replica is computed in the test from the client's
rotation; the isolation asserts fail if that rotation changes.) Ablations red:
GC giving up at the damaged record, GC not reporting, replay finding no copy,
replay not naming the replica. `select_clean_replica_chunk` unit test.

Tests: `wal_record::tests` (every proper prefix is a torn tail, a whole damaged
record is not, repair larger and smaller, no wait past the extent or above the
largest record, a damaged length at a chunk edge),
`crates/manager/tests/system_wal_torn_tail.rs` — one replica back with a rotted
length mid-extent or with half a record at the end serves every acked key; one
replica back with the last whole record rotted does not open, and does once the
others return; three replicas with the shortest torn: open, GC reclaims the
extent as replicas and after an EC conversion, reopen. Ablations red: no length
repair; a leftover at the committed end treated as damage (replay and
`select_clean_replica_chunk`); GC refusing a leftover; a whole record failing
its CRC at the end read as a torn tail.

Trigger is power-loss / bit-rot class (a process kill loses nothing un-fsynced + leaves
the dirent).

## Compio 0.19 runtime

The runtime dependency is 0.19.2, requiring Rust >=1.95. The explicit child CPU
pin remains before runtime construction; P-log and P-sst keep separate affinity.
JoinHandle now reports JoinError::Panicked/Cancelled and still cancels on drop.
Supervised/fail-stop tasks keep their inner catch_unwind for error reporting and
restart/exit policy. Receive concurrency, backpressure and runtime scheduling
settings remain unchanged. The binary can opt into prepared-replica TCP zerocopy.

## Retiring partition connections on reload

Closing PartitionHandle ends both the listener and its existing connection
tasks, releasing their req_tx and PartitionData references. Only the accept
task waits on the handle's cross-thread `shutdown_rx`; when it exits it cancels
a `compio::runtime::CancelToken` whose `wait()` every accepted connection
awaits, so the connections are woken from the partition thread itself. The
token is single-thread by construction (`Rc`, an unsync event): the right
primitive for a one-to-many signal inside one runtime, where `futures::Shared`
(an `Arc` and a `Mutex` of wakers) is built for crossing threads.

This is load-bearing. A wake from another thread goes through compio's
cross-thread queue, an `ArrayQueue` of `sync_queue_size` (64) whose producer
spins while it is full (compio-executor `task/remote.rs`). When each
connection awaited a shared clone of `shutdown_rx` directly, the PS main thread
woke them all inside `futures::Shared`'s waker lock; past 64 the queue filled,
and the partition thread — polling a woken connection's clone — blocked on that
same lock instead of draining the queue. The main thread then stopped for good:
no heartbeat, the manager evicted the PS, the process stayed alive (a stress
run, 69 connections on one partition). Same-thread wakes use the local queue
and never spin. `manager/tests/partition_reload_many_connections.rs` (300 idle
connections, then a range change) is red with the old fan-out. This is
required on merge/reload: a connection left alive would keep serving the old
frozen partition even after the manager published a new epoch. Client pools
now retain healthy connections after status refusals, so teardown must be
owned by the retiring partition rather than happen accidentally via client
reconnection. The token's `wait()` future is polled first when both it and the
connection are ready. The token signals on `cancel()`, not on drop: an early
exit from the accept task that skips the cancel would leave the connections
open (the reload test goes red). Normal request processing adds no per-request RPC.
Manager's system_status_connection_reuse covers the merge/reopen window while
an SDK client keeps its pre-merge connection and routing cache.

## Conditional metadata writes

MSG_COMPARE_WRITE runs inside the sole partition write actor, so conditional writes
are compared in arrival order. The comparison reads the committed (MVCC-visible)
value; a write applies to the memtable only once its batch commits. So when the
key has a write still uncommitted — queued in `pending` (`WriteRequest::writes_key`)
or in a batch in flight (`inflight_write_keys`, a hash: a collision only costs a
wait) — the actor first commits everything admitted (the admission drain, which
stops at a poisoning completion). A key nothing has written since its last commit
— a new name, the usual case — waits for nothing. Either way the guarded write is
then queued in `pending` and commits with the next group-commit batch, answering
the client from there like a put (`compare_write_admit`). It used to append and
await its own batch while holding the actor: concurrent creates then each paid a
serialized append, and 4 sessions creating in one directory ran ~35% slower
than with plain puts. Group-committed, the same creates run 10.4–10.9K/s when
they skip the parent's mtime (the conditional write on that one busy key is what
still serializes; the fs layer writes it at most once a second, see its guide).
A comparison that fails is answered at once.
Parking a request whose key is uncommitted instead of draining, so the actor keeps
admitting others, was measured slower on that workload (5.2K vs 6.2K creates/s):
most such requests are stale and fail after the wait anyway. Comparing against the
newest queued value instead of draining is not sound: a batch can fail before
anything is written while a later one commits, which would persist a write derived
from one that never applied. The lookup is bounded to 64 KiB + 1 and
checks epoch/range/freeze both before and after I/O. SST reads, expiry, tombstones
and GC read pins use the existing GET core. A mismatch returns a body-level
CODE_PRECONDITION, not a stale-routing frame error. Namespace/authz apply before
admission. UUIDs in object metadata give the adapter an ABA-free ETag.
Tests: `crates/manager/tests/compare_write_concurrency.rs` (one winner of 32
creates, no increment lost by 8 read-CAS loops, a comparison sees a put sent just
before it; without the uncommitted-key drain all three are red).

MSG_COMPARE_WRITE (0x61) is the one conditional write: a value from the frame's
tail or a delete, a TTL, and a lease, all optional. `drain_bulk_writes` receives
a large tail into a pooled buffer as for MSG_PUT, and `decode_conditional` turns
it into a `Conditional` (value as `Bytes`, so the tail is never copied; the
64 KiB cap is on `expected`). With `expected = None` the comparison is presence only
(`lookup_live`, shared with HEAD): it resolves no value pointer, so a present
large value is not read from the log and a GC pin on its extent does not matter.
A present key's write is refused before anything is queued. A value over the
inline cap is refused in the reply body (`CODE_VALUE_TOO_LARGE`, as
`enqueue_put` does): as a frame error the client read it as a routing miss
and re-sent the whole value ten times. Conditional writes count in `req_count`
like every other request; the presence lookup records no read metrics. Tests:
`crates/manager/tests/write_options.rs` (red without the presence check, without
the TTL or the lease on any write, or with the oversized value refused as a frame
error), `compare_write_tail_is_recvd_into_a_pooled_buffer` (red without the
pooled-receive recognition). Order: epoch/range/freeze, then the lease (on a
data partition the request may be held for M's word), then the comparison, then
the writer slot again for a name issued here, then the write — a misrouted
request is never asked about. A conditional delete writes a tombstone through
the same batch. `crates/manager/tests/compare_write.rs` covers the lease: a
writer slot survives a PS `kill -9` (its epoch still writes, another is
refused).
