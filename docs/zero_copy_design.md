# How TCP and UCX keep a value out of the CPU

Where every byte of a value is copied on its way between a client, a partition server and an extent node — and the mechanism that decides it, per transport.

*Present state of the tree; wire 98, client window `[98, 98]`. Every copy and registration claim below names the file and function that makes it true; a claim with no citation is a claim to distrust.*

## 1. What counts as a copy

Each network hop has one copy nobody can remove and a number of copies the design can. The unavoidable one is the transport's:

- **TCP** — the kernel copies into (or out of) the buffer the syscall names. One copy per hop, always.
- **UCX stream** (UCP Stream) — the same shape: a stream receive unpacks into the destination, so the receiving CPU pays one copy per hop. UCP Stream has no rendezvous.
- **UCX rendezvous** (an active message of `BULK_MIN_BYTES` or more) — *none*. The receiver's NIC reads the sender's registered memory and writes the receiver's registered memory; neither CPU touches the bytes. *transport/src/ucx/am.rs*

Everything else is an *application* copy: a memcpy out of a receive buffer into somewhere the program wanted the value, a staging copy made so the NIC can be handed memory it is allowed to read, a clone made because a type owns its bytes. The rest of this page is about those.

Two constants decide nearly everything:

| Constant | Value | What it decides | Source |
|---|---|---|---|
| `BULK_MIN_BYTES` | 64 KiB | A value at or above it is worth its own machinery: its own message on the write path, a pooled or caller-owned receive on the read path, rendezvous instead of eager on UCX. Below it the per-value machinery costs more than the copy it saves. | transport/src/lib.rs |
| `VALUE_THROTTLE` | 4 KiB | Above it a value is written to the log and the LSM keeps a `ValuePointer` instead. So every value an SST or a memtable holds inline is at most 4 KiB, which puts every reply served from one under the cut above — the reason a memh on that memory buys nothing. | partition-server/src/lib.rs |
| `MAX_CHUNK_BYTES` | 256 MiB | The largest pool buffer, so the largest value that can be staged for a UCX send or landed for a UCX receive. Past it the path changes rather than the size. | transport/src/ucx/regpool.rs |

> **Two qualifications apply to every 0 in the tables below.**
>
> **The buffered prefix.** A bulk receive first drains whatever of the value already landed in the read window out of the decoder and into the destination (`drain_into`: *partition-server/src/lib.rs `drain_bulk_writes`* for a write at the PS, *rpc/src/client.rs* `recv_value_pooled` and `recv_value_ucx` for a pooled read on TCP and UCX, *rpc/src/client.rs* `read_loop` for a read into lent memory). That is one copy of at most one read window — ≤ 64 KiB, and 0.8 % of an 8 MiB value — but at exactly 64 KiB the prefix can be the whole value. Over UCX a value of 64 KiB or more travels beside the frame rather than on the stream, so there is usually nothing buffered to drain.
>
> **64 KiB is a floor, not a preference.** Below the cut every form falls back to the stream and the decoder: a UCX stream send is copied into a pool buffer whatever memh it carries (`ucx_send_staged`, *transport/src/ucx/endpoint.rs*), and a TCP reply under the cut is decoded whole and then copied into its destination (`bulk_fast_path`, *rpc/src/client.rs*). So each 0 below is a zero *at or above* 64 KiB.

## 2. The currency: who owns the memory

There is one process-wide buffer pool, and it is the same pool under both transports — what differs is that its chunks are registered with the NIC (`ucp_mem_map`) when the runtime transport is UCX, and are plain recycled memory on TCP. *transport/src/ucx/regpool.rs*

- **Chunks**: anonymous mappings, registered once and — overflow chunks aside — never unregistered while the process lives. Each thread claims one and allocates 4 KiB-granular ranges from it, so the lock is uncontended except for frees from other threads. Process cap `--ucx-regpool-cap-bytes`, 16 GiB.
- **Three uses, three budgets**: `Receive` 40 % (a client's value at the PS, an append at the extent node), `Reply` 40 % (read data), `Staging` 20 % (bytes copied in to be sent), and a single thread may hold at most half of a use's share. The budgets exist to break a cross-process cycle: an append receive must never wait on read replies being fetched. *regpool.rs `enum Use`, `USE_SHARE`*
- **`RegBytes`**: `PooledBuf::freeze` turns a buffer into bytes that carry their chunk's memh, so a UCX send hands UCX the registration instead of making it look the memory up. A slice keeps the memh; an empty slice drops it, so a memh never outlives its chunk. *regpool.rs*
- **`Region` and `lend`**: caller memory registered once and lent to a send or a receive without a copy, with a `Returned` future that resolves when the last clone is gone. *transport/src/lend.rs*
- **`Arena`**: registered chunks outside the pool's cap and budgets, for values held long — the PS memory tier copies a value in once and every later UCX send of it is unstaged. *regpool.rs*
- **`RecvDest`**: memory lent to exactly one receive, as an owned buffer. Its paired `Released` resolves *only* from the dest's `Drop`, which is the whole safety argument — compio keeps an owned buffer until a dropped read's completion lands, so "released" means nothing writes that memory any more. `RecvDest::owning` is the same loan over memory the receive itself owns. *transport/src/recv_dest.rs*

> **UCX is never handed memory to register itself.** `send_am` takes a `Staged`, and only `Staged::of` builds one: a value that carries a memh passes through, and any other is copied into a pool buffer and sent with *that* buffer's memh. An unregistered value larger than a chunk is refused outright rather than handed over. The copy is counted (`am::staged_bytes()`, on the regpool log line and in `/metrics`). *transport/src/ucx/am.rs `Staged::of`, `send_am`*

## 3. The write path, hop by hop

A put of 64 KiB or more is `MSG_PUT` with the value as the frame's own tail; smaller values are packed into one `MSG_BATCH_PUT` per partition, their bytes back to back in the tail. Either way the value is never encoded into a struct and never covered by the frame CRC — the frame CRC covers the header and the ctrl, and the value's integrity is the transport's plus the storage layer's.

| Hop | TCP | UCX | Source |
|---|---|---|---|
| **Client → PS**, value already in pool memory (`ValueBuf`, a `RegBytes`) | 0 | 0 | rpc/src/client.rs (`call_vectored_bulk`) |
| **Client → PS**, value in the caller's own heap (`Bytes`, `Vec<u8>`) | 0 — *writev from it* | 1 — *staged* | transport/src/ucx/am.rs `Staged::of` |
| **PS receives** a write of 64 KiB or more | 0 | 0 | partition-server/src/lib.rs `drain_bulk_writes` |
| **PS → EN** append, body segments that carry a memh (a value the PS received into a pool buffer; an SST segment built in the arena, §3.2) | 0 | 0 | stream/src/client.rs (`append_segments`); partition-server/src/sstable/builder.rs |
| **PS → EN** append, body segments with no memh (a WAL record's head and CRC; an SST segment the arena had no room for) | 0 | 1 per replica | transport/src/lib.rs `post_frame_values` |
| **EN receives** the append | 0* | 0 | rpc/src/frame.rs `read_window`, `finish_read` |
| **Memtable insert** of an inline value | 1, deliberately | partition-server/src/background.rs `finish_write_batch` |

*On TCP the extent node reads into the frame decoder's *own* buffer (`read_window` / `finish_read`), so the kernel copy is the only one and the payload is then shared by refcount between the decode, the owner mailbox and the `pwritev`. The one exception is the part of a large frame that arrived in the window before its header was parsed, which `try_decode`'s reserve copies once: ~0.45× of a 1 MiB append per replica, ≤0.06× at 8 MiB.

Three details carry the write path:

- The value rides onward as a `RegBytes` — through `PartitionRequest.bulk_value`, `WriteOp::Put`, the WAL record's segments and the append's `PreparedPayload` body — so the PS→EN send hands UCX the same registration the client's value arrived in.
- The memtable copy is the one place the write path copies on purpose; §3.1 is what decides it.
- An unregistered body is cut into pieces of at most 4 MiB and staged a few at a time (window 4), so a 1 GiB SST to three replicas holds 3 × 4 × 4 MiB of staging rather than 3 GiB. Registered pieces skip both the cut and the window. *rpc/src/frame.rs `encode_am_frame`; transport/src/lib.rs `post_frame_values`*

### 3.1 Three size tiers at the PS, and the one thing that separates them

A received value is in one of three states by the time the PS is done with it, and the cut points are `VALUE_THROTTLE` (4096 bytes, exactly: 4096 is inline, 4097 is a pointer) and `BULK_MIN_BYTES`:

| Value size | Where it lands | Application copies | What is pinned, until when |
|---|---|---|---|
| ≤ 4 KiB | the decoder's read window, as a slice | 1 — *into the memtable* | the window — until the append lands *and* Phase 3 has run |
| 4 KiB – 64 KiB | the decoder's read window, as a slice | 0 | the window — until the append lands |
| > 64 KiB | a pool buffer, received into directly | 0 — *beyond the prefix, §1* | the pool buffer — until the append lands and the last clone drops |

One variable separates them: **whether anything that outlives the request holds a reference to the bytes.** Over 4 KiB the memtable holds a `ValuePointer` and nothing long-lived touches the value at all, so the slice is released the moment the append completes — the middle tier is the only one that is both copy-free and leaves nothing pinned. At or under 4 KiB the entry holds the value itself, and an entry can live for hours.

**The copy is not there to free the window sooner.** It happens in Phase 3 (`finish_write_batch`), which runs *after* the append has landed, so the window was pinned for that whole time regardless. Without the copy the window would not be released later — it would be held for as long as the entry lives, so one memtable entry would pin a live connection's receive buffer indefinitely. What bounds the pinning meanwhile is the per-connection in-flight cap: a connection holds at most that many requests, so at most that many windows and pool buffers. *partition-server/src/background.rs `finish_write_batch`; partition-server/src/lib.rs `VALUE_THROTTLE`*

### 3.2 What the PS writes out of itself: the arena

Everything above is about a value the PS *received*, which arrives in a pool buffer and therefore already carries a memh. A flush or a compaction is the other direction: the bytes are *built* by the PS, so unless they are built in registered memory the UCX send has to stage a copy of every one of them. An SST segment is ordinary heap memory far above the cut, so it goes as a frame value and the staging copy covered the whole table — the largest single copy in the system, paid on the thread that sends it.

`Arena` is the answer: the pool's chunk type (256 MiB mappings, registered on first use under UCX) but its own chunks, outside the pool cap and its budgets, never freed while the arena lives. `SstBuilder` takes each segment from it (`alloc` → `PooledBuf`, frozen into a `RegBytes` that keeps the chunk's memh), so `append_segments` hands the extent nodes the table as it lies. *transport/src/ucx/regpool.rs `Arena`; partition-server/src/sstable/builder.rs `SstBuilder::in_arena`; partition-server/src/lib.rs `new_sst_arena`*

Two things follow from arena memory not being able to grow. The MetaBlock gets a **segment of its own** rather than extending the last data segment (it carries the bloom and the block index, so appending it would have forced that segment back onto the heap), and a block larger than a whole segment — legal, since one key is not bounded by `--sst-segment-bytes` — **spills to the heap** and is staged like any other heap value. Falling back is always available: a segment the arena has no room for is built on the heap and staged exactly as before, so sizing the arena trades memory for copies and never correctness.

**Sizing.** A build takes its data segments at *full* `--sst-segment-bytes` each, not at their byte length: `freeze` slices the view, not the range, so a segment holds its whole buffer until its append completes. A table therefore costs the arena about its own size. The arena is per PS while `--ps-bulk-inflight-cap` is per PARTITION, so the demand is that cap times `--flush-mem-bytes` for every partition flushing at once, plus a compaction output up to `--compact-max-sst-bytes` times `--major-compact-parallelism`. `autumn_ps_sst_arena_used_bytes` against `..._mapped_bytes` is how an operator sees whether the builds in flight fit; what does not fit is built on the heap and staged, which is where `am_staged_bytes_total` moves.

> **What does not belong in an arena.** The same question decides it everywhere: *is this object itself handed to the transport as a value of 64 KiB or more?* A memory-tier page of 64 KiB and up is, and lives in the arena; a smaller one is not, and `mem_tier.rs::hold` leaves it on the heap. A memtable's inline value is not (`VALUE_THROTTLE`). An SST block is not — it is a container, and only one entry's 4 KiB value is ever sent out of it (§4.4). Such a value rides the stream, where `ucx_send_staged` copies each part into a slab of its own and sends that slab's memh without reading the source's, so the source's memh goes unread — `MSG_GET_AM` excepted, which attaches it at any size (§4.4) and is the one path where registering a small value still pays. An arena is for what leaves *whole*.

## 4. The read path, hop by hop

A read is `MSG_GET` (or `MSG_BATCH_GET`), and the value comes back as the frame's raw tail rather than inside the reply struct. Where the value lands is decided by the *receiver*, from the length that actually arrived, not by the caller's expectation.

### 4.1 Extent node to partition server

| Step | TCP | UCX | Source |
|---|---|---|---|
| EN reads the value into a pool buffer and sends it as the frame's value | 0 | 0 — *rendezvous, slab memh* | stream/src/extent_node.rs `build_read_future` |
| PS receives it (`read_value_into_pooled`) and passes it on as `pb.freeze()` | 0 | 0 | stream/src/client.rs `read_value_into_pooled` |
| PS builds the reply as two buffers, head and value, written by one `writev` / re-framed with the value beside it | 0 | 0 | partition-server/src/lib.rs `push_resp`; rpc/src/am_frame.rs `AmOut::reframe` |

### 4.2 Partition server to client

| Client call | TCP | UCX | What decides it |
|---|---|---|---|
| `get_pooled` — "give me the value, anywhere" | 0 | 0 | The value stays in the pool buffer the read loop received it into. *rpc/src/client.rs* |
| `get` | 1 | 1 | The returned `Vec<u8>` is the copy; the return type requires it. |
| `get_many` — the batched read | 1 | 1 | Every found value is sliced out of the reply's tail and copied; the return type requires it. |
| `get_into(dest)` | 1 | 1 | A borrowed `&mut [u8]` cannot be lent to a receive, so the value is received into the pool and copied in. |
| `get_many_into_raw` / Python `BatchClient.get_into`, memory inside a registered region | 0 | 0 | TCP: received straight into the caller's memory (`call_into_dest`). UCX: `MSG_GET_AM`, the value lands in place with the region's memh. *rpc/src/client.rs; transport/src/ucx/am.rs* |
| the same, memory *outside* any region | 0 | 1 | UCX receives only into memory with a memh, so unregistered caller memory gets a pool buffer and one copy in (`landed_bytes`). TCP needs no registration, so the stream form has nothing to pay. |

### 4.3 Client reads straight from an extent node

With `--direct-read` (on by default) a PS answers a ValuePointer range of 64 KiB or more with the value's *position* instead of the value, and the client reads it from an extent node itself. The PS leaves the large-value data path altogether.

| Form | Copies into the caller's memory | Source |
|---|---|---|
| UCX, memory inside a registered region — `MSG_READ_AM`, the node sends the value as the active message the client tagged | 0 | stream/src/client.rs `read_extent_value_am` |
| UCX, memory outside a region — the same message, landed in a pool buffer | 1 | transport/src/ucx/am.rs `am::expect` |
| TCP — the same exact `MSG_READ`, received off the stream into `[ptr, ptr + length)` | 0 | stream/src/client.rs `read_extent_value_into` |
| Either transport, value longer than the memory — the ordinary `MSG_READ` | 1 | stream/src/client.rs `read_extent_value` |

> **Why lending caller memory is `unsafe`, and what it costs.** The memory belongs to the caller, so the receive must be over before the caller may touch it again: the call returns only after `Released`, and a timeout in the middle of a value *ends the connection* rather than leave a receive writing memory the caller took back — which fails every other request on that connection. A caller whose future is dropped in ordinary operation must therefore not use it: those callers ask for memory of the receive's own (`call_into_owned`, `RecvDest::owning`), which is safe because nothing outside holds the allocation. *rpc/src/client.rs; recv_dest.rs*

### 4.4 SST block cache miss

A miss reads a block (≈62 KiB of 4 KiB entries, under the 64 KiB cut) and the cache *keeps* it, so the block needs memory of its own:

- **TCP** — the receive owns the block's allocation (`read_value_owned` → `call_into_owned`), so the value is put there as the frame is decoded and nothing is copied out of a pool buffer afterwards: one copy, the decode. *stream/src/client.rs `read_value_owned`; stream/src/conn_pool.rs `call_into_owned`; partition-server/src/sstable/reader.rs `read_block_via`*
- **UCX** — the owned form is taken only on TCP (`let owned = !runtime_transport_is_ucx()`, *stream/src/client.rs*), so the reply is received into a pool buffer and copied into the block's memory. The copy does not disappear either way: a UCX receive into caller memory is not posted into it but copied in from the chunks UCX has queued (*rpc/src/client.rs `recv_value_into_dest`*).

**The block lands on the heap, never in the PS's arena** (`Bytes::copy_from_slice`), and the reason is worth stating because it is the clearest case of the rule in §6: *a block is a container, not a value.* One miss is two transfers, and only one of them has the block as its value:

| Hop | What is handed to the transport as a value | Size vs the cut | What UCX does |
|---|---|---|---|
| A. extent node → PS | the whole block | ≈62 KiB with 4 KiB entries | stream: the node stages a copy, the PS unpacks into a pool buffer |
| B. PS → client | *one entry sliced out of that block* (`get_entry`) | ≤ 4 KiB < 64 KiB | stream: `ucx_send_staged` copies it into a slab of its own and sends *that slab's* memh, without ever reading the source's |

So on hop B the block's memh is not consulted: the stream path does not look at the source's memory at all (*transport/src/ucx/endpoint.rs `ucx_send_staged`*). The one exception is `MSG_GET_AM`, which sends a value of any size as an active message and does attach the memh it carries — the 64 KiB cut inside `send_am` picks eager versus rendezvous, not whether the memh goes. A block in the arena would therefore save one ≤ 4 KiB staging copy on reads the SDK issues through `get_range_into_raw` (and as the fallback for a declined batch item), and nothing on every other read. That is the same copy a memtable hit already pays. **Block size cannot change the rest.** What hop B sends is bounded by `VALUE_THROTTLE`, so a 128 KiB block merely holds more 4 KiB entries in one container; a 1 MiB block would still hand UCX 4 KiB. A bigger block changes hop A, where the block genuinely *is* the value: past the cut it becomes a rendezvous instead of two staged copies. A block of 4 KiB entries stays under it, but `BLOCK_SIZE_TARGET` bounds a block's *entries* and `finish_block` appends a `4N + 8` footer outside that bound, so a block of many small entries already reaches ≈68 KiB at `MAX_ENTRIES_PER_BLOCK` and crosses it today.

A memtable hit is the same story with one hop fewer: `MemEntry.value` is heap `Bytes` (*partition-server/src/lib.rs*) and its ≤ 4 KiB value is copied at the send too. Holding a block in the arena instead costs the arena's 4 KiB granularity on a ~62 KiB block, an arena mutex per miss on the partition thread, and arena room SST building wants, against that one saved copy on the `MSG_GET_AM` path alone.

## 5. What the two transports do differently

|  | TCP | UCX |
|---|---|---|
| Unavoidable per-hop cost | the kernel copy | the stream unpack below 64 KiB; nothing at or above it (rendezvous) |
| Registration | none; pool chunks are plain recycled memory | every chunk registered once; a value without a memh is staged into one, never handed over for UCX to register |
| Large value of a frame | the frame's raw tail, received into a pool buffer or the caller's memory | beside the frame as active messages, fetched by the receiver's NIC into its pool buffer (`FLAG_AM_VALUE`) |
| Small parts and server replies | written as they are, from borrowed memory | copied into one pool buffer per send (`ucx_send_staged`): handed the caller's memory UCP Stream registers every iovec through UCX's cache, and memory that turns over misses that cache on every send |
| Receiving into memory the caller lent | an owned read into it (`read_exact_into_dest`) | no posted receive — a posted stream recv cannot be cancelled, so each queued chunk is copied in instead (`recv_data_with`); the asked-for forms (`MSG_GET_AM`, `MSG_READ_AM`) land in place when the memory is registered |

## 6. The rules that keep it true

- **The frame CRC never covers the value.** A per-value CRC was measured at ~20 % of a core at 8 MiB; value integrity is the transport's (NIC ICRC, TCP checksum) plus the storage layer's (the append's own crc32c in its ctrl, the WAL record CRC, the SST block CRC).
- **An active-message value must be registrable.** A literal behind `Bytes::from_static` lives in `.rodata`, its registration fails, and under the default protocol stack the connection then stalls. Heap-copy any constant that can become a frame value; stream sends copy into the pool and take anything.
- **A pooled receive is owned by the read loop**, not by the caller's future, so a cancel or a timeout returns the buffer to the pool instead of leaving a NIC writing freed memory. That is why pooled is the default and lending is the exception.
- **Every size-varying transfer derives its deadline from its length** (`IoDeadline::for_len`), never a fixed duration — a 256 MiB transfer and a 4 KiB one cannot share a timeout.
- **A full pool makes a budgeted caller wait, then refuses it** rather than quietly handing out memory UCX would have to register, and the refusal has an answer at every call site (the PS answers `Unavailable` and the client retries; a PS refused a read reply reads through its own copy path). The unbudgeted callers — an append receive, send staging, a value over a thread's share — may not refuse, so past the cap they take an overflow chunk, registered when it is made and freed when its last buffer returns. Unregistered heap memory is left for exactly two cases, both counted (`out_of_pool_total`): a request larger than a chunk, and an overflow mapping that failed.

## 7. What still costs a copy

Named here because an undocumented copy is the one that comes back:

- **A UCX append of an unregistered body is staged once per replica.** What carries no memh is the WAL batch: a record's head and CRC are their own segments and the batch rides the stream below the cut, profiled (bpftrace, UCX 4 KiB writes) at 2.7 % of the PS's CPU under `write_vectored_all`. The SST segments are not in this (§3.2), which is what keeps it small — built on the heap they would put every byte of every table here, on the thread that sends it. Sharing one staged copy across the three replicas' sends is not free — the staging window that bounds pool residency applies only to unregistered pieces — so it stays an open item.
- **Small UCX active messages are staged too.** On rc_mlx5 a value from 515 B up is sent zero-copy, i.e. registered, so the PS's small `MSG_GET_AM` replies each pay a pool buffer and a copy.
- **The memtable owns its inline values** (§3.1), and a flush copies each value out again when it builds its iterator items.
- **A client reading into unregistered memory over UCX** pays the landing copy (§4.2). Registering the memory once removes it.
- **A block the SST cache keeps** is copied once as the frame is decoded (§4.4): the cache outlives the receive, so the bytes must leave it. Over UCX it is copied again on the way out, because the 4 KiB entry served from it rides the stream, which stages every part (§4.4); only `MSG_GET_AM` would read its memh.
- **The buffered prefix of any bulk receive** is copied once out of the decoder (§1): bounded by one read window, and the whole value when the value is exactly at the cut.
- **The prefix of a large TCP frame** that arrived before its header was parsed is copied once by the decoder's reserve (§3). Sizing each boundary window to the previous frame removed that copy and measured slower.

## 8. Reading the counters

Each claim above has a counter behind it, so a run can be checked rather than believed:

| Counter | Says |
|---|---|
| `am::sent_bytes()` → `*_ucx_am_sent_bytes_total{memh}` | bytes sent as active messages with a registration, and without one (only a value whose own staging buffer could not be registered — an unregistered value over a chunk is refused, not sent) |
| `am::staged_bytes()` → `am_staged_bytes` on the regpool log line, `*_ucx_am_staged_bytes_total` in `/metrics` | bytes copied into a pool buffer before a send because they carried no memh. With the SST segments built on the heap instead (§3.2) a 20 s UCX 4 KiB perf-check leg stages 30.7 GB on the PS; built in the arena, the same leg stages only what the arena had no room for — 2.46 GB at the 1 GiB default — while sending 23-24 GB as active messages all carrying a memh. Measured against `--sst-arena-bytes 0` on one leg (compactions serialized, so each had the whole arena): the write phase staged 6.41 GB on the heap against 1.65 GB in the arena, and compaction 17.38 GB against nothing, for 6.01 against 5.25 ms of PS CPU per MB of SST written. So what the default has no room for is the overlapping flushes, not the compaction outputs. |
| `am::in_place_bytes_total()` / `landed_bytes_total()` | asked-for values received straight into registered caller memory, versus into a pool buffer and copied in |
| `ucx_stream_sent_no_memh()` | stream sends handed to UCX without a memh |
| `regpool` snapshot (`--regpool-log-interval-secs`, `/metrics`) | per use: quota, bytes in use, high water, waits, timeouts, refusals, and `over_cap_total` / `out_of_pool_total` for what went past the cap or onto the heap |
| Python `autumn.ucx_am_counters()` | the same five active-message byte counts from a client process |
