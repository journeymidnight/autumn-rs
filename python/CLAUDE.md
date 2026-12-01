# autumn-python (the `autumn` PyO3 module)

The PyPI distribution `autumn-rs`, imported as `autumn`. It is `exclude`d from
the workspace, so it carries its own copy of the compio `[patch]` (see
`Cargo.toml`).

## Surfaces

- `Client` (`lib.rs`): asyncio. One compio thread per client; each op resolves
  an asyncio future through `call_soon_threadsafe`. Low-frequency ops only:
  every op pays a GIL round trip.
- `EventBatchClient` (`batch.rs`): the data path. One `autumn-batch` OS thread
  per client runs a compio runtime with one `ClusterClient`.
- `BatchClient` (`batch.rs`): the same engine, each call submit + wait. Kept
  for callers written against it (the LMCache plugin on PyPI up to its next
  release, `scripts/mem_tier_hot_set.py`).
- `Region` / `register` (`lib.rs`): caller memory registered once for UCX, so
  values move straight between the NIC and the caller's pages.
- `Fs` (`fs.rs`): the `fs/` tree.

## The batch engine (`batch.rs`)

- `submit_batch_{get,set,exists,delete}` extracts every `(key, ptr, len)` under
  the GIL, records the batch in the completion table and pushes it to the
  worker over an unbounded channel. It returns the id without waiting.
- Gets, puts and deletes run one batch at a time, in the order they reach the
  worker, in its data task; the SDK fans each batch out across partitions. An
  existence probe is spawned beside them, so it never queues behind writes.
- On completion the worker marks the batch Done, `notify_all`s the condvar and
  writes 1 to the client's eventfd. It never takes the GIL.
- Two ways to take a result, both from the same table:
  - `wait(id)`: blocks on the condvar with the GIL released (sglang, vLLM).
  - `event_fd()` + `drain_completions()`: an event loop's form (LMCache).
    The drain reads the eventfd before taking, so a batch that finishes in
    between signals again. It `notify_all`s afterwards, so a `wait` on a batch
    the drain took fails instead of sleeping forever.
- The caller's `PyBuffer`s stay in the table until the result is taken, and
  are dropped there, with the GIL held. `close()` and `Drop` wait for the batch
  in flight before releasing anything (a get may still be writing its pages);
  the data task fails a queued batch it reaches after close instead of
  starting it, since it holds no pages yet. Only then is the job channel
  closed, so the worker's runtime never drops a job mid-transfer.
- A get / put / delete that panics aborts the process: an abandoned receive
  could still write pages the caller has been handed back. A panicking
  existence probe holds no pages and completes with an error.
- `drain_completions` returns neutral tuples: `(id, per_key, None)`, what
  `wait` returns, or `(id, None, reason)` where `wait` raises. An engine's own
  success rules (LMCache: a set is ok only when every key was written) belong
  in its adapter, not here.

Verification: `python/tests/event_batch_e2e.py` against a running cluster (see
`docs/ops.md`).
