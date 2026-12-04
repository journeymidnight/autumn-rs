# autumn-fs multi-client consistency: inode lease — design

**Code**: `crates/partition-server/src/lease/` (`registry.rs` table, `service.rs`
requests, `peer.rs` between partitions, `validate.rs` the write check on data
partitions) · `crates/rpc/src/lease_rpc.rs` (wire) · `crates/client/src/lease.rs`
(SDK) · `crates/fs/src/ino_lease.rs` (inode names) · `crates/fs/src/lease_tasks.rs`
(per-session heartbeat / polls / eviction)

## 1. Semantics

The same fs tree can be opened by several frontends at once: the kernel mount `autumn-fuse`, the CLI `autumnfs`,
PyO3 `autumn.Fs`, and the `autumn-s3` gateway. All of them hold leases from the partition servers, and a
partition does not distinguish client families (`kind` is part of the holder's identity, nothing more), so several
kinds of frontend on the same inode are covered by the same lease / invalidation machinery.

| Scenario | Semantics |
|------|------|
| Several clients read the same file concurrently | Safe: read leases can have multiple holders |
| Several clients write the same file concurrently | Single writer: another client's write request returns Conflict (the mount maps it to EBUSY) |
| writer writes → reader elsewhere reads | close-to-open: visible as soon as the writer releases |
| Delete a file still open elsewhere | Data reclamation waits until there are no other holders (EXCLUSIVE) |
| Overwritten during an S3 GET | The GET reads the old content to the end (STABLE + REPLACE) |

Non-goals: POSIX byte-range locks (`fcntl(F_SETLK)`); merging multiple writers to the same file; atomic
rename (`dir::rename` is several non-transactional KV operations, and leases do not change that); reads
linearizable across a change of the partition's server.

## 2. Who issues a lease

A lease is named by a byte string bound like a key (namespace prefix, authz prefix, routing); an inode's lease
is named by its inode key. The partition whose range holds the name issues it (M). etcd holds no lease state:
the writer slots are records in M's own log and checkpoint. A file of up to one stripe unit keeps its data
beside its inode, in M; a larger file's other units live in other partitions (P).

## 3. State

One entry per name: at most one **writer slot** (WRITE, REPLACE or EXCLUSIVE, with its holder and
version), readers, STABLE readers, and a forced acquire's pending deposition.

- **Identity** `ClientId { kind, uuid, host }`: the holder is `(kind, uuid)`; `uuid` is generated once per
  `FsState` and does not change within a session. A fuse mount and a PyO3 `autumn.Fs` are each one client;
  autumn-s3 has one `FsState` per worker thread. `host` is for diagnostics only.
- **version** is a record number of the partition (`rec`): a grant of the writer slot takes the record's
  number, a drop sets the version to its own. Numbers continue above everything the partition has seen
  after any reopen, so versions never go back.
- **Persistence**: every change of a writer slot is an `OP_LEASE` record in the partition's log, committed
  with the partition's writes, and the checkpoint carries the table (`TableLocations.leases`); a reopen
  restores it and replays the records after it. Readers and STABLE readers are memory only: after a reopen
  the partition grants no WRITE or EXCLUSIVE on an existing key for `--lease-grace-ms` (6 s), so they can
  register again.
- **Timing**: TTL `--lease-ttl-secs` (30 s); clients renew every held lease every `--lease-heartbeat-secs`
  (5 s) (fuse, PyO3 and autumn-s3 run this background task; the `autumnfs` CLI is a one-shot command and
  does not renew); force-acquire grace `--lease-revoke-grace-ms` (5 s); the expiry scan runs every second;
  each client inbox is capped at 1024 events.

## 4. Modes

| Mode | Purpose | Coexistence with holdings of **other clients** |
|---|---|---|
| `READ` (1) | Read | Rejected only by EXCLUSIVE |
| `WRITE` (2) | In-place modification | Takes the writer slot; rejected by another's writer or STABLE |
| `STABLE` (3) | S3 GET pins the content | Rejected by another's WRITE / EXCLUSIVE; coexists with REPLACE |
| `REPLACE` (4) | S3 overwrite: swap the inode out from under the name | Takes the writer slot; excludes only other writers, readers and STABLE continue |
| `EXCLUSIVE` (5) | Reclaim inode data (after unlink) | Takes the writer slot; rejected by any holding of another client, and rejects every new lease while held |

The same client can hold read and write at the same time (ffmpeg faststart: a write fd + a read fd); conflicts
only consider **other** clients. The table is one constant, `CONFLICTS[requested][held]`.

Reclamation: `reclaim_unreachable` / `reclaim_live` take EXCLUSIVE; if it cannot be obtained, the tombstone is
left for the periodic scan. Each phase that deletes asks for EXCLUSIVE again and deletes under the epoch that
grant returns.

## 5. Protocol (partition RPC `0x63`–`0x66`)

Every request carries a list (one partition, many names); the SDK groups names by partition and answers each at
its own index.

**Acquire (`MSG_LEASE_ACQUIRE`)** items `{ name, mode, force, with_value }` → per item a code and
`{ version, writer_present }` (and the key's value with `with_value`; a missing key grants nothing and answers
`LEASE_NOT_FOUND`). A conflict answers `LEASE_CONFLICT` at once. `force` only applies to WRITE taking over
WRITE: the holder is told `EVENT_WILL_REVOKE_IN` and deposed after the grace (a drop record, then the grant);
until then `LEASE_REVOKE_PENDING` with `eta_ms`. A grant of the writer slot also waits for the data partitions
that confirmed the previous writer to forget it (section 6), and for the grace after a reopen.
`LEASE_UNAVAILABLE` (frozen, the record did not commit, the name moved) is asked again.

**Release (`MSG_LEASE_RELEASE`)** gives up every mode held on each name. A writer's release is a drop record;
once committed, every reader of the name gets `EVENT_WRITER_CLOSED` with the new version.

**Heartbeat (`MSG_LEASE_HEARTBEAT`)** renews; `held = false` means the partition no longer lists the holding
(expired, deposed, or a reader lost to a reopen), and the client drops its cache of the inode (a write slot
stays, marked revoked).

**Poll (`MSG_LEASE_POLL`)** a long poll of the client's inbox in one partition, up to 10 s; an event wakes it.
Events `{ name, version, kind }`:

| kind | Value | Meaning |
|---|---|---|
| `EVENT_WRITER_CLOSED` | 1 | Writer released; version is the drop's |
| `EVENT_LEASE_REVOKED` | 2 | The writer slot was taken away (TTL, forced acquire) |
| `EVENT_META_CHANGED` | 3 | Empty name: the inbox overflowed, everything held there must be read again |
| `EVENT_WILL_REVOKE_IN` | 4 | To the current writer: a forced acquire; `version` carries the grace in ms |

## 6. Writes under a lease

A write names its lease: `(lease_name, lease_epoch)` on every write form (empty name = anonymous, not checked).

- **On M** the epoch is compared with the name's writer slot; another epoch is refused `CODE_FENCED`.
- **On P** the write is admitted on M's word that the epoch is the writer slot's (`MSG_LEASE_VALIDATE`), kept
  `--lease-validate-ttl-ms` (5 s) from when it was asked. With no word the request waits while P asks
  (`--lease-validate-timeout-ms`, 3 s; then Unavailable, nothing applied); later writes of its keys wait
  behind it. Before M grants the writer slot to another holder, every P it confirmed the old one to is told to
  forget (`MSG_LEASE_INVALIDATE`) and acks once the writes it admitted on that word are answered; a P that
  cannot be told is waited out until its word has lapsed. After a reopen M tells every partition of its
  namespace to forget what earlier instances of it confirmed (`MSG_LEASE_INVALIDATE_RANGE`).
- Before answering a question M proves it still owns its log (a commit-length probe at its owner epoch), so a
  deposed instance cannot confirm anything.

So once a new writer is granted the slot, no write under the old epoch lands on any partition — except one
admitted on a word just before it lapsed and stuck in its append past the lapse (a stopped or stalled P),
which the design accepts.

## 7. Failures and recovery

| Case | Handling |
|------|------|
| Writer TTL expires | A drop record; readers get `EVENT_WRITER_CLOSED`, the writer `EVENT_LEASE_REVOKED` |
| Reader / STABLE TTL expires | Removed silently |
| Partition reopens (restart, move, split, merge) | Writer slots restored from checkpoint + log; readers register again within the grace; M broadcasts the range invalidation |
| A partition's poll fails / overflows | The client invalidates the caches of what it holds there and releases those READ slots; WRITE slots stay |
| Manager failover | Nothing: leases are not the manager's |

## 8. Invariants

1. **The issuing partition decides**, under one borrow; the write path acquires first, and conflicts are
   answered at once.
2. **The writer flushes dirty buffers before releasing**; the release's record commits before readers are
   told — when a reader receives the event the new data is already in KV, and the event carries the new version.
3. **Client caches are tagged by version**; an invalidation is a veto: a stale cache reloads before serving.
4. **A broken poll = invalidate the caches of that partition's holdings**; the overflow event takes the same path.
5. **Renewal failure = self-revoke**; writes on a revoked lease fail fast, and a flush carries the epoch it
   was written under, which the partitions refuse.
6. **The write lease is obtained before the first Put**, and every write under it carries its name and epoch.
