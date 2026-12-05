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
| Several clients change one directory | Each holds the directory's DIR_MUTATE; one client may hold it delegated (DIR_DELEG), which any other's DIR_MUTATE recalls |

Non-goals: POSIX byte-range locks (`fcntl(F_SETLK)`); merging multiple writers to the same file; atomic
rename (`dir::rename` is several non-transactional KV operations, and leases do not change that); reads
linearizable across a change of the partition's server.

## 2. Who issues a lease

A lease is named by a byte string bound like a key (namespace prefix, authz prefix, routing); an inode's lease
is named by its inode key. The partition whose range holds the name issues it (M). etcd holds no lease state:
the writer slots are records in M's own log and checkpoint. A file of up to one stripe unit keeps its data
beside its inode, in M; a larger file's other units live in other partitions (P).

## 3. State

One entry per name: at most one **writer slot** (WRITE, REPLACE, EXCLUSIVE or DIR_DELEG, with its holder
and version), readers, STABLE readers, DIR_MUTATE holders, and a recall's pending deposition.

- **Identity** `ClientId { kind, uuid, host }`: the holder is `(kind, uuid)`; `uuid` is generated once per
  `FsState` and does not change within a session. A fuse mount and a PyO3 `autumn.Fs` are each one client;
  autumn-s3 has one `FsState` per worker thread. `host` is for diagnostics only.
- **version** is a record number of the partition (`rec`): a grant of the writer slot takes the record's
  number, a drop sets the version to its own. Numbers continue above everything the partition has seen
  after any reopen, so versions never go back.
- **Persistence**: every change of a writer slot is an `OP_LEASE` record in the partition's log, committed
  with the partition's writes, and the checkpoint carries the table (`TableLocations.leases`); a reopen
  restores it and replays the records after it. Readers, STABLE readers and DIR_MUTATE holders are memory
  only: after a reopen the partition grants no WRITE or EXCLUSIVE on an existing key for `--lease-grace-ms`
  (6 s), so readers can register again; a DIR_MUTATE holder's next write is refused and it acquires again.
- **Timing**: TTL `--lease-ttl-secs` (30 s); clients renew every held lease every `--lease-heartbeat-secs`
  (5 s) (fuse, PyO3 and autumn-s3 run this background task; the `autumnfs` CLI is a one-shot command and
  does not renew); recall grace `--lease-revoke-grace-ms` (5 s), which a recalled DIR_DELEG holder that
  reports it is flushing moves on up to `--lease-recall-cap-ms` (20 s) from the recall; the expiry scan runs
  every second; each client inbox is capped at 1024 events.

## 4. Modes

| Mode | Purpose | Coexistence with holdings of **other clients** |
|---|---|---|
| `READ` (1) | Read | Rejected only by EXCLUSIVE |
| `WRITE` (2) | In-place modification | Takes the writer slot; rejected by another's writer or STABLE |
| `STABLE` (3) | S3 GET pins the content | Rejected by another's WRITE / EXCLUSIVE; coexists with REPLACE |
| `REPLACE` (4) | S3 overwrite: swap the inode out from under the name | Takes the writer slot; excludes only other writers, readers and STABLE continue |
| `EXCLUSIVE` (5) | Reclaim inode data (after unlink); remove or settle a directory | Takes the writer slot; rejected by any holding of another client but a DIR_DELEG, which it recalls; rejects every new lease while held |
| `DIR_MUTATE` (6) | Change a directory's entries synchronously | Many holders, in memory, granted at the name's version (which it does not move); rejected by EXCLUSIVE; recalls a DIR_DELEG |
| `DIR_DELEG` (7) | A directory delegated to one holder | Takes the writer slot; rejected by another's DIR_MUTATE, DIR_DELEG or EXCLUSIVE |

The same client can hold read and write at the same time (ffmpeg faststart: a write fd + a read fd); conflicts
only consider **other** clients. The table is one constant, `CLASHES[requested][held]`, and each cell is one of
three answers: compatible; refused (`LEASE_CONFLICT`); recalled. Only what a holder can give back without its
application seeing it is recalled: a DIR_DELEG (by DIR_MUTATE or EXCLUSIVE), and a WRITE by a forced WRITE.
Everything else that clashes is refused, a DIR_DELEG asked for over DIR_MUTATE holders included (the asker
backs off).

Reclamation: `reclaim_unreachable` / `reclaim_live` take EXCLUSIVE; if it cannot be obtained, the tombstone is
left for the periodic scan. Each phase that deletes asks for EXCLUSIVE again and deletes under the epoch that
grant returns.

## 5. Protocol (partition RPC `0x63`–`0x66`)

Every request carries a list (one partition, many names); the SDK groups names by partition and answers each at
its own index.

**Acquire (`MSG_LEASE_ACQUIRE`)** items `{ name, mode, force, with_value, pending_suffix }` → per item a code
and `{ version, writer_present }` (and the key's value with `with_value`; a missing key grants nothing and
answers `LEASE_NOT_FOUND`). A conflict answers `LEASE_CONFLICT` at once. A recall tells the holder
`EVENT_WILL_REVOKE_IN` once and deposes it after the grace (a drop record, then the grant); the request waits
on the partition up to 2 s and is answered as soon as the holder releases, else `LEASE_REVOKE_PENDING` (asked
again at once). A grant of the writer slot also waits for the data partitions that confirmed the previous
holder to forget it (section 6), and for the grace after a reopen. `LEASE_UNAVAILABLE` (frozen, the record did
not commit, the name moved) is asked again.

With `pending_suffix` the partition reads, after the grant, the keys under `name ++ pending_suffix` (a
directory's intent records): any found, or the range not all in this partition (a split cut inside it),
take back a grant other than EXCLUSIVE and answer `LEASE_SETTLE_FIRST` with them (`pending`,
`pending_partial`; more keys than one answer holds read as partial); an EXCLUSIVE grant stands and carries
them. What is known before the grant is answered before it, with nothing granted: a split range, and for
DIR_DELEG keys already there. A renewal (asking for what is held; DIR_MUTATE by a DIR_DELEG holder) reads
nothing: the holder's own pending keys would take its grant back.

**Release (`MSG_LEASE_RELEASE`)** gives up every mode held on each name. A writer's release is a drop record;
once committed, every reader of the name gets `EVENT_WRITER_CLOSED` with the new version.

**Heartbeat (`MSG_LEASE_HEARTBEAT`)** renews; `held = false` means the partition no longer lists the holding
(expired, deposed, or a reader lost to a reopen), and the client drops its cache of the inode (a write slot
stays, marked revoked). `flushing` names the DIR_DELEG holdings the client is being recalled from and still
commits: each moves the deposition to a grace from now, up to the cap.

**Poll (`MSG_LEASE_POLL`)** a long poll of the client's inbox in one partition, up to 10 s; an event wakes it.
Events `{ name, version, kind }`:

| kind | Value | Meaning |
|---|---|---|
| `EVENT_WRITER_CLOSED` | 1 | Writer released; version is the drop's |
| `EVENT_LEASE_REVOKED` | 2 | The writer slot was taken away (TTL, a recall's deposition) |
| `EVENT_META_CHANGED` | 3 | Empty name: the inbox overflowed, everything held there must be read again |
| `EVENT_WILL_REVOKE_IN` | 4 | To the current writer: a recall; `version` carries the grace in ms |

## 6. Writes under a lease

A write names its lease: `(lease_name, lease_epoch)` on every write form (empty name = anonymous, not checked).

- **On M** a write is admitted when its epoch is the name's version, someone holds the name to write (the
  writer slot, or a DIR_MUTATE), and no record that changes the version (a drop, a new holder) is in flight;
  otherwise `CODE_FENCED`. The last part makes every write admitted before such a record was decided land
  before it, so a DIR_MUTATE granted the moment a drop applies has no old write landing after it.
- **On P** the write is admitted on M's word that M admits it (`MSG_LEASE_VALIDATE`), kept
  `--lease-validate-ttl-ms` (5 s) from when it was asked. With no word the request waits while P asks
  (`--lease-validate-timeout-ms`, 3 s; then Unavailable, nothing applied); later writes of its keys wait
  behind it. Before M grants the writer slot to another holder, every P it confirmed the old one to is told to
  forget (`MSG_LEASE_INVALIDATE`) and acks once the writes it admitted on that word are answered; a P that
  cannot be told is waited out until its word has lapsed. A new DIR_MUTATE holder waits the same way for
  words given on an older version (a deposed delegation's), and for the broadcast after a reopen. After a reopen M tells every partition of its
  namespace to forget what earlier instances of it confirmed (`MSG_LEASE_INVALIDATE_RANGE`); it does so only
  when it ever applied a lease record, so the first word it gives commits one (`LEASE_BASE`) if it has not,
  as a partition that gave only DIR_MUTATE words would not have.
- Before answering a question M proves it still owns its log (a commit-length probe at its owner epoch), so a
  deposed instance cannot confirm anything.

So once a new writer is granted the slot (a DIR_DELEG over DIR_MUTATE holders included), no write under the
old epoch lands on any partition — except one
admitted on a word just before it lapsed and stuck in its append past the lapse (a stopped or stalled P),
which the design accepts.

## 7. Failures and recovery

| Case | Handling |
|------|------|
| Writer TTL expires | A drop record; readers get `EVENT_WRITER_CLOSED`, the writer `EVENT_LEASE_REVOKED` |
| Reader / STABLE TTL expires | Removed silently |
| Partition reopens (restart, move, split, merge) | Writer slots restored from checkpoint + log; readers register again within the grace; DIR_MUTATE holders acquire again; M broadcasts the range invalidation |
| A recalled holder does not release | Deposed after the grace (later while it reports flushing, up to the cap); its own DIR_MUTATE goes with the slot |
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
