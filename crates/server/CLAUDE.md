# autumn-server Crate Guide

## Fixed-key core path benchmark

`cargo bench -p autumn-server --features ucx --bench core_path -- <manager>
<tcp|ucx> <bytes> <seconds> <depth> <load|write|read|direct>` uses 256 fixed keys
under `bench/core-path`, warms each measured operation for two seconds, and fails
on RPC errors or missing/short values. Load once before a comparison. Run both
versions against the same data and layout: `perf-check` reads what its write phase
wrote; `perf_check.sh` compacts every partition between the phases (`--before-read`)
so those reads come from SSTs whatever the write phase left in the memtable.
The benchmark is single-threaded and reports sampled operation latency (1/16).

## Purpose

Binary-only crate: the executable entry points that wire the library crates together, plus one-off repair tooling. No library logic lives here.

**Flags.** Every flag a binary takes is declared in `crates/params`: its
role struct (`PsParams`, `EnParams`, `OpParams`, ...) holds every flag, its
ports, addresses, files, cpuset and switches as well as its tunables. `main`
hands it (plus the shared `fs` / `client` structs it embeds) to
`autumn_params::parse_or_exit`, one pass over argv. An unknown argument,
a bad or out-of-range value, a missing required flag (`--psid`, the EN's
`--data`, autumn-s3's `--manager`, the dashboard's `--cluster-secret-file`,
autumn-fuse's `--mountpoint`) or a
removed flag exits 2; `--help` lists every flag with its default and range from
the same declarations. No binary reads a tunable from the environment.

## Host names in server address flags

The manager, EN and PS take a host name wherever they take an address
(`--listen`, `--advertise`, `--manager`, the manager's `--etcd`). Each binary's
`resolve_address_flags` runs right after the flags are parsed and writes the
resolved IP literals back into its params, so everything after it — the
listeners, `designate_managers`, registration, every pool dial — sees only
literals and pays no lookup (the hot path's `parse_addr` stays a parse). The
resolvers are `autumn_transport::resolve_host` / `resolve_advertise` /
`resolve_host_port_list` (blocking `getaddrinfo`, startup only):
- `--listen`: a name's first address.
- `--advertise`: one address, of the `--listen` family when the name has one
  (`localhost` answers `::1` first on most hosts, which a server on `0.0.0.0`
  does not serve). One address, because it is what others dial.
- `--manager` / `--etcd`: every address of every name, duplicates dropped —
  they are failover lists already, so a name with several addresses (a
  headless Service) becomes several managers.
- A name that does not resolve exits 2 with the name in the error. Nothing
  retries: DNS must answer before the server starts, and a name whose address
  changes needs a restart.

`--metrics-listen` is left as given: the metrics thread binds it with
`std::net::TcpListener`, which resolves a name itself.

A `--manager` list of several addresses (now also what one name can become)
must never be dialled whole: the PS split's range lookup (`split_part`) handed
the joined list to `ConnPool` as one address and every split failed
`invalid socket address syntax`. It now goes through the partition's
`StreamClient::get_regions`, the manager rotation every other manager call
uses.
Test: `tests/server_host_names.rs` (manager, EN and PS given only `localhost`,
the PS's list led by a dead manager; bootstrap, a namespace cut, put/get,
nothing registered under a name; an unresolvable name exits 2 for each
binary). Ablations: no startup resolution — both red; the split lookup
dialling the whole list — the cluster test red.

## Binaries

### `autumn-manager-server` (`src/bin/manager.rs`)

**Default port**: 9001

```
autumn-manager-server --cluster-secret-file FILE [--port 9001] [--listen 0.0.0.0] [--transport tcp|ucx] [--etcd 127.0.0.1:2379,... --manager-id N]
```

- Without `--etcd`: in-memory only (metadata lost on restart, no leader election). With `--etcd`: persistent — holds `--manager-id` (required, non-zero, unique per manager; a second process with a held id waits), replays state, runs the leader-election loop. `autumn-op manager-remove <id> --by X` drops a stopped manager from the expected fleet.
- Serves `StreamManagerService` + `PartitionManagerService` on the same port, plus gRPC reflection.
- Prometheus `/metrics` on every PS and EN by default, at its `--port` + 500 (unauthenticated; `--metrics-listen <H>` pins it to 127.0.0.1 when the RPC plane is on 0.0.0.0): performance series only, process-level (no partition label — Prometheus sums servers). `--metrics-port <P>` moves it, 0 turns it off. It runs on its own thread and compio runtime, pinned to no core, reading the server's atomics. The manager serves none and refuses `--metrics-port` / `--metrics-listen`; `autumn-op info --file-sd` prints the PS and EN endpoints as Prometheus `file_sd` JSON.
- The leader-fenced **auto-policy controller** runs in-process (leader only). `--auto-policy-default <NAME>` seeds an Armed policy on a fresh cluster; arming is per-policy (`autumn-op auto-policy start <NAME>`). The **web dashboard is no longer served by the manager** — it is a standalone app (`crates/server/src/bin/autumn_dashboard`) that talks to the manager only through `autumn-op` (it scrapes PS `/metrics` directly for its Metrics tab). Runbook: `docs/ops.md`.
- `--cluster-secret-file <FILE>` (REQUIRED on the manager, PS and EN; exit 2 without it): the cluster secret every Peer/Admin connection proves (`autumn_rpc::peer_auth`, `docs/cluster_secret_design.md`). `--admin-token[-file]` were removed and are refused by name.
- Authz (opt-in): `--auth-signing-key-file <FILE>` enables data-plane authz (keys from `autumn-op gen-signing-key`). With a key, every keyed op needs a token (no protected-prefix list). `--auth-token-ttl-secs` / `--auth-clock-skew-secs` tune minted tokens.
- `--policy-fast-mode` sets short policy windows (1 bucket of 5 s, 5 s tick, 1 MiB / 4 MiB debt thresholds, 30 s cooldowns, 5 s sealed-empty sweep) for dev/test clusters; it is applied before the other flags, so an explicit flag still wins. Every other tunable: `autumn-manager-server --help` (`crates/params/src/manager.rs`).

### `autumn-extent-node` (`src/bin/extent_node.rs`)

**Default port**: 9101

```
autumn-extent-node --cluster-secret-file FILE --data DIR[,DIR2,...] [--port 9101] [--manager 127.0.0.1:9001] --advertise HOST:PORT
```

- `--data`: directory holding extent files (`extent-{id}.dat` + `extent-{id}.meta`); comma-separated or repeated for a multi-disk EN.
- **Direct I/O is on by default on Linux** (append bursts >= 1 MiB go O_DIRECT; off elsewhere): the default lives here in the binary, not in `ExtentNodeConfig` (off there). `--no-direct-io` turns it off — needed on a data dir that refuses O_DIRECT (tmpfs before Linux 6.6), which otherwise stops the EN at startup. There is no flag to turn it on: it is the Linux default, and elsewhere there is no O_DIRECT path. Covered by `tests/direct_io_default.rs`; design in `crates/stream/CLAUDE.md`.
- `--advertise HOST:PORT` is **REQUIRED whenever `--manager` is given** (`main()` bails otherwise) — a `--manager` run that self-registered nothing would sit at an empty location forever. HOST may be a name (resolved at startup, see below); PORT normally equals `--port` (a difference is accepted with a WARN, for a proxy/NAT). `--manager`-less offline/test runs are exempt.
- **Self-registration**: at startup (after cluster-id verification, before serving) the EN registers its live address + shard ports with the manager, keyed by its stable `node_uuid`. The manager updates the location IN PLACE, so a reshard or fresh pod IP is picked up on the next boot — the **EN, not `format`, is the sole source of location**. `handle_df` echoes the identity so `node_health_loop` self-heals drift.
- **Pinning**: each shard thread (the main thread when there is one shard)
  `sched_setaffinity`s to its `--cpuset` core before building its runtime, and a
  core outside the process's cgroup/cpuset stops the EN at startup. It used to go
  through compio's `thread_affinity`, which silently kept the launcher's mask
  (`crates/common/CLAUDE.md`); `tests/cpuset_pinning.rs` covers EN and PS. The
  runtime then registers the `--cpuset` for its io_uring worker threads
  (`confine_io_workers`), which would otherwise run on the whole NUMA node.
- **Readiness line**: `autumn-extent-node ready` is logged ONCE per process, after every shard has built its `ExtentNode` (disks opened, O_DIRECT check passed) and bound its listeners (`serve_with_control`'s `on_bound`; multi-shard collects one signal per shard over a channel). Launchers wait for this line, not a port: under UCX there is no TCP port to probe, and a shard-0 port says nothing about shards 1..N. Nothing logged before `ExtentNode::new` implies readiness (the per-listener "extent node listening" lines come after their bind) — a "listening" line that used to precede `ExtentNode::new` made `cluster.sh` report an EN up that then died on a data dir refusing O_DIRECT.
- **PS readiness is the manager's view, not a log line**: a PS's listener or heartbeat comes before its partitions replay their logs, so launchers poll `autumn-op info` until the PS line reads `ready` (`PsOverview::ready()`: every assigned partition open at its current epoch; `crates/manager/CLAUDE.md`, "PS liveness"). `cluster.sh` (`wait_ps_ready`, after start / bootstrap / namespace-create / `start-ps`) and `autumn-deploy` (`wait_ps_ready`, every PS) match `slots  ready` in the human output.
- **Static shard ports**: shard count = the `--cpuset` core count (the process's mask without one; `--cpu-start` was removed and exits 2); sibling shard *i* listens on `port + i * shard_stride` (`--shard-stride`, default 10). Control ports default to `port + 1000` (override `--control-port`). The control address registered with the manager (where its `df` health poll goes) is `advertise_host:` + `--control-port` when given, else advertise port + 1000 (`advertise_control_port`); registering port + 1000 regardless of the flag left a node started with an explicit control port unpolled, its disks marked offline while it ran. Test: `tests/en_control_port.rs`.
- **Requires pre-formatting**: each `--data` dir MUST be formatted by `autumn-op format` first — the EN refuses to start without the sentinel files (`cluster_id`, `disk_uuid`, `node_id`, `disk_id`, `node_uuid`). It cross-checks each dir's `cluster_id`, then fetches the manager's via `MSG_GET_CLUSTER_ID` and refuses on mismatch. `disk_id` comes from the sentinel; `--disk-id` and `--shards` are migration-error stubs (exit 2).

### `autumn-ps` (`src/bin/partition_server.rs`)

**Default port**: 9201

```
autumn-ps --cluster-secret-file FILE --psid <ID> --manager 127.0.0.1:9001 [--port 9201] [--advertise <ADDR>]
```

- `--psid`: **required**, unique partition-server ID across the cluster. The PS keeps no local files (its WAL is the log stream). `--advertise`: address announced to the manager (when listening on 0.0.0.0 but the manager needs a routable address); a name is resolved at startup (see below).
- Startup: connect to manager → `RegisterPs(ps_id, advertise_addr)` → `GetRegions()` for assigned partitions → `open_partition()` (replay from streams) each → serve `PartitionKv` gRPC.
- `--cpuset <SPEC>` confines the whole process, like `taskset` (`--cpu-start` was removed and exits 2): the main thread takes the mask before anything is spawned, every thread inherits it, and no thread is pinned to a core (pinning P-logs measured no gain, and lost under uneven load). The `--cpuset` length is the `slot_cap` the manager places by (`0` without one). A core outside the cgroup exits 2.

### `autumn-client` (`src/bin/autumn_client/`)

Data-plane CLI: KV ops + benchmarks. Directory bin (Cargo target `src/bin/autumn_client/main.rs`). All admin / observability subcommands live in the sibling binary `autumn-op`; `autumn-client op <anything>` and legacy admin spellings print a hint and exit non-zero.

```
autumn-client --manager 127.0.0.1:9001 <COMMAND>
```

| Command | Description |
|---------|-------------|
| `put <KEY> <FILE>` | Write key with value from file |
| `put-stream [--chunk-size N] <KEY> <FILE-or->>` | Client-side stripe-put for large values (4 MiB chunk default) |
| `get-stream [--chunk-size N] [--out FILE] <KEY>` | Chunked stream get |
| `get <KEY>` | Read value to stdout |
| `del <KEY>` | Delete key |
| `head <KEY>` | Show key metadata (length) |
| `ls [--prefix P] [--start S] [--limit N]` | List/scan keys |
| `perf-check [--threads N] [--size B] [--bulk N] [--baseline FILE] [--threshold T] [--update-baseline] [--partitions N] [--pipeline-depth K] [--group-commit-cap N] [--before-read CMD]` | Regression-gated bench: pure write phase then pure read phase vs a JSON baseline; fails if throughput < threshold. `--before-read CMD` runs `sh -c CMD` between the phases and fails the run unless it succeeds (`perf_check.sh` compacts the partitions with it; the client issues no admin RPC itself). `--size` accepts a byte suffix (`4k`/`8m`, same grammar as `gc --max-size`). `--bulk N` (>0) drives each round through one `put_many`/`get_many_into(N items)` — a live batch-size knob (replaces the removed `--batch-put`/`--batch-get`/`--put-many`). Each write thread's value lives in one registered pool buffer (`alloc_value_buf`), so a UCX put of 64 KiB or more goes out with its memh instead of a staged copy (`ucx am: staged_bytes=0`). |
| `perf-clean [--dry-run] [--parallel N]` | Delete everything the benchmarks wrote (the `bench` namespace: perf-check and ycsb keys, and whatever else a bench left there). Each bench partition's user range is paged with `range_until` (4096 keys; it never walks into the next partition, so a short page does not read another range's tombstones) and deleted with one `delete_many` per page, N ranges at a time (default 8); the next page starts after the last key. Data-plane only (no admin RPC). The space comes back when the partition's major compaction drops the tombstones: automatically once they are in SSTs (the PS's deletion rule counts SSTs, not the memtable), at once with `autumn-op compact`. `--dry-run` only counts |
| `ycsb [--threads 32] [--duration 30] [--size 1024] [--partitions N] [--pipeline-depth 16] [--read-ratio 0.5] [--key-dist zipfian\|uniform] [--records 100000] [--rmw] [--before-run CMD]` | YCSB-equivalent MIXED workload: LOAD then one mixed R/W run; keys partition-local per thread; our driver, not reference Java YCSB. `--before-run CMD` runs `sh -c CMD` between LOAD and the run, untimed, like perf-check's `--before-read` (compacting there reads one fixed key set from SSTs instead of the memtable) |

**Rule:** `autumn-client` MUST NOT call `mgr_call(MSG_*)` for admin / observability RPCs — that keeps data-plane CLI churn from dragging operator tooling along. Greppable invariant: `grep -rcE 'mgr_call\(MSG_' crates/server/src/bin/autumn_client/` must be 0. New op-data needs go through shared-library extraction or subprocess delegation, not direct manager calls.

**Key routing**: `resolve_key(key)` calls `GetRegions()`, binary-searches sorted partitions by `start_key`, returns `(part_id, ps_addr)`, connects lazily via `PartitionKvClient`.

### `autumn-dashboard` (`src/bin/autumn_dashboard/`)

Formal server binary with embedded HTML, built by `cargo build -p autumn-server`.
It remains a separate process: all cluster reads and writes invoke the sibling
`autumn-op` CLI, while policy evaluation and actuation stay in the manager.
No new dependency, wire format, or data-path work is added by this integration.

- `--manager`, `--transport`, `--port` (8799), `--listen` (0.0.0.0),
  `--autumn-op`, and required `--cluster-secret-file` (its path is forwarded to
  every autumn-op call). The secret authorizes the **upstream manager**, not HTTP
  callers. HTTP remains
  unauthenticated; do not expose it through an Ingress without adding auth.
- A page in the operator's browser cannot drive it (`guard.rs`, a layer over
  every route): the Host must be an IP literal, `localhost` or an
  `--allowed-hosts` name (DNS rebinding sends the attacker's name), and a POST
  must be `application/json` (a cross-site form needs no preflight only as
  `text/plain`, form or multipart) with an `Origin`, if any, equal to
  `http(s)://{Host}`. Refused: 403. Tests: `guard::tests`; `api_contract.py`
  posts a `text/plain` change with a foreign `Origin` and sends a foreign Host
  (red with the layer's check removed: the rebalance ran).
- Policy write bodies are typed; invalid booleans, integers, switch names and
  option-like policy names fail before spawning the CLI. A policy's `desc` is
  free text, so it is not screened: `Config::op_argv` puts `--` between this
  process's own global flags and the command, which is what keeps autumn-op
  from reading anything in the command as a global flag. It used to read
  plenty — autumn-op takes a global anywhere on the line (`crates/params`,
  `Positional::Anywhere`), so `--desc --manager=<theirs>` made the global
  `--manager` theirs, last-wins: an unauthenticated caller made a process
  holding the cluster secret authenticate to an address of their choosing.
  The secret does not cross the wire (`autumn_rpc::peer_auth` proves it with
  an HMAC over both nonces), so what they get is a proof over nonces they
  picked; turning that into an Admin session on the real cluster is the open
  `PEER_AUTH` channel-binding question, not something measured here.
  `--cluster-secret-file=` and `--credential-file=` went the same way, and the
  error echoed through the 502 says whether a path on this host exists and
  parses — never its contents. The dashboard and the `--autumn-op` binary must
  therefore be upgraded together: an older one reads `--` as its command and
  fails every call with usage (loud, and nothing runs). Tests:
  `a_description_cannot_set_a_global_flag_of_autumn_op` parses the composed
  argv with autumn-op's OWN global pass (red either way the marker is taken
  out: without it in `op_argv`, and without `--` in the parser, where it
  reports the manager as the attacker's). HTML event arguments
  encode both JS strings and HTML delimiters/entities.
- Each policy row offers Start (`{active:name}` → `auto-policy start`); the
  controller's Stop sends `{enabled:false}` (`deactivate`). Start's
  confirmation names the clicked policy and needs no status prefetch or prior
  selection. Running / Stopped are the Armed / Off modes.
- The page checks HTTP errors and `{ok:false}` before success feedback, marks
  failed policy status as unknown, and shares concurrent reads per URL. A stale
  partition detail response cannot replace the selected partition's drawer.
- Partition rows show the inclusive start and exclusive end on two lines, each
  cut in the middle to the column's width (fixed row height). Neighbouring keys
  share long prefixes and differ near the end, so a tail-only cut would make
  ranges look repeated; the middle cut keeps both ends. The row title and the detail
  drawer carry the full range.
- The first Policy panel is named Operational advisories. Hot/cold is an
  information-only diagnosis (never an action): the page decodes its compact
  reason into the affected PS, dimension, ratio, large/busy side, small/quiet
  side and the five-minute observation window.
- Capacity `amp` is raw filesystem capacity consumed divided by logical extent
  size (`distinct sealed_length + committed open length`). The same helper is
  used by `autumn-op df`; `physical_used` is displayed only as diagnostic
  extent-file length. A 4+1-only layout is about 1.25x and RF3 about 3x.
- Each CLI invocation uses a blocking worker plus stdout/stderr reader threads;
  its existing 30-second child deadline stays in place. This is control-plane
  overhead, outside client/PS/EN data traffic. Multiple browsers still incur
  separate requests.
- **Metrics tab.** The one thing it does without `autumn-op`: a poller task
  scrapes every PS's Prometheus `/metrics` itself, at the targets `autumn-op info
  --file-sd` lists (`autumn_role` = `ps`; re-read every 15 s, so a new PS shows up
  once its heartbeat carried its address). Scrapes run on
  blocking threads (plain `std::net`, 3 s timeout), all PSes per round, every
  `--metrics-interval-secs` (10). `metrics_store.rs` keeps
  `--metrics-retention-secs` (3600) in memory: counters as per-second rates (a
  counter that went down yields no point), gauges as read. Every series is a
  column of one shared round axis, one `f32` per round (4 bytes a point — a
  PS's ~40 series cost ~60 KB an hour), so series add up point for
  point and a query indexes instead of matching times. A round in which a PS of
  the scope failed its scrape is `null` in the scope's sums rather than a dip;
  a PS with no endpoint, or evicted, is not listed and not scraped. A PS's series are PS-wide. `GET
  /api/metrics?scope=cluster|ps&id=N` sums the scope (a `*_max` series takes the
  largest); no subprocess, so it costs the page nothing to poll. Per-partition
  history is not kept: the tab's "hottest partitions" table is the overview's
  current per-partition load (the manager's load reports), top 10 by iops. The page
  derives ratios and latency quantiles (interpolated in the histogram bucket)
  and draws SVG charts: lines, except latency p99, which is one column per
  round (a round with no requests has no p99 and would break a line). A
  restart starts an empty history — nothing is persisted, by design.
- Tests live alongside this binary: `tests/{render_check,tabs_smoke,policy_controls}.js`
  and `tests/api_contract.sh` (Python harness, real etcd/manager/EN/PS, allocated
  temporary data and ports, cleanup only of children it spawned). CI runs all.

### `autumn-op` (`src/bin/autumn_op/`)

Admin / observability CLI — the canonical interface to the manager control plane. Directory bin (Cargo target `src/bin/autumn_op/main.rs`). The Python ops tooling shells out to this binary for all RPC traffic, so the wire schema stays in exactly one place (`crates/rpc/src/manager_rpc.rs`).

```
autumn-op [--manager 127.0.0.1:9001] [--json] [--transport tcp|ucx] [--cluster-secret-file FILE] <COMMAND>
```

Global `--cluster-secret-file` (position-independent): autumn-op connects as an operator (Admin role), which every server refuses unless it proves the cluster secret, so every command that talks to a cluster needs it, read-only ones included. `gen-signing-key` / `gen-cluster-secret` never connect. `--admin-token[-file]` were removed and exit 2 by name. `--json` on every command (the `info` schema is top-level `nodes / extents / streams / partitions` arrays). Global `--wait [--timeout SECS]` (default 600) applies to the async op triggers below.

**Async ops.** The seven long-running ops — `split` / `merge` / `rebalance` / `compact` / `gc` / `forcegc` / `force-ec-convert` — are **submitted through the leader's op-ledger** and return an `op_id` immediately (non-blocking). Query with `ops status <OP_ID>` or `ops list [--active] [--kind K] [--limit N]`; each op's state (pending/running/succeeded/failed/unknown) + the **failure reason** is retained (compact/gc/forcegc outcomes ride back on the PS load heartbeat). Pass global `--wait` to block until terminal and exit on the real outcome (non-zero on failure) — scripts and `namespace-create` that need the blocking error use it. A leader change answers an old id `unknown` (terminal history is in `audit-log`).

| Category | Commands |
|----------|----------|
| Read / observability | `status` (fleet vs expected members, `--json`), `list-nodes` (incl. `FULL`: disks the node reports out of space), `df`, `extent-health [--node N] [--all]`, `list-ec-markers`, `recovery-stats`, `audit-log [--op N --node N --since/--until --limit L]`, `info [--part PID] [--detail]`, `info --file-sd` (every live PS / EN `/metrics` endpoint as Prometheus `file_sd` JSON, labelled `autumn_role` and `ps_id` / `node_id`), `policy-candidates` |
| Node lifecycle | `fence-node <id> --reason ... --by ... [--force]`, `maintenance <id> --reason ... --by ... [--expire TS]`, `unfence <id> --by ...`, `remove <id> --by ...`, `ps-remove <ps_id> --by ...` (drop a stopped, evicted PS from the expected fleet; refused while it is registered), `wal-drop-record [PART] [--extent E --offset O --by ... [--len N --yes | --cancel]]` (list the log records partitions reported unreadable; show one; give it up at the length shown; or withdraw that) |
| Cluster / partition admin | `bootstrap [--replication 3+0] [--log-ec K+M] [--row-ec K+M]`, `set-stream-ec --stream <ID> --ec K+M`, `force-ec-convert --extent <EXTID>`, `split <PARTID> [--namespace <NS[/SUB]> [--at S \| --at-hex H]] [--at-raw-hex H]`, `merge <SURVIVOR> <VICTIM> [--force]`, `rebalance`, `compact <PARTID>`, `gc [--ratio R --max-size B --stream-debt B --empty-only] <PARTID>`, `forcegc <PARTID> <EXTID>...`, `format <DIR>...` |
| Auth / namespaces | `gen-cluster-secret`, `gen-signing-key [--kid K]`, `principal-create --principal P --grant P...`, `principal-delete --principal P`, `principal-list`, `mint-token [--principal P] (--credential HEX \| --credential-file F)` (the file, a global flag before or after the subcommand, is read once in a form that names its principal — what `principal-create` prints, or `<principal>\n<hex>`; that principal fills or must match `--principal`), `namespace-create --name N [--parts N]`, `namespace-delete --name N`, `namespace-list` |
| Auto-policy controller | `auto-policy status`, `auto-policy start <NAME>` (select and run; `activate` / `--arm` were removed with the observe mode and are refused), `auto-policy deactivate`, `auto-policy upsert <NAME> --switches split,gc,… [--interval N --cooldown N --max N --desc "…"]` (create/replace a custom policy), `auto-policy delete <NAME>`. Leader-routed |
| Async op-ledger | `ops status <OP_ID>` (one op, `unknown` if this leader doesn't know it), `ops list [--active] [--kind split\|merge\|rebalance\|compact\|gc\|forcegc\|ec\|recovery] [--limit N]`. The seven op triggers above submit here + print an `op_id`; global `--wait` blocks to terminal. **`recovery` is auto-dispatched** (never submitted — submit refuses it): it appears on its own and, while still `running`, carries the last failure as `ERROR[code]: reason` — including the executing node's own reason, which arrives on the `df` heartbeat rather than waiting for the next re-dispatch. Leader-routed |

**Extent sharing (`info`).** Both extent views name the partitions holding a
reference (`shared by parts [13, 19]`, JSON `shared_by_parts`), not just how
many there are — `extent_sharers()` maps extent → holders by walking the
regions in partition-id order, so each list is ascending BY CONSTRUCTION (no
second sort step to forget) and does not shuffle between runs. A CoW split is
what creates sharing, and the file is unlinked only at `refs == 0`, so the
identities are the actionable half: one holder releasing returns no space until
the others do. For a LOG extent it also explains a number operators misread —
each holder counts the extent's dead bytes in its OWN `gc_debt`, so summed
per-partition debt over-states physical bytes. That over-count is deliberate
(de-duplicating it strands the extent below `refs == 0` forever); the fix is
what the view SAYS. `df` is unaffected — it walks extents, not partitions.

COST, because the guard is easy to misread as free: the unscoped view gets the
mapping from data it already fetched. `run_partition_info` does not have other
partitions' stream membership, so it spends a second `MSG_STREAM_INFO` naming
all `3N` streams — whose response clones every membered extent in the cluster,
the full-cluster pull that view otherwise avoids. It is guarded on some extent
in THIS partition reporting `refs > 1`, and it is one pull per drawer open
rather than per refresh, but `refs > 1` is common on a split-grown cluster, so
budget for it rather than assuming the guard rarely fires. Cheap would require
a manager-side reverse lookup, i.e. a wire change. A failed lookup degrades to
`refs` alone rather than failing the panel.

**Open extent lengths (`info --full`, `info --part`).** The manager only knows a
sealed extent's length, so both views probe the first replica with
`MSG_PROBE_EXTENT` (`probe_extent_len`), through an ADMIN-role `ConnPool`. Not
through the SDK: its PS connections declare `Service::PartitionServer` and an
extent node refuses that hello, and its own EN connections are client-role,
which may only read. A shard refuses another shard's extent, so the probe is
routed to the owner (`shard_addr_for_extent` with the node's `shard_ports`).
A failed or `NOT_FOUND` probe keeps the manager's value, so a probe that can
never succeed looks exactly like an empty open extent.

`format` is IDENTITY-ONLY: no location flags — it stamps the sentinels and registers an EMPTY location; the EN self-registers its real location. `register-node` is a migration stub that hints and exits 1 before connecting.

**CLI conventions (canonical + accepted aliases).** Every binary's flags are declared in `crates/params` (`params!`) and read by `autumn_params::parse_or_exit`; there is no clap. `autumn-op`'s global flags stand anywhere on the line (`Positional::Anywhere`), `autumn-client`'s and `autumnfs`'s before the command (`Positional::Stop`); the command and its own flags are hand-parsed (`autumn_op/args.rs`, `autumn_client/args.rs`, `autumnfs.rs`). Canonical subcommands are kebab-case; the old snake_case / no-separator spellings stay as accepted aliases (`policy-candidates`←`policy_candidates`/`policy`, `auto-policy`←`auto_policy`, `put-stream`←`putstream`, `get-stream`←`getstream`). Canonical flag names per concept, with the older spelling kept as an alias: `--namespace` (←`--scope`, client KV scope). `split --namespace` takes a scope (`kvc` or `kvc/acme`; each segment `[a-z0-9._-]+`). `namespace-create` takes one rule flag, `--parts N` (N partitions; `RuleFlags` / `presplit_rule`), and the first segment picks how they are cut (`fs`: over its 24 stripe lanes, N divides 24, plus its metadata region `[0x06]` in N hash runs, so 2N partitions; `kvc`: at `kvc/<hex>`, N ≤ 16; others: uniform hex); no `--parts` or `--parts 1` is one partition, which only an auto-policy allowed to split (`aggressive`, not the default `balanced`) splits later — fs and kvc then still record their lane / bucket grid (`FsLanes{24,1}` / `Kvc{1}` cut nothing) so that split snaps to it; `namespace-create` cuts right after registering, and it is the only presplit: `autumn-op presplit` was removed and exits 2 with that hint, because re-cutting a namespace that holds data made CoW children that each re-read every shared log extent in GC (one 314 GB fs partition cut seven ways kept GC busy for hours; `param_flags`). The benches bind the namespace `bench` itself, not a sub-scope, so `namespace-create --name bench --parts N` cuts where their keys are. `namespace-create` also cuts at the namespace's head `{ns}/` first and records it (`presplit_plan`), so every namespace starts its own partition and merge never joins two; Namespaces created before head cuts keep their layout, by design. A failed cut leaves the namespace registered and empty: delete and create it again. No tail cut at `{ns}0`: it would leave an always-empty gap partition between neighbours. A split child shares its parent's SSTs and is refused further splits while any reaches outside its range (has_overlap); the policy compacts only partitions it wants to split or merge, so a cut refused with `PreconditionFailed` is retried once after `compact_and_wait` (op-ledger major compaction, like the policy's unblocking compaction). A split is not idempotent: `split_at` is not sent again once it may have landed and waits the full `--rpc-timeout-ms` (a send with no answer is `OutcomeUnknown`), and a cut that failed — unknown, or refused by the PS after its own commit retry lost a reply — counts as made when the layout then starts a partition at the point, checked before the compact-and-retry and before a skip; an unknown one still not a boundary is reported as such (check `autumn-op info`). Any point still not cut fails the command (after recording the points and printing the outcome). Points are cut highest first for speed: a new namespace's partition holds only the previous namespace's data, below every point, so each cut after the first lands in the already-open left partition with no compaction and no wait for a right child's region sync (the first may still need one compaction, when the partition is a right child still sharing SSTs from below) (fs `--parts` + kvc 16 + mem 4 in ~1–3.5 s vs 7–30 s ascending). fs's stripe geometry is written only after every cut landed, so a namespace-create that stopped short leaves the namespace empty (delete and create it again); a failed write fails the command. Regression: `op_bootstrap_e2e` (fs, kvc and mem with `--parts 4/16/4`; red without the compact-and-retry: mem 0/4). Byte-size flags accept an optional binary suffix (`4k`/`8m`/`1gib`) across both binaries (`gc --max-size`/`--stream-debt`, `perf-check`/`ycsb --size`). Three `autumn-client` subcommands are INTERNAL zero-copy verification paths, deliberately omitted from `usage()`: `put-bulk`, `direct-get`, `bulk-get` (they mirror `put`/`get` through the ZC codepaths). NOT YET unified (follow-ups): the verb-noun vs noun-verb split (`list-nodes`/`fence-node` vs `namespace-create`), and `split`'s three targeting flags (`--at`/`--at-hex`/`--at-raw-hex`).

### `autumn-s3` (`src/bin/autumn_s3/`)

Unauthenticated S3 endpoint over the `fs/` tree, in its own process. It began
read-only, so inference engines with no loader plugin seam (e.g. SGLang)
could stream weights through their built-in `--load-format runai_streamer`; it
now also writes, so a stock S3 client (LanceDB's `object_store`) can create and
update data on autumn. Serves `ListObjectsV2`, `HeadBucket`, ranged/whole and
conditional `GetObject`/`HeadObject`, `PutObject` (`If-None-Match: *`,
`If-Match`), `CopyObject`, `DeleteObject` (`If-Match`), `DeleteObjects`, and
Create/UploadPart/Complete/AbortMultipartUpload. Everything else answers a
parseable S3 `NotImplemented` (UploadPartCopy, ListParts, ListMultipartUploads,
versioning, ACLs). Object metadata (`Content-Type`, `x-amz-meta-*`) is not
stored. Requests are served whatever their `Authorization` header says,
including none. A request other than GET / HEAD that carries `Origin` is
refused `AccessDenied` (403): a browser adds it to a cross-site form post,
which needs no preflight, and no S3 client sends it. Reads stay open, and not
only to whoever reaches the port: a page whose name resolves to the gateway
(DNS rebinding) is same-origin with it and reads every object through the
operator's browser. No Host check by decision (user 2026-12-07): the gateway
is for the internal network
(`s3_gateway_http::a_change_sent_by_another_site_s_page_is_refused`, red
without it: the form post deleted the object).

- **Writes are `autumn-fs`, not a second implementation** (`write.rs`). A PUT
  or Copy is a `publish::NewFile` published with one fenced compare-and-write
  on its dirent, so `If-None-Match: *` and `If-Match` are decided by the
  partition server; multipart is `autumn_fs::multipart` (Complete touches no
  part body). An object written here is a file to the mount and to
  `autumn.Fs`, and vice versa. The ETag is inode + content generation
  (`publish::etag`), so it changes on a same-size same-second rewrite and an
  `If-Match` names exactly one version; a tag this gateway did not issue names
  no version (412, or 404 when there is no object).
- **The worker's state lock is held only for metadata steps; bytes never
  move under it.** Begin, the inode put, publish, a GET's pin and the write
  and listing lookups take it. A request body streams into its data object through the client alone
  (`NewFile::start_object` + `write_streamed`, then `flush_streamed` for the
  tail before the lock is taken; UploadPart needs the lock only for its
  begin). Deleting data is handed to the reclaimer thread (below): a DELETE,
  an overwrite, an Abort and a Complete's leftovers write their durable intent
  (a tombstone, the terminal upload state) under the lock and return. A
  cancelled request's own unpublished objects are deleted through the client.
  Measured with `--workers 1` on a local 3-EN cluster: a 1000 MiB DELETE
  answers in 4 ms and a 200-part Abort in 3 ms, and a small HEAD on the same
  worker stays under 3 ms meanwhile (idle 1 ms). With the deletes under the
  lock that HEAD waited out the whole delete, 30 ms and 58 ms, and it grows
  with the object. A body of declared length at most the inline
  threshold is written under the lock (no I/O: it is buffered into the
  inode).
- **PUT throughput.** A body's 8 MiB units go out as each fills, up to 8 in
  flight, while the rest arrives. The object's record goes out in the
  background, at most 64 MiB ahead of what was written; the declared length
  (`Content-Length`, or `x-amz-decoded-content-length` for aws-chunked) can
  only cap it, never enlarge it, because nothing here verifies a request and
  reclaiming walks every key the record allows (`ObjectStream`,
  `crates/fs/CLAUDE.md`). A single stream is
  therefore bounded by receiving the body plus writing its LAST unit. Local
  3-EN A/B, alternating binaries: 16 MiB 228 -> 259 MiB/s, 128 MiB 256 -> 408.
  Concurrent PUTs are bounded by the partitions the lanes live on, not by the
  gateway: 8 x 16 MiB is 291 MiB/s with `fs/` in one partition and 433 with
  `namespace-create --name fs --parts 4`, same binary — so on a slow
  cluster check `autumn-op info` for the `fs/` lane partitions first.
  `RUST_LOG=autumn_s3::write=debug` logs a `PUT breakdown` line per PUT
  (begin, body, flush, lock, finish, publish in ms); the metadata steps total
  under 1 ms of a 16 MiB PUT.
- **Nothing unfinished outlives its request.** An unpublished file and an
  unfinished part sit in a guard whose `Drop` undoes them, which also covers a
  client disconnect dropping the request future mid-await. Without it the
  pending record would stay under the worker's session, which is alive, so no
  recovery would ever look at it.
- **A GET pins what it streams** (`objects::open_for_get`; an inline object
  is not streamed and is not pinned, see the lock bullet below). It takes a STABLE
  lease whose grant CARRIES the inode (`lease::acquire_with_value`: the
  partition reads the key after installing the grant, which is the order a
  read after the pin has), so the headers and every byte are one
  version, and no other client can write it in place or reclaim its data
  until the body is done or the client goes away. A delete or overwrite still
  succeeds at once — only the data waits (verified: a 40 MiB GET survives a
  delete and a replace mid-body, 4/4; with the lease released right
  after the pin it broke at 17.5 MB). The pin lives in `held_leases`
  (`reader_refs` counts this worker's requests), which gives it three things:
  the shared heartbeat renews it; `remove_unreachable_inode` on the SAME worker
  defers to `unlinked_open` instead of reclaiming under it, which matters
  because a client's own EXCLUSIVE is never stopped by its own pin; and the
  release reclaims those deferred inodes. The last request's release waits
  2 s (`--pin-linger-ms`) so the sequential ranged GETs of the streamer and of Lance
  scans share one manager acquire; a mount writer is refused EBUSY during that
  linger. A writer holding the file makes the GET a 503 `SlowDown`, which SDKs
  retry; a mount writing an inline object does not, and the GET returns what
  the inode holds. A pin the heartbeat finds gone ends the body with an error rather than
  risk a changed file.
- **The grant is where a fresh pin's inode comes from** (`Taken::Granted`). A
  GET that TAKES a pin reads the inode once, for its inline check, and the
  grant answers the rest (neither a CopyObject source nor a GET that takes a
  revoked idle slot over makes that check, so those read it not at all); one that SHARES this
  worker's slot took no grant and reads it under the pin, also once (it
  skipped the inline check). So the two cost the same, and a GET that takes a
  pin costs one metadata round trip fewer than it did. The partition finding
  no inode gives back everything this client holds on the name
  (`LEASE_NOT_FOUND`), so nothing is pinned and nothing is unpinned, and the
  walk is redone — the same 404 as before, by a different route. Its read
  after the grant can fail with the GRANT STANDING (`LEASE_UNAVAILABLE`), and
  any other error leaves it unknown whether one stands, so EVERY error gives
  the name back rather than leave it to its TTL. Through a revoked slot and
  the ordinary `release_if_idle`, not a send of its own: a release names the
  client and the NAME, so one sent outside the state lock could land after the
  next GET's fresh grant and drop it, and that GET's body would then be cut
  short by its own pin check. The release waits for the lock in a task, so the
  failed request returns at once, though the worker still spends that
  release's budget under the lock -- what serializing it costs. The heartbeat
  is not what gives such a slot back: it skips revoked slots. Counted on the
  partition's served reads (`autumn_ps_get_duration_seconds_count`): a 64 KiB
  object's GET is 4 reads (its name, its inode, two of its body) whether it
  takes a pin or shares one, and taking one was 5. The test takes the fresh
  pin on a NAME NEVER READ BEFORE and the shared one on the object just read,
  with the linger set to ten minutes: a pair made by waiting a linger out, or
  read across a 2 s linger that lapses under a loaded suite, is two fresh pins
  instead (4 == 4 with the change, 5 == 5 without), and the equality then
  holds on either build
  (`s3_gateway_http::a_get_that_takes_a_pin_reads_the_inode_with_its_grant`,
  red as 5 against 4 with the grant's value dropped). Measured release on the
  3-EN cluster (warp, 8 workers, 20 s, alternating binaries): with
  `--pin-linger-ms 0`, so every GET takes a fresh pin, 64 KiB c32 goes
  35.7-37.2K -> 39.9-43.5K obj/s: the two ranges are DISJOINT, +14% between
  their middles and +7% between the closest pair. 1 MiB and 16 MiB show no
  signal (10.5-10.8 vs 10.4-11.4K; 434-499 either way). At the DEFAULT linger,
  where warp's repeated GETs of 2000 objects share pins, 64 KiB is equal
  (42.3K vs 43.1K) — the gain is only where a pin is TAKEN, which is what
  attributes it to the grant rather than to anything else in the build.
- **The pin is PROVED at the partition before the body's last chunk**
  (`Pin::held_throughout`, one `heartbeat_one` per pinned GET). The slot in
  `held_leases` is not proof: `pin_locked` SHARES one without asking the
  partition anything, and `Pin::alive` reads only that slot, which lags the
  partition by up to `--lease-heartbeat-secs` (5 s). So a GET arriving after
  the partition forgot the lease — it reopened, or the TTL lapsed unrenewed —
  used to stream under a pin that protects nothing while the reclaimer was
  granted EXCLUSIVE and deleted the data; and for a PLAIN file (one the mount
  or `autumn.Fs` wrote, which is what a weight or checkpoint read back through
  S3 is) a deleted extent reads back as a sparse hole, so the body ran to its
  full `Content-Length` and the client got a 200 whose every byte was a hole.
  Reproduced and ablated twice. With ONE chunk the whole body is withheld:
  1 MiB declared, 1 MiB arrived, none of it the file
  (`a_get_does_not_serve_zeros_for_data_reclaimed_under_its_pin`). And with
  earlier chunks ALREADY ON THE WIRE, which is what that one cannot reach:
  64 MiB declared, the body cut short of it, and the gateway's own
  `could not prove its pin` line asserted — a body ends short for half a
  dozen other reasons, so without that line the test says only that
  something cut it. Ablated, all 64 MiB arrive with a 48 MiB tail of holes
  and a 200 (`a_get_cut_mid_body_never_completes_one_that_carries_holes`).
  How much of the cut body reaches the client is not a property of the fix
  (hyper aborts the connection and the queued chunks can go with it), so no
  number is recorded for it. What the proof gives is therefore not "no holes
  on the wire" — the chunks read after the data went are already sent — but
  "no COMPLETED body carries one".
  Blocking the worker's read-ahead is what makes that test possible, and it
  is the SOCKETS that have to be blocked, not the gateway: the send queue
  grows to `net.ipv4.tcp_wmem`'s max and the client's window to twice its
  `SO_RCVBUF`, so the object has to be bigger than
  `tcp_wmem_max + 2*SO_RCVBUF + CHUNK` (40 MiB here, which is why the test is
  64 MiB and asserts that inequality against the live sysctl). The reply
  budget is only the ceiling above that (40% of `--ucx-regpool-cap-bytes`,
  halved per worker, about 400 chunks). An `SO_RCVBUF` set AFTER the connect
  does not work — the window is already advertised and `SOCK_RCVBUF_LOCK` is
  what turns `tcp_moderate_rcvbuf` off — and a small
  `--ucx-regpool-cap-bytes` makes a large read FAIL rather than wait.
  An object this gateway wrote is segmented, and a segmented file's chunks are
  `strict` (`read::fill_region`), so those always failed loudly instead.
  Held NOW means held CONTINUOUSLY since the grant — a forgotten reader lease
  never comes back on its own, and no slot of a pinned inode is taken out from
  under a live pin (below) — so one answer covers every chunk already sent,
  which is why it is asked once, at the end, for one round trip whatever the
  object's size. The version is NOT compared: a REPLACE or another reader
  moves the name's version with the pin held, and surviving an overwrite is
  the point of the pin. An unprovable pin ends the body short of its declared
  length rather than completing it, and CopyObject proves its source the same
  way before `finish_and_publish` — a copy writes those bytes down durably
  under a fresh ETag, with nothing left to fail afterwards. Inline objects
  take no pin and pay nothing; a pinned object gains one round trip to the
  partition holding its inode, whatever its size. Measured on the path that
  pays it most — 200 sequential 64 KiB ranged GETs of one pinned object, one
  worker, loopback, DEBUG build, alternating builds: 1.49-1.50 ms each
  without the confirm, 1.75-1.86 with, so about +0.28 ms or +19%. A DEBUG
  build overstates that by an order of magnitude: release, on the 3-EN
  cluster through warp (8 workers, alternating binaries, 2 rounds each),
  64 KiB GETs cost 3534 -> 3191 obj/s at 1 concurrent (+30 us an object,
  -9.7%) and 44.2K -> 38.6K at 32 (-12.7%); 1 MiB -3.1%; 16 MiB within a
  spread that says nothing. What the confirm costs is therefore one
  metadata round trip where a GET already makes three.
  Residual: the partition answers whether this client holds the NAME, not the
  mode, so a worker that holds a writer slot of its own on the inode (its own
  overwrite's REPLACE, restored by a reopen that forgot the reader) reads as
  held. A writer slot refuses another client's WRITE and EXCLUSIVE just as
  STABLE does, so it protects the body for as long as it is held; what it
  cannot rule out is a slot taken AFTER the damage. A mode-specific answer is
  a wire change and was not made for it.
- **A revoked STABLE slot is kept, not removed** (`lease_tasks::lease_not_held`,
  `drop_after_lost_poll`, as a WRITE slot already was). A slot removed with
  readers still on it is taken again by the next GET, and the bodies streaming
  under the old one cannot tell that slot from their own — across a gap in
  which a writer or the reclaimer could have been granted the file. Kept and
  revoked, it fails `Pin::alive`, is refused to a new GET (503 `SlowDown`) and
  goes out on the last reader's release, which is also what hands over a file
  unlinked meanwhile. A slot with NO reader left is removed as before, so an
  inode parked in `unlinked_open` during the linger still waits for a sweep. That release skips the linger (it is shared with nobody,
  so lingering would only answer 503 longer), and a confirm answered a
  definitive "not held" revokes the slot itself rather than leaving the next
  GETs to pile onto it until the heartbeat notices.
- **An overwrite keeps the pin on the inode it RETIRES.** A release names a
  client and a NAME, not a mode (`registry::release` empties every holder map
  for the client), so `publish::retire`'s release of its REPLACE on the
  replaced inode took the GET's STABLE on it with it — on the very worker
  streaming that inode, and an overwrite is the one thing a GET is meant to
  survive. `retire` now keeps the lease when the drop left the inode with no
  name AND this session pins it: only the reclaimer wants such an inode, and
  the pin refuses the reclaimer anyway, so the kept REPLACE costs almost
  nothing (a publisher that read the old dirent before the swap and asks for
  REPLACE after it now gets 409 where it used to lose the CAS and retry) and
  `release_if_idle` gives up both. Everywhere else `release_lease` still
  releases — a swap that did NOT land (a stale `If-Match`, a lost CAS, an
  unknown outcome) leaves the name on `o`, where another client's overwrite
  is refused by a REPLACE and never was by a pin — and revokes the slot, so
  no pin and no later ranged GET stands on a lease this worker just gave up.
  In-flight GETs of such an inode on this worker are cut short; the release
  is what costs them that, not the revoke, which only makes them fail at
  their next chunk instead of at their last. A revoked slot with no reader
  left is taken over by the next GET (`pin_locked`) rather than answering 503
  until the linger fires.
  Tests: `an_overwrite_keeps_the_pin_a_get_of_the_replaced_inode_holds` and
  `a_swap_that_did_not_land_gives_the_replace_back`, each red with the other
  side's rule in its place. Both stand on a lingering slot rather than a body
  in flight, so neither exercises `held_throughout` itself; the two GET tests
  above do. What the first pins is that the release was SKIPPED (red without
  it: the retired inode is granted to another client outright), which with an
  all-or-nothing release is the same as the pin surviving.
- **Conditional reads** follow RFC 9110 order (If-Match, else
  If-Unmodified-Since; If-None-Match, else If-Modified-Since), which is what S3
  does; `Last-Modified` is an IMF-fixdate (it was ISO 8601, which is not an
  HTTP date).
- **Bodies**: `aws-chunked` (current AWS SDKs' default, to carry a trailing
  checksum) is decoded without copying; chunk signatures and trailing
  checksums are not verified, like SigV4. `Content-MD5` is checked only when
  sent, so an ordinary PUT pays no single-core MD5 over its bytes.
- **Symbolic links** (a HuggingFace cache made on a mount) are followed: GET and
  HEAD read the file a key's link leads to, and a listing shows a link to a file
  as an object with that file's size and ETag; a dangling or looping link, or one
  to a directory, is not listed (a looping one is a 404, never a 500), so a page
  can hold fewer than `max-keys` entries. A listing whose prefix passes through a
  directory link lists the target's entries under the link's name, while the
  parent's listing leaves the link out. PUT and DELETE of a link's key act on
  the link, so an `If-Match` with the ETag a GET reported (the target's) fails
  412. `crates/fs/CLAUDE.md`, "Symbolic links".
- **Keys** map to paths: parent directories are created on write; a key
  ending in `/` is a directory (an empty PUT of it creates the directory);
  empty, `.` and `..` components are `InvalidArgument`. Deleting an object
  leaves its directories (there is no multi-key transaction between removing
  a directory and a concurrent create under it), so an emptied directory still
  lists as a common prefix.
- **The reclaimer thread** (`reclaim_worker`) has its own `FsState` and its
  own client identity, and does two things. It takes what the workers hand it
  over a channel (`FsState::reclaim_later`: files left unreachable, terminal
  uploads) and reclaims it at once. Every `--sweep-interval-secs` (default 30;
  0 turns off only the periodic sweeps) it takes over, fences and finishes or
  undoes dead publishing sessions (each record a name decides under its
  directory's EXCLUSIVE, asked for once: a directory another client is
  changing leaves that record to a later sweep), and reclaims terminal multipart uploads,
  unlinked files and segment garbage. A separate identity is the point: a
  worker's own GET pin would not stop its own EXCLUSIVE, but it does stop the
  reclaimer's. For the same reason a worker hands a file over only after
  releasing its own REPLACE on it, and a file deleted while this worker streams
  it is handed over when the pin is released (~2 s after the GET, measured).
  The GET's path walk is outside the lock, so a delete on the same worker can
  also land between the walk and the pin, as one on another worker can: the
  reclaimer then either finds the pin and leaves the tombstone to the sweep,
  or reclaims first and the GET sees no object.
  A hand-off lost to a crash is found again by the sweeps, because the worker
  made it durable first. All idempotent, safe in several gateways at once.
  Every worker also runs the lease heartbeat. Without it the publishing
  session lapses after 30 s, and a sweeper would then recover it and fence out
  its writes. Verified by `kill -9` of the gateway mid-PUT and mid-UploadPart
  with 29 data keys already written: after a restart the sweeper reclaimed
  every one of them and the pending records, and the upload stayed usable.
- **A Complete retried after it succeeded** (the SDK lost the reply) gets the
  same 200 and ETag, as from S3, for an hour after the upload finished. The
  answer holds even if the object has since been replaced or deleted
  (`multipart::complete` keeps it in `[0x04]mpc/`, see `crates/fs/CLAUDE.md`).
  The key is checked inside `complete`, so another key with the same upload id
  is `NoSuchUpload`.
- **Any gateway thread stopping ends the process** (`spawn_role`). A worker
  returns only on error, and the reclaimer returns only when every worker is
  gone. A dead reclaimer in a live process would go on deleting names while
  nothing reclaimed their bytes.
- **Known limits.** DeleteObjects deletes its keys one at a time (each is
  metadata only). What a hand-off cannot reclaim yet waits for a periodic
  sweep: a file another worker, gateway or mount still holds; an aborted or
  completed upload with a part still in flight. A file parked for a pin the
  heartbeat found lost is no longer one of them — that slot is kept, revoked,
  so its last release still runs the hand-off. With `--sweep-interval-secs 0` this gateway never
  reclaims those; only another gateway that runs sweeps does. A publish whose outcome is unknown is settled only when the worker's
  session is recovered, i.e. after a gateway restart; until then a retry of that
  Complete on the same worker is `ConditionalRequestConflict`.
- SDK check: `scripts/s3_write_check.py` (boto3; every API above, the error
  codes the SDK parses, a racing-creators round that must leave exactly one
  winner — ablated by ignoring `If-None-Match`, which made all eight win). See
  `docs/ops.md`.

- **Listing (`listing.rs`) walks in S3 key order and resumes at the token.**
  Keys are raw-byte ordered and a directory `d` owns every `d/...` key, while
  dirents are stored in NAME order; they disagree about names that extend `d`
  with a byte below `/` (`d.txt` sorts before `d/`), so the walk holds a
  directory back until the scan passes `d/`. A page starts from its
  continuation token and skips subtrees that sort before it. Inside a
  directory the scan starts at the token's own name, and the only earlier
  names that can still sort after the token — directories named by a proper
  prefix of it followed by a byte below `/` (`part` for `part-00500`) — are
  fetched by name in one batched lookup. Starting the scan at that stem
  instead made page k of a `part-NNNNN` directory scan about k pages. So a page
  costs about a page of entries plus one scan and one lookup per token path
  level. An earlier version walked the whole subtree on every page and then
  sorted, and capped the walk at 100k entries, first silently truncating and
  then failing with a retryable 500; neither remains. Objects and common
  prefixes count together toward `max-keys`; the token is the last key on the
  page. Scans resume from the last name SCANNED, so entries deleted between a
  scan and its value fetch cannot end a directory early. Names that are not
  UTF-8 are left out: they cannot be S3 keys, and a lossy token would stop
  comparing with its own name and repeat a page forever. Stats for a page are
  one batched get of the listed inodes.

```
autumn-s3 --manager <host:port> [--listen 0.0.0.0] [--port 9000] [--workers N]
          [--host <daemon-identity>] [--credential-file <path>]
          [--direct-read true|false] [--sweep-interval-secs 30]
```

- Reads go through `autumn-fs` — the same crate the fuse mount and the PyO3
  `autumn.Fs` binding use — so lane striping, EN-direct reads and authz apply
  unchanged. An adapter over the partition layer, not a second data plane.
- At start, before any worker serves, `meta::ensure_root` checks the fs schema
  stamp (stamps a fresh tree) like every other fs client; another version
  exits non-zero (`s3_gateway_http::the_gateway_refuses_a_tree_of_another_schema`).
  So start needs `fs/` created and a PS answering, as a fuse mount does (a k8s
  gateway pod restarts until `namespace-create` has run).
- Tunables come from `crates/params/src/s3.rs` plus the shared `fs` and `client`
  sets (`autumn-s3 --help`): `--workers`, `--sweep-interval-secs`, `--pin-linger-ms`.
- `--workers` (default 0 = `min(cores, 8)`) accept threads, each with its own compio
  runtime, its own `FsState` and an SO_REUSEPORT listener on the same port. One
  thread caps an AWS-CRT client at ~40% of the read path; the knee is at 4.
- **Accepted sockets get TCP_NODELAY** (`NoDelay`, around the listener;
  `cyper_axum::serve` sets nothing). Without it a small response waited for the
  client's delayed ACK: 4 KiB GETs at 8 concurrent ran 44 ms each, 175 obj/s;
  with it 0.4 ms, 13 000 obj/s (warp, loopback).
- **A worker's `FsState` lock is FIFO** (`objects::FsLock`, tokio's runtime-free
  mutex). `futures::lock::Mutex` is not: on the worker's one thread the waiter
  it wakes runs only after requests arriving meanwhile took the lock again, so
  under 64 concurrent 1 MiB PUTs some waited the whole run (p99 8.5 s, max
  40 s). FIFO: p99 0.3 s, max 0.45 s, throughput 10% lower. That lock is now
  the visible limit of a PUT: half its median time is the wait for it.
- **HEAD and the GET lookups take no lock** (`objects::Shared.client`,
  `dir::resolve_follow_with`): the path walk and the inode get need only the
  client. An object whose whole content is inline in its inode (1 to 4096
  bytes; an empty object has no inline data and is pinned) is answered from
  that one get, with no pin: one get is one version and there is no data to
  reclaim under it. Only a larger object takes the lock, to pin, and reads the
  inode once more for the inline check — skipped when this worker already
  pins it (a streamer's ranged GETs of one file), where the read under the
  pin pays instead (the grant bullet above). With every lookup and the pin
  under the lock a worker served one GET at
  a time: 4 KiB GETs (warp, 8 workers, RF 2) were 14.5K / 15.9K / 15.8K obj/s
  at 8 / 32 / 64 concurrent, now 22.8K / 28.7K / 28.6K. The limit is now the
  partition holding the `fs/` metadata (90% of a core while all of it sat in
  one partition): a GET is three gets there (bucket dirent, key
  dirent, inode). Schema v5 spreads metadata over `--parts N` partitions
  (`crates/fs/CLAUDE.md`): 4 KiB GET 79K obj/s with 8 (c 64).
- **A GET's body chunks are the receive buffers** (`objects::run_read` →
  `read::execute_bytes`): chunks end on 8 MiB boundaries of the object (a
  Range's first chunk is cut short to the next one), so each is one extent of
  a striped object, read into a client pool buffer that becomes the response's
  `Bytes`, from an extent node when the PS answers with a position, else the
  PS's own reply. A segmented object's chunk is one extent only when its data
  object's units line up with the object's (parts that are multiples of
  8 MiB); otherwise it takes the copying path. Profiled before (16 MiB GET, c 32, 8 workers at 90-100%
  CPU): half the gateway's CPU in syscalls (kernel copies and the zeroing of
  fresh pages), the rest in userspace memcpy and memset, from three places: the
  zero fill of a new `Vec` per chunk, the copy of the pool buffer into it, and
  compio's stream adapter copying the body into its own buffer under hyper. The
  first two are gone (+11-12%, CPU -30% at c 64); the third is hyper's
  borrowed-slice write over io_uring and remains. Each GET holds its in-flight
  chunk of the client's reply budget until the socket has taken it: 40% of
  `--ucx-regpool-cap-bytes` (16 GiB by default), half of that per worker, so
  about 400 chunks per worker. The copy it replaces returned the buffer at once
  and held an unbudgeted heap `Vec` instead. A full budget is not waited on:
  the large reads of that worker then fail after their retries (~9 s), so about
  400 stalled downloads on one worker would stall its large GETs; small
  replies are unbudgeted past it and unaffected.
- **Each worker caches the directories GET, HEAD and CopyObject walk through**
  (`objects::lookup`, `dir::DirCache`): only the components before the last,
  and only directories; the key's own entry is read every time. Nothing
  invalidates it; a walk trusting it that finds nothing, or whose inode is
  gone, is redone reading every entry, which caches the directories it passes
  and drops the names that no longer are one. A 404 therefore costs one more
  walk. A directory renamed from a mount, with another directory created under
  its old name, keeps being followed by the old name until a lookup there
  fails: fs and S3 should not serve one tree at once (docs/ops.md). A warp GET of `/b/<prefix>/<object>`
  reads 2 keys instead of 4; 4 KiB GET with all metadata in one partition
  went 29.1K / 28.9K -> 35.6K / 35.9K obj/s (c 64, alternating binaries): the
  inode get, which carries the 4 KiB, is the remaining cost there.
- **A bucket answers at `/{bucket}/` too** — minio-go (warp, mc) sends that
  form for HEAD and listing. A bucket GET takes only ListObjectsV2's
  parameters; any other (`?location`, `?versioning`, `?uploads`, a v1
  `?marker` listing) is 501 NotImplemented instead of a listing body that a
  client would decode as the wrong document. minio-go asks `?location` unless
  it is given a region.
- `--host` names the daemon identity each worker registers under (the entrypoint
  passes `s3-$HOSTNAME`); workers append their index and the sweeper `-sweep`.
- Being a binary of this package rather than an example also means a plain
  `cargo build --release` produces it — examples were never in
  `default-members`, so it used to be skipped, which is the shape of the
  stale-release-binary trap the chaos and perf runbooks warn about.
- **Its own process, on purpose.** Hosting it inside `autumn-ps` behind a flag
  was implemented, verified end to end, and reverted: the release profile sets
  `panic = "abort"` so a gateway panic would abort the partition server, the
  transport is a process-wide `OnceLock` the PS initialises (a `--transport ucx`
  server would hand the gateway UCX connections, which nothing has exercised),
  and `--cpuset` cannot confine threads that pin nothing.

### `autumnfs` (`src/bin/autumnfs.rs`)

Offline POSIX-ish CLI over the fuse on-disk schema, **without** mounting — `ls / mkdir / cp` from any shell against a running cluster, for inspection, scripted setup, CI seeding.

```
autumnfs [--manager 127.0.0.1:9001] [--transport tcp|ucx] [--credential-file FILE] <SUBCMD>
```

| Subcommand | Description |
|------------|-------------|
| `ls <PATH> [--long]` | List directory entries (default `/`); a link named last is followed, or shown itself under `--long` |
| `stat <PATH>` | Show inode metadata (size, ino, type; a link named last is described itself) |
| `mkdir <PATH>` | Create a directory (parents must exist) |
| `touch <PATH>` | Create empty file (no-op if it exists) |
| `cat <PATH>` | Read file to stdout (follows symbolic links, as `get` does) |
| `put <LOCAL> <REMOTE>` | Upload local file |
| `get <REMOTE> <LOCAL>` | Download to local file (`-` = stdout) |
| `rm <PATH>` | Remove a file, symbolic link or empty directory |
| `ln -s <TARGET> <PATH>` | Create a symbolic link (target stored as given) |
| `readlink <PATH>` | Print a link's target |

- **Built on an `FsState`**: `ensure_root` is the core's, so the CLI
  verifies the schema stamp, and `rm` is the core's `unlink`/`rmdir` (tombstoned
  removal, segment reclaim, deferral while another client holds the file). `cat`/`get` of a segmented file plan
  from its map and fail on a missing data extent.
- **Paths resolve through `dir::resolve_follow`** in every command, so links
  along a path are followed as on a mount (`put /latest/x` writes into the
  link's target directory). Only the last component of `ls --long`, `stat` and
  `readlink` is taken as written, as `ls -l` / `stat` / `readlink` do; a
  trailing `/` follows it there too.
- **Namespace-first binding**: connects via `ClusterClient::connect(mgr, "fs")`, so the binding prepends `fs/` to every relative fuse key (and strips it off range results) — the same single global keyspace a fuse mount uses, so writes here are visible to a mount. No scope flag; this CLI sees the whole `fs/` namespace.
- **Authz**: `--credential-file` (`<principal>\n<hex>`, from `autumn-op principal-create`) is REQUIRED when the cluster protects `fs/` (connects via `connect_with_credential`, fails fast if the credential doesn't cover `fs/`); omit on an authz-off cluster.
- **Inodes** come from the tree's counter (`autumn_fs::meta::take_inodes`, one number per command) — the same source the fuse mount and PyO3 `autumn.Fs` use, so no colliding inodes.
- **ls / cat**: PS `handle_range` returns key-only entries, so both do a per-key `cluster.get` after the range scan (fine for one-shot CLI use). **Sizes**: files ≤4 KiB inline in the `InodeMeta`; larger go through the extent path (8 MiB chunks, `extent_key([0x03][ino BE][off BE])`).

### Format conversions

Servers and fs clients read only the current version of each versioned
persisted format and refuse any other. A conversion is a subcommand of one
binary, `autumn-convert` (`src/bin/autumn_convert.rs`, flags in
`autumn_params::convert`), run once against a stopped cluster; a release that
changes a persisted format incompatibly is a minor-version bump, and the
subcommand is deleted later (docs/ops.md, "Persisted formats and conversions").
The binary is the CLI and the cluster plumbing; each conversion lives beside the
format it produces and holds the old form itself:
`autumn_partition_server::checkpoint_convert`, `autumn_manager::disk_convert`,
`autumn_fs::convert_v7`.

- `fs-v7 --manager … --etcd … [etcd auth flags] [--credential-file F] [--dry-run] [--parallel N]`
  (0.4.x → 0.5.0): the `fs` tree from schema 5 to 7
  (`autumn_fs::convert_v7`; crates/fs/CLAUDE.md "Schema version stamp"), every
  fs client stopped, the cluster up. Inode keys move to a new kind byte and each
  striped file's first unit moves beside its inode, the inode last, so a stopped
  run is run again; the stamp goes last. Only 5 converts: 6 was never released.
  Before the stamp it raises the tree's inode counter (`[0x04]next_inode`) to
  the managers' 0.4.x counter read from etcd (`autumn-rs/fs/next_inode`):
  0.5.0 clients take inode numbers from the tree alone. `--etcd` is required
  and must hold the manager's cluster id (`autumn-rs/cluster_id`; another
  cluster's etcd is refused before anything is written); the counter is never
  lowered, and an absent counter key raises nothing.
  Test:
  `crates/manager/tests/system_fs_striped.rs`
  (`a_schema_5_tree_converts_and_an_interrupted_run_finishes`).

- `disk-records --etcd … [--etcd-user/--etcd-password-file, --etcd-cacert/
  --etcd-cert/--etcd-key]` (anything before 0.4.0 → 0.4.0): every
  `disks/<id>` from format 1 (it carried `online`) to 2, with every manager
  stopped — refused while the leader key or a `managerAlive/` key is held.
  Every value is decoded before any is written (an undecodable one is named
  and nothing written); each write compares the bytes read and the leader key
  absent. A dry run reads only and runs beside the managers. Takes the
  managers' etcd flags (`EtcdConfig::from_files`; `check_etcd_flags` shared
  with the manager). Test:
  `crates/manager/tests/convert_disk_records.rs`.

- `checkpoint --manager … --cluster-secret-file …` (0.4.x → 0.5.0): each
  partition's checkpoint record from 0.4.x's envelope `ACK1` to `ACK2`, with
  an empty lease table (`autumn_partition_server::checkpoint_convert`, which
  holds 0.4.x's `TableLocations`). Only 0.4.x's form converts: a record from
  before 0.4.0 converts with 0.4.x's tool first (`--keep-newest`, which chose
  between such records, was removed). Per partition: owner lock, fence + seal
  the meta tail, append, read it back from its extent, cut the meta stream
  before it; waits until no PS heartbeats; a dry run only reads. An `ACK1`
  extent is read the way the server reads its own records (CRC checked, the
  copy that reads furthest). Which old record is the checkpoint is what its
  kind says: a normal last record alone; one freeze record alone; several
  freeze records (a merge whose survivor has not opened) are refused — open
  it once on 0.4.x. The tool cuts only behind a record it wrote and read back:
  an extent holding bytes that are a record in neither form is refused and
  left as it is, because it may hold the partition's only checkpoint. A torn
  `ACK1` first append is no record (the partition never had a checkpoint). A
  rerun after a stop before the cut finds the new record last and makes the
  cut. Test: `crates/manager/tests/convert_checkpoint.rs` (an `ACK1` record
  refused by the server, converted, opening with its flushed and its logged
  values; two freeze records refused; a torn `ACK1` append; a run stopped
  before its cut refused by the server and finished by the rerun's cut; a
  damaged current-form checkpoint refused with the stream untouched and
  opening once its bytes are back), `checkpoint_convert::tests` (the frozen
  0.4.0 shape against fixed bytes). An extent any copy of which holds an
  `ACK1` record is refused whatever the other copies read (`pick_copy` in the
  PS): a copy whose `ACK1` record looks torn must not make it read as no
  checkpoint.

### `autumn-stream-cli` (`src/bin/stream_cli.rs`)

Low-level stream-layer CLI for debugging; bypasses the partition layer entirely.

```
autumn-stream-cli --manager 127.0.0.1:9001 <COMMAND>
```

| Command | Description |
|---------|-------------|
| `register-node --addr <ADDR> --disk <UUID>` | Register an extent node |
| `create-stream [--data-shard N] [--parity-shard M]` | Create a new stream |
| `stream-info [--stream-id N]` | Show stream/extent metadata (omit for all) |
| `append --stream-id <ID> --data <STR>` | Append string data to a stream |
| `read --stream-id <ID> [--length N]` | Read from a stream |
| `alloc-extent --node <ADDR> --extent-id N` | Pre-create an extent on a node |
| `commit-length --node <ADDR> --extent-id N [--revision N]` | Query current write position |

### `repair-metastream` (`src/bin/repair_metastream.rs`)

One-off repair CLI for partition checkpoint corruption. Offline / preserved-data repair only; normal PS recovery does not rely on it.

```
repair-metastream --manager 127.0.0.1:9001 --meta-stream <ID> \
  --vp-extent <ID> --vp-offset <OFF> --sst <extent:offset:len> [--sst ...]
```

Connects as a normal `StreamClient` owner, reads and prints the current last checkpoint record (`autumn_rpc::checkpoint_record`) from the target `meta_stream`, prints the replacement, then appends the new checkpoint. `--dry-run` prints current + target without writing.

## Startup Ordering

For a fresh cluster:
1. Start `autumn-manager-server` first — it CAS-imprints the cluster_id on first leader-promotion.
2. For each EN, run `autumn-op format <DIR>...` BEFORE launching the EN. `format` is IDENTITY-ONLY: it fetches the cluster_id, allocates disk_uuid(s), mints (or reuses) a stable `node_uuid`, registers an EMPTY location, and stamps the sentinel files.
3. Launch `autumn-extent-node` for each formatted EN with its own REQUIRED `--advertise`. It refuses to start without the sentinels, cross-checks its cluster_id against the manager's, then self-registers its live address + shard ports.
4. Run `autumn-op bootstrap`: one partition over the whole keyspace, no namespace registered.
5. Start `autumn-ps` with a unique `--psid`.
6. Create the namespaces the cluster serves, PS up: `namespace-create --name fs --parts 6`, `namespace-create --name kvc --parts 16` (`docs/ops.md`, "Enabling fs / kvc"); each is cut at its head `{ns}/`. Until then every client write is refused (Layer-A admits nothing with an empty registry); admin and peer connections are not held to namespaces.

Newly-registered nodes start `Suspend`; the manager's 2 s `node_health_loop` flips a node to `Online` on its first successful `df`. `select_nodes` gates allocation on `Online` but falls back to the full node set when none are Online (cold-leader / fresh-bootstrap path).

## Common CLI Patterns

```bash
# Start a minimal 1-node cluster (no replication, testing only)
autumn-op gen-cluster-secret > /tmp/cluster.secret
S=(--cluster-secret-file /tmp/cluster.secret)
autumn-manager-server "${S[@]}" --port 9001 &
# format is identity-only; the EN self-registers its location
autumn-op "${S[@]}" --manager 127.0.0.1:9001 format /tmp/extent0
autumn-extent-node "${S[@]}" --data /tmp/extent0 --port 9101 --manager 127.0.0.1:9001 \
    --advertise 127.0.0.1:9101 &
autumn-op "${S[@]}" --manager 127.0.0.1:9001 bootstrap --replication 1+0
autumn-ps "${S[@]}" --psid 1 --port 9201 --manager 127.0.0.1:9001 &
autumn-op "${S[@]}" --manager 127.0.0.1:9001 namespace-create --name demo

# Write and read (data plane = autumn-client)
echo "hello world" > /tmp/val.txt
autumn-client --manager 127.0.0.1:9001 --namespace demo put mykey /tmp/val.txt
autumn-client --manager 127.0.0.1:9001 --namespace demo get mykey

# Inspect cluster (op plane = autumn-op)
autumn-op "${S[@]}" --manager 127.0.0.1:9001 info
```

## Runtime upgrade and experiments

Build with Rust >=1.95 and compio 0.19.2; the Docker builder matches this minimum.
autumn-ps --tcp-zerocopy-min-bytes N enables replica append TCP sends at that
complete-frame size. Every star-replicated append is prepared, so N is the only
size cut. Default 0 leaves ordinary sends active. UCX is unchanged.
Measure on the deployment kernel/link before choosing a threshold. The optional
AUTUMN_PERF_PIDS JSON file maps process names to PIDs for core_path: CPU snapshots
are taken after warmup and after draining timed requests, around the same byte
window. These are process counters, not independent kernel-worker accounting.


## Controlled runtime performance validation

The controlled_path bench runs a fixed operation count on 64 keys per partition,
with 1 or 4 runtime threads pinned to consecutive fixed CPUs (the base core is a
constant in the bench). Prefixes match the uniform
hex grid `namespace-create --name bench --parts 4` cuts. Load/warmup verifies bytes before timing.
READY/go and DONE/go barriers let an external controller start/stop counters while
workers retain their runtime and buffers. PR_GET_DUMPABLE markers carry only trace
metadata and make no process-state changes. Panics fail the trial; the external
controller enforces a deadline and retains failure diagnostics.

The controlled-validation harness (`perf/controlled_validation/run.py`; since
removed from the tree, `git log -- perf/` finds it) recreated RF3 on three
NVMe directories for each trial. What follows describes how it measured. Counter
snapshots for benchmark/server roles bracket the request window;
the slower all-process snapshot is background audit only. Host perf uses disabled
counters with acknowledged enable/disable. BPF separately counts kernel threads,
softirqs, per-ring SQE/CQE, allocations and selected TCP copy call sites. These
metrics overlap: never add softirq time to process time or double-count io-wq
threads. Diagnose throughput with untraced runs; trace repetitions quantify probe
overhead. matrix.py rotates version order across repetitions and stops on failure.
