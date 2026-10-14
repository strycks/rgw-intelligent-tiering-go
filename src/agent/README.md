# rgw-tiering-agent

Prototype for vstart validation; not production-ready.

`rgw-tiering-agent` is the intelligent storage tiering service for Ceph Object Gateway (RGW). It tracks object access patterns across discrete time buckets (days), computes discrete exponential moving average (EWMA) access scores, and drives native object transitions between storage tiers (e.g. `STANDARD`, `COLD`, `GLACIER`) via `rgw-tier-transitiond`.

## 1. Architecture

The system consists of the following core components:

```text
               +----------------------------------+
               |        Scheduler Service         |
               | (Lists due OIDs in schedule pool)|
               +----------------+-----------------+
                                |
                         [JobQueue (RAM)]
                                |
               +----------------v-----------------+
               |          Worker Service          |
               | (Reads counter, state, control)  |
               +-------+------------------+-------+
                       |                  |
           CAS State & Schedule           | Transition RPC
                       |                  |
               +-------v-------+  +-------v-----------------+
               |  RADOS OMAP   |  |  rgw-tier-transitiond   |
               | (State Store) |  | (Internal SAL Native)   |
               +---------------+  +-------------------------+
```

1. **Scheduler**: Periodically scans `tiering-schedule` pool for time buckets with day index $D \le \text{closed\_day}$. Parses schedule OIDs (`D.T.B.V.S`), deduplicates in-flight jobs, and pushes candidate jobs into a bounded in-memory queue.
2. **Worker**: The Worker evaluates objects according to discrete EWMA policy:
   - **Early Defer**: Reads state first; if the object is already `PENDING` with an active lease, the job exits immediately via `defer_pending` without reading counters.
   - **Negative Cache**: A process-local cache records active pending lease deadlines, allowing repeated scheduler visits to defer immediately before querying RADOS state.
   - **Parallel Counter Reads**: Reads cumulative counters in parallel across all ingress IDs in `ingress_ids_file` (including retired IDs). With `k = today − last_eval_day` whole days since the last evaluation and `delta = tot − last_cnt` accesses counted since then, the score is updated once: `S = alpha·delta + (1−alpha)^k · S_prev`. When the object has no live state (absent, or a tombstone) and the job comes from schedule day `D`, the first score is decayed from `D` instead of from today: `S = alpha·delta·(1−alpha)^max(0, today−1−D)`, the score an on-time evaluation at `D + 1` would have reached by the end of day `today − 1`. A manual `eval` (`D = −1`) keeps `S = alpha·delta`.
   - **Transition Lane**: Fast workers delegate objects requiring storage tier transition to a dedicated bounded lane (`transition_lane_size` workers, `transition_lane_capacity` queue). The initial CAS into `PENDING` (CAS1) executes inside the lane worker; if the lane buffer is full, the fast worker waits for backpressure.
   - **Lease Shortening**: Only when the last TRANSITION attempt of a claim gets a definite reply of `OVERLOADED`, `SHUTTING_DOWN` or `RETRYABLE`, the worker CASes the `PENDING` record to `lease_until = now + transition_requeue_delay_ms`, keeping its target and job id. It writes only when the new lease is shorter than the current one; a lease is never extended. A definite reply means the daemon has finished that request, and no other attempt of the claim is still running. `BUSY` (another transition of the same object is running) and `UNKNOWN` (no reply; the request may still be running) keep `PENDING` and its lease unchanged. `INTERNAL_ERROR`, `UNSUPPORTED` and `INVALID_REQUEST` keep their earlier handling and do not shorten the lease.
3. **Fenced Transitions**: When a transition is needed, the lane worker atomically transitions the state to `PENDING` with an expiration lease via RADOS CAS (Compare-And-Swap). It then calls `rgw-tier-transitiond` via Unix Domain Socket RPC. Upon completion, it commits the new target tier and calculates `next_eval_day`.
4. **Reconciler**: Discovers orphaned counter records that lost their scheduling hints due to retries or clock skew, and inserts repair hints into the schedule store.

## 2. Operational Requirements

- `worker_count` must not exceed `worker_threads` of `rgw-tier-transitiond`.
- Every `storage_class` in `policy.tiers` must be listed in transitiond `allowed_storage_classes`, and each bucket's placement in `allowed_placement_ids`; otherwise transitiond answers `INVALID_REQUEST` and the object is re-evaluated after `defer_days`.
- Recommended: `close_grace_ms ≥ max clock skew between ingress and agent hosts + flush_interval_ms + counter_set_max_elapsed_ms + schedule_max_elapsed_ms` (ingress settings).
- `once` performs exactly one scheduler pass; entries it keeps (pending lease, open day, errors) are handled by a later `once` or `run`.
- `reconcile` rate limit charges one token per RADOS read/write and one token per 1000 listed OIDs (approximation of listing cost).

## 3. Building

### 3.1. Standalone (without Ceph / librados)

For development, linting, and running unit tests:

```bash
cd src/agent
go vet ./...
go test -v ./...
go test -race ./...
```

When compiled without the `librados` build tag, RADOS-backed stores are stubbed with `ErrNoLibrados`.

### 3.2. With Ceph Librados (librados build on build-host or Ceph host)

To build binaries linked with Ceph Reef v18.2.5 libraries:

```bash
export CEPH_SOURCE=/work/rgw-tier-helper/source/ceph-v18.2.5
export CEPH_BUILD=/work/rgw-tier-helper/ceph-build
export CGO_CFLAGS="-I$CEPH_SOURCE/src/include"
export CGO_LDFLAGS="-L$CEPH_BUILD/lib"
export LD_LIBRARY_PATH="$CEPH_BUILD/lib"

# Standard librados build
go build -tags librados -o bin/rgw-tiering-agent ./cmd/rgw-tiering-agent

# Build with test hooks enabled for integration testing
go build -tags 'librados testhooks' -o bin/rgw-tiering-agent-testhooks ./cmd/rgw-tiering-agent
```

## 4. Configuration

Configuration is provided via a strict JSON file (unknown fields, nulls for required values, and trailing tokens are rejected with exit code 2).

Example configuration (`config.example.json`):

```json
{
  "ceph_cluster": "ceph",
  "ceph_conf": "/etc/ceph/ceph.conf",
  "ceph_identity": "client.rgw-tiering-agent",
  "keyring_path": "/etc/ceph/ceph.client.rgw-tiering-agent.keyring",
  "rados_osd_op_timeout_seconds": 30,
  "rados_mon_op_timeout_seconds": 5,
  "state_pool": "tiering-state",
  "control_pool": "tiering-control",
  "counter_pool": "tiering-cnt",
  "schedule_pool": "tiering-schedule",
  "base_namespace": "tiering-v1",
  "ingress_ids_file": "/var/run/rgw-tiering/ingress-ids",
  "transition_socket": "/var/run/rgw-tiering/transition.sock",
  "transition_dial_timeout_ms": 5000,
  "discover_rpc_timeout_ms": 10000,
  "transition_rpc_timeout_ms": 1800000,
  "transition_requeue_delay_ms": 60000,
  "transition_lane_size": 2,
  "transition_lane_capacity": 64,
  "lease_ms": 3600000,
  "transition_max_attempts": 3,
  "retry_base_ms": 200,
  "retry_max_ms": 5000,
  "worker_count": 2,
  "queue_capacity": 64,
  "scheduler_tick_ms": 60000,
  "scheduler_relist_interval_ms": 0,
  "schedule_page_size": 256,
  "close_grace_ms": 600000,
  "reconcile_ops_per_sec": 100,
  "metrics_interval_ms": 10000,
  "shutdown_grace_ms": 30000,
  "gc_after_days": 1,
  "gc_spread_days": 7,
  "dispatch_rate_per_sec": 200,
  "transitiond_breaker_failures": 5,
  "transitiond_breaker_open_base_ms": 1000,
  "transitiond_breaker_open_max_ms": 60000,
  "holdoff_base_ms": 10000,
  "holdoff_max_ms": 600000,
  "holdoff_max_entries": 100000,
  "drop_log_interval_ms": 60000,
  "drop_log_full_per_interval": 20,
  "scheduler_scan_concurrency": 8,
  "schedule_reap_workers": 4,
  "schedule_reap_ops_per_sec": 100,
  "schedule_reap_queue_capacity": 262144,
  "agent_shard_count": 1,
  "agent_shard_index": 0,
  "policy": {
    "ewma_alpha": 0.5,
    "tiers": [
      {"storage_class": "STANDARD", "also_matches": [], "min_score": 1.0},
      {"storage_class": "COLD", "also_matches": [], "min_score": 0.25},
      {"storage_class": "GLACIER", "also_matches": [], "min_score": 0.0}
    ],
    "min_object_size_bytes": 0,
    "defer_days": 1,
    "max_eval_horizon_days": 365
  }
}
```

### 4.1. Worker Optimization Parameters

| Field | Default | Valid range | Meaning |
|---|---:|---|---|
| `transition_requeue_delay_ms` | 60000 | 1000..86400000 | Shortened lease delay in milliseconds before retrying after terminal transient transition errors |
| `transition_lane_size` | 2 | 1..128 | Concurrency limit of dedicated transition lane worker goroutines |
| `transition_lane_capacity` | 64 | 1..1024 | Capacity of the bounded transition lane submission buffer |

Set `transition_lane_size` to at most the transitiond `worker_threads` minus one when this agent is the daemon's only client, so DISCOVER requests always find a free daemon thread. When several agents share one daemon, the sum of their lane sizes must stay below `worker_threads`; the daemon does not separate DISCOVER from TRANSITION yet.

### 4.2. Scheduler Parameters

| Field | Default | Valid range | Meaning |
|---|---:|---|---|
| `scheduler_relist_interval_ms` | 0 | 0, 1000..86400000 | Minimum interval in milliseconds between full listings of the schedule pool in `run` mode. With the default `0`, `run` lists the schedule pool only at start-up and whenever the closed day changes; other ticks re-read only the cached due OIDs. A non-zero value also re-lists after that many milliseconds. |

### 4.3. Dispatch Guard and Drop Log Parameters

| Field | Default | Valid range | Meaning |
|---|---:|---|---|
| `dispatch_rate_per_sec` | 200 | 0..100000 | Maximum rate in tokens per second for pushing due jobs into the worker queue; setting `0` disables dispatch rate limiting |
| `transitiond_breaker_failures` | 5 | 0..1000 | Consecutive transitiond failures required to trip the circuit breaker open; setting `0` disables the circuit breaker |
| `transitiond_breaker_open_base_ms` | 1000 | 100..600000 | Base duration in milliseconds for the circuit breaker open state before jitter and exponential backoff |
| `transitiond_breaker_open_max_ms` | 60000 | `open_base_ms`..3600000 | Maximum duration cap in milliseconds for the circuit breaker open state |
| `holdoff_base_ms` | 10000 | 1000..3600000 | Base holdoff backoff duration in milliseconds for repeatedly dropped object keys |
| `holdoff_max_ms` | 600000 | `holdoff_base_ms`..86400000 | Maximum holdoff backoff duration cap in milliseconds for repeatedly dropped keys |
| `holdoff_max_entries` | 100000 | 0..10000000 | Maximum entry capacity of the in-memory holdoff table; setting `0` disables key holdoff |
| `drop_log_interval_ms` | 60000 | 1000..3600000 | Periodic interval in milliseconds between dropped-job log summary flushes |
| `drop_log_full_per_interval` | 20 | 0..1000000 | Maximum full dropped job log lines allowed per drop reason per interval before suppressing duplicates; setting `0` suppresses all dropped logs immediately until summary flush |

### 4.4. Scheduler Scale and Reaper Parameters

| Field | Default | Valid range | Meaning |
|---|---:|---|---|
| `scheduler_scan_concurrency` | 8 | 1..256 | Window size `K` of a `run` tick: at most `K` first-page reads of due schedule OIDs are in flight, each on its own RADOS I/O context |
| `schedule_reap_workers` | 4 | 1..256 | Number of background reaper goroutines, each with its own RADOS I/O context |
| `schedule_reap_ops_per_sec` | 100 | 0..100000 | Rate limit for reaper removals across all reaper goroutines; setting `0` disables the limit |
| `schedule_reap_queue_capacity` | 262144 | 1..4194304 | Capacity of the in-memory reaper queue |
| `agent_shard_count` | 1 | 1..65536 | Number of static agent shards; `1` disables shard filtering |
| `agent_shard_index` | 0 | 0..`agent_shard_count - 1` | Shard handled by this agent: schedule OIDs with `S mod agent_shard_count == agent_shard_index` |

## 5. Operation Modes and Subcommands

The CLI follows the format:
```bash
rgw-tiering-agent <subcommand> --config <path> [flags]
```

Exit codes:
- `0`: Success.
- `1`: Runtime error.
- `2`: Usage, configuration, or mode error.

### 5.1. `run` (Daemon Mode)

Runs the scheduler, worker pool, and periodic metrics logger. Handles graceful shutdown on `SIGINT` or `SIGTERM` in strict order (scheduler stops -> workers drain -> metrics logger flushes -> stores close).

In `run` mode, the scheduler maintains a cached due OID set (`Day <= closed_day`). It lists the schedule pool at start-up, whenever `closed_day` changes, and, when `scheduler_relist_interval_ms` is non-zero, once that many milliseconds have elapsed since the last successful listing. Intermediate ticks re-read only the cached due OIDs without listing the pool; an OID leaves the cached set only after its `RemoveOID` succeeds, so an empty OID whose removal fails stays cached and is retried on the next tick. In contrast, `once` mode always performs a full listing of the schedule pool on every pass.

#### Dispatch Guard

In `run` mode, three in-memory guards limit how fast jobs are dispatched and retried. Their state is lost when the agent restarts, and the agent never writes the State or Schedule Store for them.

- **Rate limiter (A).** A token bucket with capacity `dispatch_rate_per_sec`, initially full and refilled continuously, admits each job the scheduler pushes into the worker queue. When the bucket is empty the scheduler waits for the next token and increments `dispatch_throttled`. `0` disables the limiter.
- **Transitiond breaker (B).** Every RPC actually sent to `rgw-tier-transitiond` (Discover and each Transition attempt) is recorded exactly once:
  - failure: an RPC error (dial, EOF, timeout, decode), a response that does not match the request, or the outcome `OVERLOADED` or `SHUTTING_DOWN`;
  - success: any other accepted response, including `BUSY`, `NOT_FOUND`, `RETRYABLE` and `UNKNOWN`.

  | State | Failure | Success | `open_until` reached |
  |---|---|---|---|
  | `closed` | count it; after `transitiond_breaker_failures` consecutive failures → `open` with `opens = 1` | reset the count | — |
  | `open` | ignored | → `closed` | → `probing` at the next admission check |
  | `probing` | → `open` with `opens + 1` | → `closed`, counts reset | — |

  Entering `open` sets `open_until = now + min(open_max_ms, open_base_ms × 2^(opens−1)) × (0.5 + 0.5 × jitter)` with `jitter` in [0, 1]. `probing` does not limit admission. The breaker is checked at three points:
  1. the scheduler waits until the breaker is no longer open before pushing a job (it blocks; it does not drop);
  2. a worker checks at the start of a job, before any RADOS read, and again just before the Discover RPC; an open breaker drops the job with `discover_breaker_open`;
  3. the transition lane checks before the first state CAS (CAS1); an open breaker drops the job with `transition_breaker_open`.

  A rejected job does not read or write RADOS, does not call transitiond, and does not update the breaker or the holdoff table. `0` disables the breaker.
- **Holdoff (C).** A job whose result is `dropped` puts its key on hold: the scheduler skips the key (`holdoff_skipped`) until `not_before = now + min(holdoff_max_ms, holdoff_base_ms × 2^(fails−1)) × (0.5 + 0.5 × jitter)`, where `fails` counts consecutive drops of that key. Drops with `discover_breaker_open`, `transition_breaker_open` or `transition_lane_canceled` do not update the holdoff table. Any result other than `dropped` clears the key's entry. Holdoff only delays dispatch; it never changes schedule entries, state or counters. When the table already holds `holdoff_max_entries` keys and a new key drops, entries with `now ≥ not_before + holdoff_max_ms` are pruned first; if the table is still full, the new key is not recorded and `holdoff_full` is incremented (the rate limiter still applies). `0` disables holdoff.


`once`, `eval`, `inspect` and `reconcile` do not use the dispatch guard or the dropped-log summary.

#### Schedule OID Reaper and Scan Window

In `run` mode, two mechanisms scale the scheduler across large numbers of schedule OIDs:

- **Background Reaper (B).** When the scheduler scans a closed-day schedule OID that is empty, the OID is enqueued into an in-memory background reap queue (`schedule_reap_queue_capacity`) rather than removed inline. Dedicated worker goroutines (`schedule_reap_workers`, each using its own RADOS I/O context) drain this queue and delete empty OIDs using conditional version guards (`RemoveOIDIfVersion`, combining `assert_version` and `remove` in a single write operation). If concurrent hint insertions change the OID version, removal is aborted with `schedule_reap_version_mismatch`, keeping the new keys. An OID accepted by the reaper, or already pending in it, leaves the scheduler's cached due set; while it is still pending, a later listing skips it instead of reading it again. If the reap queue is full, the OID is rejected (`schedule_reap_queue_full`) and retained in the scheduler's cached due set to be retried on a subsequent tick. Removals are throttled by a shared token-bucket rate limiter (`schedule_reap_ops_per_sec`; `0` disables rate limiting). On daemon shutdown, the reaper stops immediately without draining remaining items; in-flight RADOS operations are waited for completion.
- **Pipelined Scan Window (C).** During `Tick`, the scheduler reads the first page of due OIDs concurrently using a sliding window of size $K$ (`scheduler_scan_concurrency`), with each window slot backed by a dedicated RADOS I/O context. Results are processed and pushed into the worker queue in strict `(D, OID)` order (SSI2). When an OID contains more keys than fit in a single page, the scheduler goroutine reads the continuation pages sequentially with the scheduler's own store.

`once` scans sequentially and removes empty closed OIDs inline with the same version guard.

#### Agent Shards

Static sharding divides the schedule pool workload across multiple agent instances running in parallel:

- Schedule OIDs follow the format `D.T.B.V.S` where `S` is the bucket object shard index ($0 \le S < 65536$).
- An agent configured with `agent_shard_count = N` and `agent_shard_index = i` evaluates and dispatches only OIDs where `S mod N == i` (SSI3).
- OIDs belonging to other shards are skipped and increment `schedule_oid_foreign`. Foreign empty OIDs are not reaped or deleted.
- Each agent shard is paired 1:1 with a local `rgw-tier-transitiond` sidecar.
- Sharding is static. Changing the number of shards `N` requires stopping every agent, updating every configuration and starting them again; there is no dynamic rebalancing. A temporary configuration mismatch does not run a transition twice because the `state_generation` CAS and the lease reject duplicate jobs.
- `reconcile` is not sharded: purging a deleted bucket removes all of its schedule OIDs before marking it purged, so it runs as a single instance.
- `reconcile`, `inspect` and `eval` ignore `agent_shard_count` and `agent_shard_index`.

```bash
rgw-tiering-agent run --config /path/to/agent.json
```

### 5.2. `once` (Single Batch Pass)

Performs exactly one scheduler pass; entries it keeps (pending lease, open day, errors) are handled by a later `once` or `run`. Outputs a single summary line:

```bash
rgw-tiering-agent once --config /path/to/agent.json [--day <D>] [--include-open-day]
```

Output:
```json
{"event":"once_summary","jobs":4,"committed":3,"conflict":0,"deferred":0,"dropped":1}
```

### 5.3. `eval` (Single Object Evaluation)

Evaluates a single object synchronously (using $D = -1$ so schedule hints are not removed; evaluation with $D = -1$ never performs garbage collection, though it can create or refresh tombstones) and outputs the structured job log:

```bash
rgw-tiering-agent eval --config /path/to/agent.json --tenant "" --bucket-instance "bucket:default.1234.1" --key-hex "6d796f626a656374"
```

### 5.4. `inspect` (Object State Inspection)

Prints current tiering state, aggregated counters, and scheduled evaluation days in JSON (for tombstones, `next_eval_day` represents the garbage collection due day):

```bash
rgw-tiering-agent inspect --config /path/to/agent.json --tenant "" --bucket-instance "bucket:default.1234.1" --key-hex "6d796f626a656374"
```

Output:
```json
{"event":"inspect","tenant":"","bucket_instance":"...","shard_version":0,"shard":7,"key_hex":"...","state":{"generation":3,"score":0.5,"last_eval_day":29000001,"next_eval_day":29000003,"last_cnt":4,"deleted":false,"pending":null},"tot":4,"today":29000001,"closed_day":29000000,"schedule_days":[29000003]}
```

### 5.5. `reconcile` (State Repair and Bucket Purge)

Scans counter and state pools using cursored pages grouped by `(tenant, bucket_instance, shard_version, shard)`. For each group, it merges counter streams across ingress IDs in key order, aligns keys to page boundaries, and streams state pages on demand without point reads. Keys whose counter total is `0` get no hint; buckets whose control is `DELETED` or `PURGED` are skipped. Reconcile hint lines (`reconcile_hint`) are emitted in ascending state OID and key order. It then purges deleted buckets that are due (§6.2):

```bash
rgw-tiering-agent reconcile --config /path/to/agent.json [--dry-run]
```

Outputs lines with `{"event":"reconcile_hint", ...}`, `{"event":"reconcile_purge", ...}` and finishes with `{"event":"reconcile_summary", ...}`.

Recommended to run periodically via `cron` (e.g. daily):
```cron
0 2 * * * /usr/local/bin/rgw-tiering-agent reconcile --config /etc/rgw-tiering/agent.json >> /var/log/rgw-tiering/reconcile.log 2>&1
```

### 5.6. `mode` (Time Bucket Mode Configuration)

Reads or sets the global `tiering.mode` record in the state pool:

```bash
# Read current day_seconds and effective namespace
rgw-tiering-agent mode get --config /path/to/agent.json

# Set day_seconds (e.g. 60 for fast testing, 86400 for production)
rgw-tiering-agent mode set --config /path/to/agent.json --day-seconds 60
```

## 6. Garbage Collection

Garbage collection removes the tiering state and access counters of objects that no longer exist, and every OID of buckets that were deleted. It runs inside the normal Worker and `reconcile` flows; there is no separate GC process.

### 6.1. Deleted Object Lifecycle

1. **Tombstone creation.** When evaluation (or a resumed or committed transition) learns from `rgw-tier-transitiond` that the object is `NOT_FOUND` with an `error_code` other than `-2002`, the Worker CAS-writes a tombstone state: `deleted = true`, `score = 0`, `last_eval_day = today`, `last_cnt = tot` (the counter total read by this job) and `next_eval_day = gc_day`. It inserts a schedule entry for `gc_day` and only then deletes the current entry (if its day is closed).
2. **GC due day.**

   ```text
   off    = fnv1a64(InflightKey) mod gc_spread_days
   gc_day = AddDays(AddDays(today, gc_after_days), off)
   ```

   `InflightKey` encodes tenant, bucket instance, shard version, shard and object key, so the offset spreads GC work independently of the shard. `AddDays` is overflow-checked; an overflow drops the job with `drop_reason = overflow`.
3. **Job for a tombstone.** Branches are checked in this order:
   - `tot > last_cnt` (new accesses): normal evaluation with `DISCOVER`. Found: the object is revived (`revived = true`). `NOT_FOUND`: a new tombstone with a new `gc_day`. Bucket not found (`-2002`): path `bucket_deleted` (§6.2).
   - Manual `eval` (job day `< 0`) or `today < next_eval_day`: path `gc_wait`. The entry for `next_eval_day` is (re)inserted, then the current entry is deleted; nothing is removed.
   - `tot == last_cnt`: path `gc`, without `DISCOVER`.
   - `tot < last_cnt` (counters already partly removed, e.g. a GC interrupted by a crash): one `DISCOVER`. Object `NOT_FOUND`: path `gc`. Bucket not found: `bucket_deleted`. Found: revived.
4. **Path `gc`.** For every ingress counter that was present in the snapshot (in `ingress_ids_file` order) the Worker issues one compound op `omap_cmp2(key, EQ, <raw value read by this job>)` + `omap_rm_keys`. A key that is already absent counts as removed by another GC. If a counter changed (ingress wrote after the snapshot), GC stops with `result = conflict` and keeps the state and the entry. After every counter is gone, the state is CAS-deleted against the exact bytes read at the start of the job, then the current entry is deleted. The job log reports `state_deleted` and `counters_deleted` (the number of counter keys this job actually removed, also when the job stops early).
5. **Leftover entries.** A job whose state is absent and whose counter total is `0` takes path `no_data`: the entry is deleted without `DISCOVER` and no state is created. `reconcile` inserts no hint for a key whose total is `0`.
6. **Manual `eval`** never deletes counters or state; it may create or refresh a tombstone. `inspect` shows the GC due day of a tombstone as `next_eval_day`.

### 6.2. Deleted Bucket Lifecycle

1. **Detection.** When `DISCOVER` returns `NOT_FOUND` with `error_code = -2002` (bucket instance not found), the Worker CAS-updates the bucket control from `reshard_status = ACTIVE` to `DELETED` with `deleted_day = today` and deletes the current entry. State and counters of the object are not touched.
2. **Fast path.** Every later job of a `DELETED` or `PURGED` bucket takes path `bucket_deleted`: the entry is deleted without reading state or counters and without `DISCOVER`. Ingress drops deltas of such buckets (metrics `control_deleted_bucket`, `dropped_deltas_deleted_bucket`) without parking.
3. **Purge.** `reconcile` inserts no hints for `DELETED`/`PURGED` buckets. For a bucket whose status is `DELETED` and `today >= deleted_day + gc_after_days`, it removes every existing schedule OID, counter OID and state OID of the bucket (in that order), then CAS-updates the control from `DELETED` to `PURGED`. A failed removal or a failed `PURGED` update is counted as an error of that bucket and the bucket is not reported as purged; while its status is still `DELETED`, the next `reconcile` processes it again. The control object, which lives in the control pool, is never removed.

### 6.3. Configuration Parameters

| Field | Default | Valid range | Meaning |
|---|---:|---|---|
| `gc_after_days` | 1 | 1..3650 | Minimum number of days between tombstone creation (or the bucket's `deleted_day`) and GC or purge |
| `gc_spread_days` | 7 | 1..365 | Width of the window over which tombstone GC days are spread |

Both fields are validated strictly like every other field: `null`, a wrong JSON type or an out-of-range value is a configuration error (exit code 2). Values are never clamped.

### 6.4. Observability

- Job paths added by GC: `no_data`, `gc_wait`, `gc`, `bucket_deleted`.
- Job log keys `state_deleted` (bool) and `counters_deleted` (int) follow `entry_deleted`.
- `drop_reason` values added by GC: `gc_counter_delete`, `gc_counter_unknown`, `control_write`, `bucket_mark_conflict`, `bucket_mark_unknown`. `result = conflict` is used when a counter or the state changed concurrently.
- Metrics snapshot keys: `path_no_data`, `path_gc_wait`, `path_gc`, `path_bucket_deleted`, `gc_state_deleted`, `gc_counter_deleted`, `gc_counter_conflict`, `bucket_marked_deleted`. `gc_state_deleted` and `gc_counter_deleted` are incremented only by GC jobs that end with `result = committed`; keys removed by a GC job that stopped early appear only in that job's `counters_deleted`.
- `reconcile` prints one `reconcile_purge` line per due bucket:

  ```json
  {"ts":"...","event":"reconcile_purge","dry_run":false,"tenant":"","bucket_instance":"...","deleted_day":123,"state_oids":2,"counter_oids":2,"schedule_oids":1,"removed":5,"errors":0,"purged":true}
  ```

  `state_oids`, `counter_oids` and `schedule_oids` are the OIDs found; `removed` counts successful removals (0 in dry-run); `errors` counts failed removals and a failed `PURGED` update; `purged` is true only when the control became `PURGED`. The `reconcile_summary` line includes `deleted_buckets`, `purge_due_buckets`, `purged_buckets` and `removed_oids`, followed by `counter_pages` and `state_pages`.

## 7. Observability, Logging, and Drop Reasons

Structured JSON logs are emitted on stdout:
- Job logs contain `event: "job"` with explicit `level` (`info`, `warn`, or `error`).
- Diagnostic events contain `event: "diag"` for low-level RADOS or scheduler anomalies.
- `drop_reason` values include:
  - `control_error`, `control_missing`, `control_resharding`
  - `stale_shard_version`, `bad_shard`, `shard_mismatch`
  - `state_read`, `state_corrupt`, `state_write`
  - `counter`, `clock_regression`, `cas_unknown`, `cas_unknown_not_applied`, `overflow`, `score_invalid`
  - `discover_rpc`, `discover_no_snapshot`
  - `discover_<OUTCOME>`: DISCOVER returned an outcome other than `DISCOVERED` or `NOT_FOUND` (and not bucket-not-found);
    `<OUTCOME>` is the upper-case transition protocol name, one of `COMPLETED`, `ALREADY_IN_TARGET`, `STALE`, `BUSY`,
    `OVERLOADED`, `RETRYABLE`, `UNKNOWN`, `INVALID_REQUEST`, `UNSUPPORTED`, `INTERNAL_ERROR`, `SHUTTING_DOWN`
    (for example `discover_RETRYABLE`)
  - `schedule_insert`, `rados_permanent`
  - `gc_counter_delete`, `gc_counter_unknown`, `control_write`, `bucket_mark_conflict`, `bucket_mark_unknown`
  - `transition_lane_canceled`, `transition_day_changed`
  - `discover_breaker_open`, `transition_breaker_open`

- Job log keys:
  - `lease_requeued` (bool): true when the PENDING lease was shortened after a terminal transient error.
  - `lane_wait_ms` (int or null): time spent waiting in milliseconds for a slot in the transition lane.
  - `drop_detail` (string): raw error message or RPC mismatch reason for dropped jobs (e.g. `discover_rpc`), truncated to at most 200 bytes valid UTF-8.

- Drop log summary (`drop_summary` event):
  Periodic summary emitted every `drop_log_interval_ms` and at daemon shutdown for each drop reason that occurred during the interval:
  ```json
  {"ts":"...","event":"drop_summary","level":"warn","drop_reason":"discover_rpc","interval_ms":60000,"logged":20,"suppressed":100}
  ```
  Every dropped job in run mode is either logged once individually or counted once in `suppressed` (ABI4); non-dropped jobs are always logged in full (ABI5).

- Metrics snapshot keys:
  - `schedule_oid_listings`: cumulative count of schedule pool listings performed by the scheduler.
  - `schedule_due_oids`: current number of due schedule OIDs held in the scheduler's cached due set.
  - `transition_lane_queued`: number of tasks currently waiting in the transition lane buffer.
  - `transition_lane_active`: number of tasks currently executing in the transition lane.
  - `transition_requeued`: cumulative count of leases shortened on terminal transient errors.
  - `pending_cache_hits`: cumulative count of jobs deferred early via the in-process pending negative cache.
  - `discover_rpc_calls`: cumulative count of RPC calls made to `transitiond` for DISCOVER.
  - `breaker_open`: gauge (0 or 1) indicating if the circuit breaker is currently open.
  - `breaker_opens`: cumulative count of times the circuit breaker tripped open.
  - `breaker_rejected`: cumulative count of jobs rejected immediately due to open circuit breaker.
  - `holdoff_skipped`: cumulative count of scheduler candidate jobs skipped due to active holdoff.
  - `holdoff_entries`: current number of entries stored in the holdoff table.
  - `holdoff_full`: cumulative count of times holdoff table capacity was exceeded.
  - `dispatch_throttled`: cumulative count of times scheduler dispatch was throttled by the rate limiter.
  - `job_log_suppressed`: cumulative count of dropped job log lines suppressed by the log limiter.
  - `schedule_oid_foreign`: cumulative count of schedule OIDs skipped because their shard `S mod agent_shard_count != agent_shard_index`.
  - `schedule_oid_removed`: cumulative count of empty closed-day schedule OIDs successfully removed from the schedule pool.
  - `schedule_reap_enqueued`: cumulative count of empty schedule OIDs accepted into the background reap queue.
  - `schedule_reap_queue_full`: cumulative count of empty schedule OIDs dropped from enqueueing because the reap queue was full.
  - `schedule_reap_pending`: current number of empty schedule OIDs waiting in the reap queue or in-flight in reap workers.
  - `schedule_reap_version_mismatch`: cumulative count of OID removals aborted because concurrent hint insertions changed the OID version.
  - `schedule_reap_errors`: cumulative count of transient or permanent RADOS errors during background OID removal.

- Daemon startup log:
  The `startup` log event includes the resolved dispatch guard configuration parameters (`dispatch_rate_per_sec`, `transitiond_breaker_failures`, `holdoff_max_entries`, `drop_log_full_per_interval`) and scheduler scale parameters (`agent_shard_count`, `agent_shard_index`, `scheduler_scan_concurrency`, `schedule_reap_workers`, `schedule_reap_ops_per_sec`).

## 8. Known Limitations

Per design specifications (PLAN_v1 §23 and GC PLAN_v1 §20 and ingress PLAN_v4 §2.1):

1. **Revive vs GC State CAS Race**: If an object is recreated and revived via CAS after GC has already deleted some counter keys, access counts from the old lifecycle prior to deletion are lost; `last_cnt` self-adjusts on the subsequent evaluation cycle.
2. **Ingress Unknown Outcome during GC**: If an ingress counter write has an unknown outcome while GC removes all keys of that chunk, the unconfirmed delta may be reapplied to a future lifecycle of the key.
3. **Retired Ingress Counters**: Counters belonging to ingress IDs that are no longer listed in `ingress_ids_file` cannot be garbage collected per object (they are only purged at the bucket level during bucket purge).
4. **Bucket Purge Requires Reconciler**: Buckets are only purged when `reconcile` is invoked (manually or via cron); the bucket control object is retained permanently as a marker.
5. **Ingress Control Cache Invalidation**: Ingress caches bucket control for its process lifetime; if an ingress worker holds an `ACTIVE` cache entry for a deleted bucket, an in-memory batch could create a counter after purge.
6. **Discover Bucket-Not-Found Dependency**: Bucket deletion detection depends on `get_bucket` using the `bucket_name` stored in bucket control; bucket renaming via admin tools is out of scope.
7. **Promotion Delay**: Objects returning to a higher tier (e.g. `COLD` $\to$ `STANDARD`) require at least one closed evaluation day to elapse before being promoted (intended behavior).
8. **Full Schedule Scan**: In `once` mode, the scheduler lists all OIDs in the schedule pool on every pass. In `run` mode, listing is amortized using the cached due OID set (see limitation 28).
9. **Late Hints on Closed OID Removal**: Removing an empty closed-day schedule OID is not atomic with ingress hint writes; any hint arriving concurrently between read and delete may be lost and will be recovered by `reconcile`.
10. **Clock Skew Sensitivity**: Clock skew larger than `close_grace_ms` will cause accesses to be processed in a later evaluation cycle or recovered by `reconcile`.
11. **Mode Change Requires Restart**: Changing `tiering.mode` requires an administrative restart of all ingress and agent services; mode skew is not dynamically checked.
12. **Cross-Day Counter Ingestion**: Counters read during worker execution may include accesses occurring during the currently open day; these accesses are incorporated one day earlier into the EWMA score.
13. **Multiple Instance Redundancy**: Multiple agent instances can run concurrently without corruption due to CAS fences, but they will perform redundant evaluations as schedule sharding is not implemented in v1.
14. **Transition Exceeding Lease**: If an RGW native transition operation takes longer than `lease_ms`, another worker may resume the transition. The RADOS compare-and-swap fence prevents corruption, but redundant I/O may occur.
15. **Versioning Semantics for Non-Versioned GET**: GET requests without an explicit `versionId` on versioned buckets record the version ID returned by RGW (observed behavior documented in O-01).
16. **Bucket IDs that extend another bucket ID**: Bucket control objects live in the dedicated control pool, and every OID kind in the state, counter and schedule pools has a fixed number of numeric tokens after the bucket instance ID. A bucket instance ID that equals another one followed by `.<number>.<number>` therefore never shares a RADOS object with it, and `reconcile` purge matches only OIDs with the exact token count of their kind.
17. **GC metrics count committed jobs only**: `gc_counter_deleted` and `gc_state_deleted` are incremented only when a GC job commits; counter keys removed by a GC job that stopped early (conflict or error) are visible only in that job's `counters_deleted` log field.
18. **Copy source is not an access**: CopyObject records an access only for the destination object; UploadPartCopy records nothing. Reading the source object is not counted: the Lua `Request.CopyFrom` table exposes only the source bucket name, not the bucket instance ID that access events require, and it is absent for UploadPartCopy (`docs/PLANS/ingress/PLAN_v4.md` D3).
19. **Browser-form POST uploads are not tracked**: `post_obj` requests are not counted, because RGW does not expose the version ID of the new object to Lua for POST uploads. Such objects enter tiering only after their first counted access (GET, PUT, CopyObject destination or CompleteMultipartUpload).
20. **Deletes are not access events**: DeleteObject, DeleteObjects and delete markers produce no event. Removed objects and versions are detected at their next evaluation, when `DISCOVER` returns `NOT_FOUND`, and are then garbage collected (§6.1). Objects removed by lifecycle expiration or `radosgw-admin` follow the same path; until then their state and counters remain.
21. **Overwrites continue the existing state**: A PUT, CopyObject or CompleteMultipartUpload that overwrites the same key in an unversioned bucket, or the null version, adds to the existing counter and tiering state; the state is not reset. In versioning-enabled buckets each write creates a new version and therefore a new storage key.
22. **Late CopyObject failures can be counted**: For large copies RGW may send the `200 OK` status before the copy finishes (`rgw_copy_obj_progress`). If the copy fails afterwards, the Lua postrequest still sees status 200 and one event is recorded for the destination key. If the destination does not exist, `DISCOVER` returns `NOT_FOUND` and the counter is garbage collected; otherwise one extra access is counted.
23. **Process checks use /proc/<pid>/exe**: Process checks in the integration harness use the basename of /proc/<pid>/exe; pgrep -x cannot match names longer than 15 characters.
24. **Out-of-date design notes**: docs/week-5/ingress-architecture.md and the slide 06_rados_omap.svg still show Bucket Control in the state pool; the code and src/ingress/protocol.md are authoritative.
25. **Parallel GC Counter Deletion Partial Conflicts**: GC deletes counter keys across ingress IDs in parallel. If one counter key conflicts (ingress wrote concurrently) while other keys match the snapshot, the matching keys are still deleted. A subsequent evaluation cycle for this object will observe `tot < last_cnt` and take the interrupted-GC recovery path.
26. **Process-Local Pending Negative Cache**: The negative cache for pending leases is maintained in-process memory only; concurrent agent instances do not share the cache.
27. **Shared Daemon Threads for DISCOVER and TRANSITION**: `rgw-tier-transitiond` worker threads serve both DISCOVER and TRANSITION requests without separation. Set `transition_lane_size` to at most `worker_threads - 1` (or ensure the sum across agents stays below `worker_threads`) to prevent transitions from starving DISCOVER requests.
28. **Late Schedule OID Re-creation**: In `run` mode, if an empty schedule OID of an already closed day is removed and later re-created (e.g. by a late ingress hint or manual write), it will only be observed on the next schedule pool listing (typically when `closed_day` advances, or after `scheduler_relist_interval_ms` when it is non-zero).
29. **Reconcile Paged Values and Partial Group Skip**: Counter and state values in `reconcile` are read from paged chunks. If a counter changes or is deleted by GC after its page is fetched, it is not re-read, potentially generating a redundant hint (harmless) or deferring an un-hinted key to a later run. Furthermore, any `ReadPage` error other than a context error, including a transient error and an invalid counter value, increments `errors` and skips the remainder of that group for the current run; the skipped keys are handled by a later run.
30. **OID Splitting Token Convention**: Splitting counter and state OIDs relies on counting fixed numeric tokens from the right, assuming bucket tenants do not contain `.` characters.
31. **Circuit Breaker Tracks Transitiond Only**: The circuit breaker monitors failures from `rgw-tier-transitiond` RPC calls. It does not monitor or trip on RADOS errors (e.g. OSD or monitor timeouts).
32. **Breaker Disables All Paths While Open**: When the circuit breaker is open, all jobs dispatched or handled by workers are dropped early (`discover_breaker_open`), including paths that would not make transitiond RPC calls (such as `k0` same-day re-evaluation, `no_data`, and tombstone GC when counters match).
33. **In-Memory Guard State**: Circuit breaker and holdoff backoff states are maintained in-memory only and reset if the daemon restarts.
34. **Lazy Breaker Gauge Clearance**: The `breaker_open` metric gauge returns to `0` only on the subsequent inspection after the expiration time has elapsed.
35. **Repeated Logging of Defer Pending**: Jobs in `defer_pending` status (such as active leases awaiting expiration) are re-evaluated on subsequent scheduler ticks and logged each time rather than being suppressed by the dropped-log limiter.
36. **Full Schedule Listing Overhead with Sharding**: Every agent shard lists the entire `tiering-schedule` pool and filters OIDs in memory; listing cost is multiplied by the number of shards $N$.
37. **Bucket Shards Below Agent Shard Count**: If a bucket has `num_shards < agent_shard_count`, some agent instances will have no work for that bucket.
38. **Reaper Queue Volatility on Restart**: In-memory reap queue entries are lost when the agent restarts; un-reaped empty OIDs are rediscovered and re-queued on the next schedule pool listing.
39. **Pipelined Scan Window Freshness**: Prefetched page reads in a scan window of size $K$ may observe data up to $K$ OIDs older; keys inserted into an OID after its prefetch read are observed on the subsequent tick.
40. **First Evaluation Attributes All Accesses to Its Schedule Day**: Without live state, the Worker decays the whole `delta` from the schedule day of the job it is processing, and the Scheduler processes the oldest day first. If a new object is accessed again on later days before a delayed first evaluation, those later accesses are decayed too much and the object can move to a colder tier early; it stays there until a later access triggers a new evaluation (worker-first-eval PLAN_v1 D4).
