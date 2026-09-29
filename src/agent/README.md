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
2. **Worker**: The Worker sums cumulative counters over **every ingress ID listed in `ingress_ids_file`, including retired IDs** (removing a retired ID loses its counted accesses and can make totals go backwards). With `k = today − last_eval_day` whole days since the last evaluation and `delta = tot − last_cnt` accesses counted since then, the score is updated once: `S = alpha·delta + (1−alpha)^k · S_prev`. The whole delta is attributed to `today`; the `k−1` days in between are treated as zero-access days.
3. **Fenced Transitions**: When a transition is needed, the worker atomically transitions the state to `PENDING` with an expiration lease via RADOS CAS (Compare-And-Swap). It then calls `rgw-tier-transitiond` via Unix Domain Socket RPC. Upon completion, it commits the new target tier and calculates `next_eval_day`.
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
  "counter_pool": "tiering-cnt",
  "schedule_pool": "tiering-schedule",
  "base_namespace": "tiering-v1",
  "ingress_ids_file": "/var/run/rgw-tiering/ingress-ids",
  "transition_socket": "/var/run/rgw-tiering/transition.sock",
  "transition_dial_timeout_ms": 5000,
  "discover_rpc_timeout_ms": 10000,
  "transition_rpc_timeout_ms": 1800000,
  "lease_ms": 3600000,
  "transition_max_attempts": 3,
  "retry_base_ms": 200,
  "retry_max_ms": 5000,
  "worker_count": 2,
  "queue_capacity": 64,
  "scheduler_tick_ms": 60000,
  "schedule_page_size": 256,
  "close_grace_ms": 600000,
  "reconcile_ops_per_sec": 100,
  "metrics_interval_ms": 10000,
  "shutdown_grace_ms": 30000,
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

Scans counter OMAP keys across ingress IDs, charges rate limits, and repairs missing schedule hints. In addition, when buckets have been marked `DELETED` in bucket control for at least `gc_after_days`, `reconcile` purges all orphaned state, counter, and schedule OIDs for the bucket and marks it `PURGED`:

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

The agent implements automatic garbage collection for deleted objects and deleted buckets to reclaim OMAP storage across RADOS pools (`tiering-state`, `tiering-cnt`, `tiering-schedule`).

### 6.1. Deleted Object Lifecycle

1. **Tombstone Creation**: When object evaluation or transition encounter `NOT_FOUND` from `DISCOVER` (with `error_code != -2002`), the worker converts the state into a tombstone: `deleted = true`, `score = 0.0`, `last_eval_day = today`, `last_cnt = tot`, and `next_eval_day = gc_day`.
   The GC due day is calculated as:
   $$\text{gc\_day} = \text{today} + \max(1, \text{gc\_after\_days}) + (\text{DJB32}(K) \pmod{\max(1, \text{gc\_spread\_days})})$$
   A schedule hint is inserted for `gc_day`.
2. **GC Due Evaluation**: When the scheduler emits a job for `gc_day` after the day is closed, the worker evaluates the tombstone:
   - **`tot > last_cnt`**: New accesses occurred. The worker runs `DISCOVER`. If the object exists, it is revived (`deleted = false`); if not found, the tombstone is refreshed with new `last_cnt` and a new `gc_day`.
   - **`tot == last_cnt`**: No new accesses. The worker executes `gcCollect`: deletes each present counter via atomic `cmp-delete` (`omap_cmp2` + `omap_rm_keys`), deletes the state via atomic CAS-delete (`omap_cmp2` + `omap_rm_keys`), and removes the schedule entry (`path: "gc"`).
   - **`tot < last_cnt`**: Access counts dropped (e.g. partial crash recovery or clock anomaly). The worker runs `DISCOVER`. If not found, it proceeds with `gcCollect`; if bucket not found, it marks the bucket `DELETED`; if found, it revives the object.
   - **`today < next_eval_day` or manual `eval` ($D = -1$)**: Follows path `gc_wait`, preserving state and schedule without pruning.
3. **Orphaned Schedule Cleanup**: If a schedule entry is evaluated where the state is absent and `tot == 0`, the worker follows path `no_data` and removes the schedule entry.

### 6.2. Deleted Bucket Lifecycle

1. **Bucket Deletion Detection**: When `DISCOVER` returns `NOT_FOUND` with `error_code = -2002` (`ErrorCodeNoSuchBucket`), the worker marks the bucket control status from `ACTIVE` to `DELETED` with `deleted_day = today`.
2. **Fast-Drop in Workers and Ingress**: Subsequent jobs for this bucket follow path `bucket_deleted` (schedule entries removed without calling `DISCOVER`). Ingress drops access events for `DELETED` or `PURGED` buckets without parking.
3. **Reconciler Purge**: When `reconcile` runs, if $\text{today} \ge \text{deleted\_day} + \text{gc\_after\_days}$, all surviving OIDs belonging to the bucket (in order: schedule, counter, state) are removed. If all removals succeed without error, control status is updated to `PURGED`. The control object itself is retained as a tombstone marker.

### 6.3. Configuration Parameters

- `gc_after_days` (integer, default 7, range 1..365): Minimum days a tombstone or deleted bucket marker must age before it is eligible for garbage collection or purge.
- `gc_spread_days` (integer, default 3, range 1..30): Window of days across which tombstone GC due days are hashed to avoid thundering-herd I/O spikes.

### 6.4. Observability and Metrics

- **Job Paths**: `gc`, `gc_wait`, `no_data`, `bucket_deleted`.
- **Drop / Conflict Reasons**: `stale_deleted`, `stale_generation`, `cas_failed`, `cas_mismatch`.
- **Metrics**:
  - `agent_gc_total`: Total successful GC completions.
  - `agent_gc_counters_deleted_total`: Total counter keys deleted by GC.
  - `agent_gc_state_deleted_total`: Total state records deleted by GC.
  - `agent_gc_conflicts_total`: Total CAS/cmp conflicts encountered during GC.
  - `agent_gc_bucket_purged_total`: Total buckets successfully purged by reconciler.

## 7. Observability, Logging, and Drop Reasons

Structured JSON logs are emitted on stdout:
- Job logs contain `event: "job"` with explicit `level` (`info`, `warn`, or `error`).
- Diagnostic events contain `event: "diag"` for low-level RADOS or scheduler anomalies.
- `drop_reason` values include:
  - `control_error`, `control_missing`, `control_resharding`
  - `stale_shard_version`, `bad_shard`, `shard_mismatch`
  - `state_read`, `state_corrupt`, `state_write`
  - `counter`, `clock_regression`, `cas_unknown`, `overflow`
  - `discover_not_found`, `discover_transient`, `discover_permanent`, `discover_unknown`
  - `schedule_insert`, `rados_permanent`
  - `stale_deleted`, `stale_generation`, `cas_failed`, `cas_mismatch`

## 8. Known Limitations

Per design specifications (PLAN_v1 §23 and GC PLAN_v1 §20):

1. **Revive vs GC State CAS Race**: If an object is recreated and revived via CAS after GC has already deleted some counter keys, access counts from the old lifecycle prior to deletion are lost; `last_cnt` self-adjusts on the subsequent evaluation cycle.
2. **Ingress Unknown Outcome during GC**: If an ingress counter write has an unknown outcome while GC removes all keys of that chunk, the unconfirmed delta may be reapplied to a future lifecycle of the key.
3. **Retired Ingress Counters**: Counters belonging to ingress IDs that are no longer listed in `ingress_ids_file` cannot be garbage collected per object (they are only purged at the bucket level during bucket purge).
4. **Bucket Purge Requires Reconciler**: Buckets are only purged when `reconcile` is invoked (manually or via cron); the bucket control object is retained permanently as a marker.
5. **Ingress Control Cache Invalidation**: Ingress caches bucket control for its process lifetime; if an ingress worker holds an `ACTIVE` cache entry for a deleted bucket, an in-memory batch could create a counter after purge.
6. **Discover Bucket-Not-Found Dependency**: Bucket deletion detection depends on `get_bucket` using the `bucket_name` stored in bucket control; bucket renaming via admin tools is out of scope.
7. **Promotion Delay**: Objects returning to a higher tier (e.g. `COLD` $\to$ `STANDARD`) require at least one closed evaluation day to elapse before being promoted (intended behavior).
8. **Full Schedule Scan**: The scheduler lists all OIDs in the schedule pool on every tick.
9. **Late Hints on Closed OID Removal**: Removing an empty closed-day schedule OID is not atomic with ingress hint writes; any hint arriving concurrently between read and delete may be lost and will be recovered by `reconcile`.
10. **Clock Skew Sensitivity**: Clock skew larger than `close_grace_ms` will cause accesses to be processed in a later evaluation cycle or recovered by `reconcile`.
11. **Mode Change Requires Restart**: Changing `tiering.mode` requires an administrative restart of all ingress and agent services; mode skew is not dynamically checked.
12. **Cross-Day Counter Ingestion**: Counters read during worker execution may include accesses occurring during the currently open day; these accesses are incorporated one day earlier into the EWMA score.
13. **Multiple Instance Redundancy**: Multiple agent instances can run concurrently without corruption due to CAS fences, but they will perform redundant evaluations as schedule sharding is not implemented in v1.
14. **Transition Exceeding Lease**: If an RGW native transition operation takes longer than `lease_ms`, another worker may resume the transition. The RADOS compare-and-swap fence prevents corruption, but redundant I/O may occur.
15. **Versioning Semantics for Non-Versioned GET**: GET requests without an explicit `versionId` on versioned buckets record the version ID returned by RGW (observed behavior documented in O-01).
