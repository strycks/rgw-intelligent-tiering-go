# RGW Tiering Access Ingress Service (v3)

The Ingress service is a standalone daemon running on each Ceph RGW node.
It receives non-blocking `AF_UNIX` datagram access events from the Lua/C sender module inside RGW,
aggregates access counts in-memory per object identity via worker-owned hash partitions, and flushes
cumulative absolute counters and daily schedule hints into dedicated replicated RADOS OMAP pools.

---

## 1. Architecture

```text
RGW Process (Lua postrequest -> C sender)
   |
   | non-blocking AF_UNIX datagram (Wire v1: AccessEventV1)
   v
[ Ingress Receiver Loop ]
   |
   | Storage key K: null -> object_name; version -> object_name || 0xFF || version_id
   | Worker hash = DJB32(T || "." || B || "." || K) % W
   v
[ Worker i: Counter Goroutine ]
   - Exclusively owns active_delta[ObjectID]
   - Atomically transfers map ownership to flushQueue[i] upon interval or memory cap
   v
[ Worker i: Flush Goroutine ]
   - Dequeues frozen batch from flushQueue[i]
   - Resolves Bucket Control from BucketControlCache (lazy load / auto-bootstrap on cache miss)
   - Groups keys by full counter destination OID: T.B.V.I.S (S = DJB32(K) % M)
   - Chunks keys by batch_max_keys and batch_max_bytes
   - Reads existing totals from Ceph OMAP (absent -> 0)
   - Prepares new totals = existing + delta (checked addition preventing overflow)
   - Writes counter totals via atomic Compare-And-Swap (omap_cmp2 asserting expected old totals)
   - On CAS mismatch (conflict with GC deletion or concurrent writer), re-reads existing totals and retries up to counter_cas_conflict_max_attempts
   - Upserts daily evaluation hint into schedule pool OID D.T.B.V.S (D = UTC epoch day)
```

---

## 2. Building and Testing

### 2.1. Pure Unit Tests and Race Detector (No Ceph cluster required)

```sh
cd src/ingress/service
go test -v ./...
go test -race ./...
go vet ./...
```

### 2.2. Production Binary Build (Requires Ceph librados C headers and library)

```sh
go build -tags librados -o /tmp/rgw-tiering-ingress ./cmd/rgw-tiering-ingress
```

---

## 3. Configuration and Operation

Run the service with a strict JSON configuration file:

```sh
/tmp/rgw-tiering-ingress --config /etc/rgw-tiering/config.json
```

Refer to `config.example.json` for all available parameters.
The daemon requires an exclusive local process lock on `lock_path` and reads a persistent node ID (1..4294967295) from `ingress_id_file`.

### 3.1. Namespace and Global Mode (`tiering.mode`)

`control_pool` (default `tiering-control`) must differ from `state_pool`, `counter_pool` and `schedule_pool`; the startup line prints it as `ControlPool`.

The configuration parameter `base_namespace` (default: `"tiering-v1"`, regex `^[a-z0-9][a-z0-9-]{0,62}$`) defines the namespace root.
At startup, the ingress service reads the global record `tiering.mode` from the state pool (`tiering-state`) under namespace `""` (root) and key `"day_seconds"` **exactly once**:
- The effective namespace used for all four RADOS pools (`tiering-state`, `tiering-control`, `tiering-cnt`, `tiering-schedule`) is derived as:
  `<base_namespace>-d<day_seconds>` (e.g. `tiering-v1-d60` or `tiering-v1-d86400`).
- Changing the mode requires an administrative update (`agent mode set`) followed by restarting all ingress and agent daemons.

#### Startup Mode Error Handling Table (PLAN_v1 §5.1)

| Error Condition | Behavior | Exit Code |
|---|---|:---:|
| `tiering.mode` object absent (ENOENT) | Uses fallback `day_seconds = 86400` (production default) | 0 |
| `tiering.mode` object present but `day_seconds` key absent | Aborts startup with corrupt mode error (`ErrModeCorrupt`) | 2 |
| `day_seconds` value not a canonical integer in 1..86400 | Aborts startup with corrupt mode error (`ErrModeCorrupt`) | 2 |
| Any other RADOS read error | Aborts startup immediately; there is no retry | 1 |

### 3.2. Deleted Buckets Handling and CAS Migration

- **Deleted Buckets**: When bucket control status is `DELETED` or `PURGED`, the bucket is permanently removed or pending purge. Ingress drops access event deltas for such buckets (`control_deleted_bucket`, `dropped_deltas_deleted_bucket`) and continues normal operation without parking the worker or failing the service.
- **CAS Decision Supersession**: The earlier "no CAS" decision in `docs/PLANS/ingress/PLAN_v3.md` §14 assumed counters would never be deleted. To enable safe garbage collection of deleted object counters without resurrecting deleted keys, `docs/PLANS/gc/PLAN_v1.md` (Decisions D1–D2) replaces blind `SetOmap` with compare-and-swap (`CASCounters` using `omap_cmp2`).

---

## 4. Bounded Retries and Fault Handling (v3 Sections 26 & 27)

All retries are strictly bounded by both maximum attempt counts and monotonic elapsed time limits:

| Phase | Setting (Attempts / Max Elapsed) | Behavior on Exhaustion |
|---|---|---|
| Counter Handoff | `handoff_max_attempts` (5) / `handoff_max_elapsed_ms` (10s) | Checks budget before attempt. Drops active map on exhaustion with saturating delta accounting (`dropped_delta_handoff`), decrements active gauges, allocates clean map |
| Control Resolution | `control_max_attempts` (5) / `control_max_elapsed_ms` (10s) | Shared budget covers all 4 backend phases (Read, Create, Readback, Repair). Every backend call consumes 1 attempt. Followers wait with their own remaining budget. Drops deltas of unresolvable bucket (`dropped_delta_control`), continues processing other buckets |
| Counter Read | `counter_read_max_attempts` (5) / `counter_read_max_elapsed_ms` (10s) | Drops unread chunk (`dropped_delta_read`), does not write counter/schedule, continues to next chunk |
| Counter CAS (Conflict / Mismatch) | `counter_cas_conflict_max_attempts` (5) | On CAS mismatch (`ErrCASConflict`), re-reads existing totals and recalculates new totals. If exhausted, drops chunk delta (`dropped_delta_conflict`), increments `set_conflict_retry_exhausted`, decrements `pending_prepared_chunks`, continues to next chunk |
| Counter CAS (Confirmed Not-Applied) | `counter_set_max_attempts` (5) / `counter_set_max_elapsed_ms` (10s) | Retries with backoff. If exhausted, drops chunk delta (`dropped_delta_set`), decrements `pending_prepared_chunks`, continues to next chunk |
| Counter CAS (Unknown Outcome) | Fails immediately (no blind retry) | Increments `set_unknown` and `unresolved_delta`. Reads back OMAP to classify: if prepared values match, records `set_unknown_applied` and `ghost_commits`; if old values match, records `set_unknown_not_applied`; if values differ from both, records `set_unknown_conflict`. Marks service unhealthy (`ready_state=0`), parks worker without dequeueing further batches, retains `pending_prepared_chunks` |
| Schedule Upsert | `schedule_max_attempts` (3) / `schedule_max_elapsed_ms` (10s) | Records `schedule_missing`, completes chunk (committed counter delta is never undone or marked lost) |

---

## 5. Cancellation and Shutdown Loss Accounting (v3 Section 27)

### 5.1. Cancellation Semantics (Section 27.2)
- Context cancellation is checked at entry to `FlushBatch`, before dequeueing/starting a batch, before each bucket/chunk, and before backend calls.
- Cancellation stops starting new operations; it never denies or rolls back operations that have already completed.
- If context is canceled after `SetCounters` succeeds but before `UpsertSchedule`, the counter delta remains recorded as `committed_counter_delta` (never marked lost), and `schedule_missing` is incremented.
- If a write has unknown outcome (e.g. timeout during `SetCounters`), it is accounted to `unresolved_delta` separately; it is neither committed nor marked dropped.

### 5.2. Shutdown Loss Accounting by Owner and Phase (Section 27.3)
- **Receiver Queue**: Leftover events remaining in worker event channels after receiver join represent admitted but unaggregated accesses. Each is counted as 1 unpersisted delta in `shutdown_dropped_delta`.
- **Counter Worker Active Map**: When cancelled via normal `ctx.Done()`, active map deltas are drained to `shutdown_dropped_delta`, while `active_keys` and `active_identity_bytes` gauges decrement cleanly back to 0.
- **Queued Frozen Batches**: When cancelled, queued batches in `flushQueue` are dequeued and drained to `shutdown_dropped_delta`.
- **Saturating Arithmetic**: All delta metrics use checked/saturating 64-bit addition (`atomicAddSaturating`) to prevent overflow or wrap-around.
- **No WAL Guarantee**: Ingress does not implement a Write-Ahead Log. Admitted access counts in RAM that have not been durably committed to RADOS OMAP will be lost if process shutdown exceeds `shutdown_grace_ms` or the node crashes.

### 5.3. Parked Worker Lifecycle and Fatal Error Handling (Section 28.2, 28.3)
- **Permanent Errors & Corrupt Control**: When encountering `ErrPermanent`, `ErrControlCorrupt`, or unproven write outcomes (`ErrUnknownOutcome`), the worker marks the daemon unhealthy (`ready_state=0`) and parks immediately. It does NOT retry, does NOT drop-and-continue, and does NOT dequeue subsequent batches during grace.
- **Operator Remediation & Restart**: A parked worker does not automatically resume. The operator must remediate the underlying issue (e.g. correct bucket control schema or fix storage permissions) and restart the ingress daemon.
- **Shutdown Cleanup of Parked State**: During shutdown cancellation, parked workers unblock, release held gauges (`pending_prepared_chunks`), account only confirmed-unwritten deltas from their pending batch into `shutdown_dropped_delta` exactly once, and drain all remaining queued batches from `flushQueue` until closed by the producer.
- **Safe Jitter & Backoff Arithmetic**: Exponential backoff doubling is capped before multiplication, and random jitter is bounded via safe integer arithmetic (`spread = cur / 5`, saturating addition clamped to `max_backoff` and remaining budget) preventing intermediate integer overflow.

---

## 6. Shutdown Contract and Lifecycle

Shutdown executes sequentially:
1. `SetReadyState(false)`.
2. Close socket listener and await complete termination of receiver goroutine (preventing send-on-closed panics).
3. Close worker event channels to signal counter workers to drain.
4. Counter workers perform bounded handoff to flush queues and close flush queues upon exit.
5. Flush workers finish pending batches or wait in parked state if a permanent/unknown error was encountered.
6. Await worker join within `shutdown_grace_ms`. If deadline expires, context cancellation stops new work and signals parked workers to exit.
7. Unpersisted deltas are accounted by owner into `shutdown_dropped_delta`.
8. Store handles (`st.Close()`) are closed ONLY after all workers have joined cleanly (`workers_joined=true`). If cancellation fails to join workers within a safety margin, store close is bypassed to avoid corrupting live native C handles.
9. Process flock (`lock_path`) is released strictly AFTER store closure completes.

---

## 7. RADOS Backend Architecture (go-ceph / Section 29)

### 7.1. Upstream go-ceph Driver
The production storage backend uses official upstream `github.com/ceph/go-ceph/rados` (pinned to `v0.38.0`, supporting Ceph Reef v18.2.5). All custom C librados wrappers, manual `malloc`/`free`, and raw C string/array pointer juggling have been removed from the service.
- **Prerequisites**: Go 1.24+ and Ceph librados headers/shared libraries (`librados-dev` / `librados2`).
- **Build Tag**: The backend is guarded behind the `librados` build tag (`go build -tags librados ...`). When built without the tag, a stub fails fast informing operators that native storage is not compiled in.

### 7.2. Atomic Compound Operations
Every RADOS backend call is executed as a single compound atomic operation on the target object via `rados.CreateReadOp()` or `rados.CreateWriteOp()`, strictly released via `defer op.Release()`:
1. `ReadBucketControl`: Single `ReadOp.GetOmapValuesByKeys` for the 5 required fields (`bucket_name`, `shard_version`, `num_shards`, `reshard_status`, `target_num_shards`).
2. `CreateBucketControlExclusive`: Single `WriteOp.Create(rados.CreateExclusive)` + `SetOmap` (all 5 bootstrap defaults).
3. `RepairBucketName`: Single `WriteOp.AssertExists()` + `SetOmap` (updating `bucket_name` only; fail if control missing).
4. `ReadCounters`: Single `ReadOp.GetOmapValuesByKeys(keys)`. If object is absent (`ENOENT`), returns baseline 0 for all keys.
5. `CASCounters`: Single `WriteOp.Create(rados.CreateIdempotent)` + `omap_cmp2` assertions on existing values + `SetOmap` (updating cumulative totals atomically).
6. `UpsertSchedule`: Single `WriteOp.Create(rados.CreateIdempotent)` + `SetOmap` (writing daily schedule markers ASCII `"1"`).

### 7.3. Contextual Error Classification and Fail-Closed Policy (Section 29.5 & 29.6)
Errors are classified contextually by operation phase rather than applying a blanket errno interpretation:
- **Control Read ENOENT**: Object absent -> triggers exclusive bootstrap.
- **Counter Read ENOENT**: Object absent -> returns baseline 0 for all requested keys without error.
- **Name Repair ENOENT**: Assert-exists failed (control deleted between read and repair) -> normalized to `ErrPermanent` (wrapped `ErrObjectNotFound`) -> marks unhealthy and parks worker.
- **Bootstrap EEXIST**: Concurrent creation race -> triggers readback of authoritative record.
- **Corrupt Control Schema**: Missing required fields or out-of-range shard numbers -> `ErrControlCorrupt` (wrapped `ErrPermanent`) -> marks unhealthy and parks worker.
- **Unproven Write Fallback**: Timeouts or unconfirmed writes -> `ErrUnknownOutcome` -> worker parks retaining prepared gauge.
- **Unclassified Errors**: Any non-nil, non-canceled, non-transient error from the backend fails closed immediately. Flush worker transitions to parked, marks `ready_state=0`, logs `worker parked: worker=%d phase=%s class=unclassified cause=%v action=await_shutdown_restart`, and awaits shutdown without silent loss or healthy continuation.
- Errno values are extracted from go-ceph errors with radosop.Errno (ErrorCode() and syscall.Errno), so the classification applies to real librados errors.

### 7.4. Native Resource Lifecycle
Fixed `rados.IOContext` handles are allocated at startup (dedicated counter and schedule handles per worker, plus dedicated bucket control handles). Operations are synchronous and respect context cancellation prior to submission. On graceful shutdown, all workers join cleanly before `Destroy()` on IOContext handles and `Shutdown()` on the cluster connection are invoked, followed by releasing the process flock.
