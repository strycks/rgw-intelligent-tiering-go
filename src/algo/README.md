# RGW Tiering Algorithm Simulator (`rgw-tiering-sim`)

A high-performance offline trace simulator and parameter tuning toolkit for the Ceph RGW Intelligent Storage Tiering Agent.

## Overview

The simulator reproduces the exact discrete EWMA scoring and multi-tier scheduling semantics implemented in `src/agent`, enabling:
1. **Mathematical Lower Bound Calculation (OPT)** via dynamic programming (Viterbi algorithm with forward-looking oracle).
2. **Fast 2D Grid & Coordinate Descent Optimization (Layer A)** for high-throughput exploration across decay factor $\alpha$ and tier thresholds $\vec{\theta}$.
3. **High-Fidelity Agent Schedule Simulation (Layer B)** replicating flusher hints, closed-day batching, $k0$ re-evaluation branching, and object lifecycle transitions.
4. **Deterministic Policy Proposals & Reporting** exporting production-validated agent configuration blocks and standalone interactive HTML visualizers.

---

## 1. CLI Usage Guide

The binary `rgw-tiering-sim` provides standalone subcommands for each pipeline stage as well as a monolithic `run` orchestrator:

```sh
# Build simulator CLI
go build -o bin/rgw-tiering-sim ./cmd/rgw-tiering-sim
```

### 1.1. `gen`: Synthetic Access Trace Generation
Generates synthetic multi-day access traces using seeded Poisson access distributions, Zipf object popularity, and size distributions (lognormal/pareto).

```sh
rgw-tiering-sim gen \
  --config examples/synthetic/mixed.json \
  --out-dir data/trace_mixed \
  --seed 20261007
```
**Outputs**:
- `trace.csv.gz`: Gzip-compressed canonical access log.
- `trace.meta.json`: Summary metadata (object count, event count, day range, sha256).
- `labels.csv`: Ground-truth workload class assignment per object key.

### 1.2. `opt`: Offline Optimal Lower Bound (Viterbi)
Computes the theoretical minimum transition and storage cost with complete future visibility.

```sh
rgw-tiering-sim opt \
  --trace data/trace_mixed/trace.csv.gz \
  --meta data/trace_mixed/trace.meta.json \
  --cost examples/cost.aws-us-east-1.json \
  --out data/runs/opt.json
```
**Output**: `opt.json` containing optimal cost metrics across train, test, and full evaluation windows.

### 1.3. `sweep`: Layer A Parameter Search
Performs fast threshold exploration over decay parameter $\alpha$ and quantile threshold grids.

```sh
rgw-tiering-sim sweep \
  --experiment examples/experiment.mixed.json \
  --trace data/trace_mixed/trace.csv.gz \
  --out-sweep data/runs/sweep.json \
  --out-plots data/runs/plots
```
**Outputs**:
- `sweep.json`: Top-K candidates ranked by train total cost subject to SLA constraints.
- `plots/alpha/<idx>.json`: 2D slice grids and score distribution histograms.
- `plots/alpha_grid.json`: Cross-alpha train/test cost ratio curves.

### 1.4. `simulate`: Layer B Schedule Replication
Replays top candidates through full Ceph agent scheduling semantics (eval horizons, defer days, closed days).

```sh
rgw-tiering-sim simulate \
  --experiment examples/experiment.mixed.json \
  --sweep data/runs/sweep.json \
  --out data/runs/full.json
```
**Output**: `full.json` detailing transition counts, schedule job outcomes (`recalc`, `transition`, `k0`, `too_small`), final tier distribution, and Layer A vs Layer B deltas.

### 1.5. `report`: Markdown and Standalone HTML Generation
Compiles all run artifacts into an audit report and an interactive standalone visualization dashboard.

```sh
rgw-tiering-sim report --run-dir data/runs/20261007T120000Z
```
**Outputs**:
- `report.md`: Markdown summary, payback table, candidate comparison, and agent configuration block.
- `report.html`: Single-file, zero-dependency, interactive HTML dashboard with embedded charts.

### 1.6. `run`: End-to-End Automated Pipeline
Executes all stages (`gen` if configured, `opt`, `sweep`, `simulate`, `propose`, `report`) in a single reproducible run.

```sh
rgw-tiering-sim run \
  --experiment examples/experiment.mixed.json \
  --out-dir runs/20261007T120000Z \
  --run-id 20261007T120000Z
```

---

## 2. Canonical Access Trace Format and Adapter Guide

### 2.1. Trace Format Specification
Canonical traces represent immutable chronologically ordered request logs in RFC 4180 CSV format (optionally compressed via standard gzip).

**CSV Header**:
```csv
ts_ms,op,bucket,key,size_bytes,http_status
```

**Field Invariants**:
- `ts_ms` (integer $\ge 0$): Millisecond Unix timestamp. Must be monotonically non-decreasing.
- `op` (string): Canonical S3 operation name (`GET`, `PUT`, `DELETE`, `HEAD`, `POST`, `COPY`).
- `bucket` (string): Target S3 bucket name.
- `key` (string): S3 object key.
- `size_bytes` (integer $\ge -1$): Object size in bytes. Use `-1` when unknown (retains previous known size).
- `http_status` (integer): HTTP response status code (e.g., 200, 204, 206, 404).

### 2.2. Event Counting and Lifecycle Rules
In accordance with agent ingress semantics:
- **Counted Events**: Meaningful successful payload accesses that update object EWMA score:
  - `GET` with HTTP 200 or 206.
  - `PUT` with HTTP 200 or 204 (excluding multipart part uploads).
  - `COPY` with HTTP 200 (destination object).
  - `POST` with HTTP 200 (CompleteMultipartUpload).
- **Uncounted Events**: Metadata inquiries or administrative actions (`HEAD`, `LIST`, `DELETE`, tagging, HTTP 4xx, HTTP 5xx). These do not trigger scoring hints or update counters.
- **Lifecycle Termination**: `DELETE` records set `end_day`, terminating storage and access cost accounting for that object.

### 2.3. Developing Ingestion Adapters
To ingest production access logs (e.g., Ceph RGW ops log, Ceph S3 access log, AWS S3 Server Access Logs):
1. **Map Operations**:
   - `s3:GetObject` $\to$ `GET`
   - `s3:PutObject` $\to$ `PUT`
   - `s3:DeleteObject` $\to$ `DELETE`
2. **Filter Status**:
   - Only map requests with HTTP 200 or 206 to counted events. Filter out HTTP 304, 403, 404, 500.
3. **Sort by Timestamp**:
   - Canonical traces require strictly monotonic `ts_ms`. Pipe raw logs through a sort step:
     ```sh
     sort -t, -k1,1n unsorted_trace.csv | gzip > trace.csv.gz
     ```
4. **Emit Companion Metadata**:
   - Compute total objects, total events, `start_day`, `end_day`, and sha256 checksum into `trace.meta.json`.

---

## 3. Cost Model Specification and Unit Conversion

### 3.1. Cost Model JSON Structure
Cost models define storage and operation fees using abstract Cost Units (`cu`), allowing seamless mapping to USD, cloud billing, or private cluster TCO:

```json
{
  "schema": "rgw-tiering-algo/cost/v1",
  "source": "AWS S3 public pricing us-east-1",
  "unit": "cu",
  "example": true,
  "tiers": [
    { "name": "STANDARD", "storage_per_gib_month": 2300, "min_billable_bytes": 0 },
    { "name": "COLD", "storage_per_gib_month": 1250, "min_billable_bytes": 131072 },
    { "name": "GLACIER", "storage_per_gib_month": 400, "min_billable_bytes": 131072 }
  ],
  "transition": [
    { "from": "STANDARD", "to": "COLD", "per_1000": 1000, "read_per_gib": 0, "write_per_gib": 0 }
  ],
  "access": [
    { "tier": "STANDARD", "per_1000": 4, "read_per_gib": 0 },
    { "tier": "COLD", "per_1000": 10, "read_per_gib": 100 }
  ]
}
```

### 3.2. Payback Period Analysis
Transitioning an object from tier $A$ to colder tier $B$ incurs a one-time move cost $C_{\text{move}}$ and achieves daily storage savings $\Delta C_{\text{storage}} = C_A - C_B$.
The amortization break-even day is:
$$\text{Payback Days} = \frac{C_{\text{move}}}{\Delta C_{\text{storage}}}$$
- If $\Delta C_{\text{storage}} \le 0$, the payback is infinite ($\infty$, demotion is uneconomical).
- For small objects below `min_billable_bytes`, minimum billable capacity padding may result in negative savings.

> [!WARNING]
> **Cost Model Notice**: When `example: true` is configured in the cost definition, the cost figures represent illustrative proxies. All optimizer outputs must be treated as relative trade-off demonstrations rather than production operational recommendations.

---

## 4. Implications of Agent Schedule Replication (§4.2)

When translating fast Layer A candidate evaluations to actual Ceph agent deployments (Layer B), three key operational dynamics arise:

1. **Demotion Delay (one day late when demoting)**:
   In the Ceph agent architecture, `NextEvalDay` calculates the earliest day $D$ on which the score decays below threshold $\theta$. However, due to closed-day batching ($D \le \text{closed\_day} = \text{DayIndex}(\text{now} - \text{grace}) - 1$), the schedule entry for day $D$ is evaluated on day $D + 1$. Consequently, Layer B demotes objects exactly one day later than continuous Layer A evaluation.

2. **Multi-Tier Jumps**:
   If an object remains idle for an extended period, its score may decay past multiple thresholds (e.g., below both $\theta_0$ and $\theta_1$) before the next scheduled job executes. Layer B will perform a direct single-step transition from STANDARD directly to GLACIER. In contrast, stepwise Layer A models assume intermediate residence in COLD.

3. **Promotion Closing (promotion needs a closed day)**:
   Access events occurring on day $d$ generate flusher schedule hints for day $d$. Under closed-day semantics, this hint is evaluated on day $d + 1$. Thus, promotion occurs on the day following the access event.

---

## 5. Simulator Simplifications (§4.3 Verbatim)

The simulator operates under the following deliberate design simplifications:

### Original text (PLAN_v1 §4.3):
1. A transition always succeeds immediately, no `STALE`/`BUSY`/errors; no lease/PENDING.
2. No cross-day counter ingestion (agent README §8 item 12): the counter read at the start of `today` only includes events up to the end of `today − 1`.
3. Every object is unversioned, current, with a real `id_tag`; `no_id_tag` is not simulated, `null_noncurrent`, delete marker.
4. DELETE ends the object's lifetime on that day (no storage cost from that day on, no further evaluation). Tombstones/GC are not simulated. A key PUT again after DELETE is treated as a new object (generator v1 does not produce this case; the canonical adapter handles it this way and counts it in the `reused_after_delete` metric).
5. Scheduler/queue delay is not simulated, multiple workers, clock skew, reconciler.
6. The initial tier of an object at PUT is the trace's `initial_storage_class` (§6.2), default tier 0.
7. Every counted event is priced as one GET of the whole object (the trace has no byte range, overwriting PUTs are not priced separately).

### English Specification:
1. Object transitions always succeed instantaneously without `STALE`, `BUSY`, or transient errors; no lease acquisition or `PENDING` states are modeled.
2. No cross-day counter ingestion: access counters ingested at the beginning of `today` only reflect events accumulated through `today - 1`.
3. All simulated objects are unversioned, current objects with authentic `id_tag`s; no simulation of `no_id_tag`, `null_noncurrent`, or S3 delete markers.
4. `DELETE` requests permanently terminate the lifecycle of the object on that day (accruing zero subsequent storage cost and canceling all scheduled evaluations). No tombstone or garbage collection is modeled. Keys recreated via PUT following a DELETE are treated as distinct new objects.
5. Latency introduced by scheduler queues, multi-worker race competition, distributed clock skew, and background reconciler sweeps is not modeled.
6. The initial storage tier of an object upon creation is determined by `initial_storage_class` (defaulting to tier 0 / `STANDARD`).
7. All counted events are priced as a complete whole-object `GET` retrieval (byte-range requests and specific PUT overwrite transaction fees are not distinguished).

---

## 6. Validation and Testing

All components adhere to the strict test registry specified in `tests/unit_registry.tsv`.

```sh
# Run all unit tests
go test ./...

# Run race detector validation
go test -race ./...

# Generate validation report
./scripts/validation-report.sh --evidence evidence/
```
