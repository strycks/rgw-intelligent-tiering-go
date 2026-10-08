# RGW Tiering Algorithm Simulator (`rgw-tiering-sim`)

A high-performance offline trace simulator and parameter tuning toolkit for the Ceph RGW Intelligent Storage Tiering Agent.

## Overview

The simulator reproduces discrete EWMA scoring and multi-tier scheduling semantics matching `src/agent`, providing:
1. **Mathematical Lower Bound Calculation (OPT)** via dynamic programming (Viterbi offline optimal over known futures).
2. **Bucketed Layer A Parameter Search (Sweep)** using precomputed score buckets and difference arrays across decay factor $\alpha$ and threshold grid $\vec{\theta}$.
3. **High-Fidelity Agent Schedule Simulation (Layer B)** replicating flusher hints, closed-day batching, $k0$ re-evaluation branching, and object lifecycle transitions.
4. **Deterministic Policy Proposals & Reporting** exporting production-validated agent configuration blocks (`proposed_policy.json`) and Markdown audit reports (`report.md`).

---

## 1. CLI Subcommand Usage Guide

Build the simulator CLI:
```sh
go build -o bin/rgw-tiering-sim ./cmd/rgw-tiering-sim
```

### 1.1. `gen`: Synthetic Access Trace Generation
Generates synthetic multi-day access traces using seeded Poisson access distributions, Zipf object popularity, and size distributions (lognormal/pareto).

```sh
rgw-tiering-sim gen \
  --config examples/synthetic/mixed.json \
  --out-dir data/trace_mixed
```
**Outputs**:
- `trace.csv.gz`: Gzip-compressed canonical access log.
- `trace.meta.json`: Summary metadata (day range, sha256 checksum, initial storage class).
- `labels.csv`: Workload classification labels per object.

### 1.2. `opt`: Offline Optimal Lower Bound (Viterbi)
Computes the dynamic programming lower bound across evaluation windows.

```sh
rgw-tiering-sim opt \
  --experiment examples/experiment.mixed.json \
  [--trace data/trace_mixed/trace.csv.gz] \
  --out data/runs/opt.json
```
**Output**: `opt.json` containing optimal transition and storage costs for train, test, and full windows.

### 1.3. `sweep`: Layer A Parameter Search
Performs fast threshold exploration over decay parameter $\alpha$ and a shared logarithmic threshold grid.

```sh
rgw-tiering-sim sweep \
  --experiment examples/experiment.mixed.json \
  --opt data/runs/opt.json \
  [--trace data/trace_mixed/trace.csv.gz] \
  --out data/runs/sweep.json
```
**Output**: `sweep.json` containing evaluated grid points, per-$\alpha$ statistics, and Top-K candidates ranked by train total cost subject to SLA constraints.

### 1.4. `simulate`: Layer B Schedule Replication
Replays candidates from sweep through agent scheduling semantics (eval horizons, defer days, closed days, and job dispatch).

```sh
rgw-tiering-sim simulate \
  --experiment examples/experiment.mixed.json \
  --sweep data/runs/sweep.json \
  --opt data/runs/opt.json \
  [--trace data/trace_mixed/trace.csv.gz] \
  --out data/runs/full.json
```
**Output**: `full.json` detailing transition counts, schedule job outcomes (`recalc`, `transition`, `k0`, `too_small`), final tier distribution, and Layer A vs Layer B deltas.

### 1.5. `propose`: Policy Proposal Selection
Selects the best feasible candidate from `full.json` according to multi-tier criteria, computes Pareto front and Spearman stability, and exports `proposed_policy.json`.

```sh
rgw-tiering-sim propose \
  --experiment examples/experiment.mixed.json \
  --full data/runs/full.json \
  --out-dir data/runs/20261008T120000Z
```
**Outputs**:
- `proposal.json`: Selection status (`FEASIBLE` or `NO_FEASIBLE_CANDIDATE`), chosen candidate copy, baseline, top violators, Pareto front, and Spearman rank stability.
- `proposed_policy.json`: Deep-copied and validated agent policy block matching `policy.Validate` (generated only when feasible).

### 1.6. `report`: Markdown Simulation Report
Compiles all run artifacts strictly from the run directory into an audit report. Does not read external files.

```sh
rgw-tiering-sim report \
  --run-dir data/runs/20261008T120000Z \
  --out data/runs/20261008T120000Z/report.md
```
**Output**: `report.md` (Markdown summary, payback table, trace summary, OPT, Layer A, Layer B, proposed policy, and limitations). Note: HTML reports and interactive plots have been deferred.

### 1.7. `run`: End-to-End Automated Pipeline
Executes all stages (`gen` if synthetic, `manifest.json`, `trace_summary.json`, `payback.json`, `opt`, `sweep`, `simulate`, `propose`, `report`) in a single reproducible run with per-step logging.

```sh
rgw-tiering-sim run \
  --experiment examples/experiment.mixed.json \
  --out-dir runs/20261008T120000Z \
  [--run-id 20261008T120000Z]
```
The target `--out-dir` must not exist or be empty. `run-id` must match `^[0-9A-Za-z._-]{1,64}$`.

---

## 2. Configuration Schemas

### 2.1. Experiment Configuration (`experiment/v2`)
Required fields in `experiment.json`:
- `schema`: `"rgw-tiering-algo/experiment/v2"`
- Exactly one of `trace` or `generator_config`
- `cost`: Path to cost model JSON
- `base_policy`: Path to agent base policy JSON
- `day_seconds`: Length of one UTC day in seconds (e.g., `86400`)
- `warmup_days`: Days preceding evaluation windows used to establish object history (e.g., `0` or `2`)
- Exactly one of `train_fraction` (e.g., `0.6`) or `split_day`
- `objective`: `{"minimize": "total_cost", "constraints": [...]}`
- `alpha_grid`: Explicit list of coarse EWMA decay alphas (e.g., `[0.1, 0.3, 0.5, 0.7]`)
- `refine_rounds`, `refine_top`, `refine_points`: Logarithmic alpha refinement parameters
- `theta_grid`: Threshold grid configuration `{"min": 1e-4, "max": 100.0, "rel_step": 0.05, "max_points": 1024, "extra": [...]}`
- `k_per_alpha`, `top_k`: Number of shortlist candidates to retain per alpha and globally
- `min_object_size_candidates`: Candidate minimum object sizes (e.g., `[0, 131072]`)
- `cd`: Coordinate descent configuration `{"restarts": 1, "max_rounds": 5, "seed": 101}`
- `workers`: Worker concurrency count
- `max_objects`, `max_records`, `max_object_days`: Fail-closed limits

### 2.2. Shared Logarithmic Theta Grid
The threshold grid is constructed once and shared across all $\alpha$ and windows:
$$K = \left\lfloor \frac{\ln(\max/\min)}{\ln(1 + \text{rel\_step})} + 10^{-9} \right\rfloor$$
$$g_{\text{log}} = \{ \min \cdot (1 + \text{rel\_step})^k : k = 0 \dots K \} \cup \{\max\}$$
$$\text{grid} = \text{sort}(\text{dedupe}(g_{\text{log}} \cup \text{extra} \cup \{ \theta_j(\text{base}) \}))$$

---

## 3. Layer A Optimization Model

Layer A searches for candidate policies $(\alpha, \vec{\theta}, m)$ by mapping continuous scores into discrete score buckets per day and per object.

### Bucketed Costs & Difference Arrays
Because cost($\theta$) is neither monotone nor unimodal; the sweep evaluates every grid point exhaustively over the shared log grid before running coordinate descent refinement.
- **Access & Storage Costs**: Precomputed into prefix tables over score buckets.
- **Move Costs**: Accumulated via difference arrays tracking transitions between daily score buckets across consecutive days.
- **Coordinate Descent (CD)**: Evaluates candidate restarts and descends coordinates while enforcing $\theta_0 > \theta_1 > \dots > \theta_{T-2} > 0$.

---

## 4. Typed Artifacts and Pipeline Invariants

Every artifact adheres to strict schema validation with fail-closed decoding (`ReadJSON` rejects unknown fields and trailing bytes) and atomic writing (`WriteJSON` via temporary file and rename):
- `manifest/v2`: Input file hashes, simulator build info revision (no hardcoded commit hashes), runtime versions, and embedded snapshot.
- `trace_summary/v1`: Nearest-rank object size percentiles (p50, p90, p99, max), size buckets, and window creation counts.
- `payback/v1`: Amortization break-even analysis for 8 standardized sizes across all demotion tier pairs.
- `opt/v2`: Viterbi dynamic programming bounds.
- `sweep/v2`: Layer A grid evaluations and Top-K shortlist.
- `full/v2`: Layer B replicated schedule metrics, candidate baseline, deltas, and class breakdown.
- `proposal/v1`: Chosen candidate, Pareto front, Spearman rank stability, and tie-breaking order (§6.8).
- `proposed_policy.json`: Exported policy block for Ceph agent integration.

---

## 5. Simulator Simplifications (Verbatim)

The simulator operates under the following deliberate modeling simplifications:

1. Transitions always succeed immediately; no STALE/BUSY/errors, no lease/PENDING.
2. No cross-day counter ingestion: counters read at the start of `today` include only events up to `today − 1`.
3. Every object is unversioned, current and has a real `id_tag`; `no_id_tag`, `null_noncurrent` and delete markers are not simulated.
4. DELETE ends the object's life on that day (no storage cost from that day, no further evaluation). Tombstones/GC are not simulated. A key PUT again after DELETE is a new object (counted in `reused_after_delete`).
5. Scheduler/queue delay, multiple workers, clock skew and the reconciler are not simulated.
6. The initial tier of an object is `initial_storage_class` from the trace metadata.
7. Every counted event is priced as a GET that reads the whole object (no byte ranges; an overwriting PUT is not priced as a PUT).
8. Object size is fixed at creation. A counted PUT/COPY/complete-multipart on a live object is only an access: it changes neither the size nor the tier. (On real RGW an overwriting PUT writes the storage class of the request, usually STANDARD; this is not simulated.)

---

## 6. Validation and Testing

Validation enforces strict two-way consistency against `tests/unit_registry.tsv`:

```sh
# Run normal tests
go test ./...

# Run race detector tests
go test -race ./...

# Generate validation report
./scripts/validation-report.sh --evidence evidence/ --runs runs/
```
