# RGW Tiering Algorithm Simulator (`rgw-tiering-sim`)

A high-performance offline trace simulator and parameter tuning toolkit for the Ceph RGW Intelligent Storage Tiering Agent.

## Overview

The simulator reproduces discrete EWMA scoring and multi-tier scheduling semantics matching `src/agent`, providing:
1. **Mathematical Lower Bound Calculation (OPT)** via dynamic programming (Viterbi offline optimal over known futures).
2. **Bucketed Layer A Parameter Search (Sweep)** using precomputed score buckets, 1D difference array slices for coordinate descent, and exhaustive 1D/2D grid evaluation across decay factor $\alpha$ and threshold vector $\vec{\theta}$.
3. **High-Fidelity Agent Schedule Simulation (Layer B)** replicating flusher hints, closed-day batching, $k0$ re-evaluation branching, and object lifecycle transitions per declared size category.
4. **Deterministic Policy Proposals & Reporting** exporting production-validated agent configuration blocks (`proposed_policy.json`) and cross-checked Markdown audit reports (`report.md`).

---

## 1. Trace Matrix Model (Trace v2)

The input workload is modeled as a daily access count matrix:
- **Format**: `trace.csv` or `trace.csv.gz` with header `object_id,class,y_0,y_1,...,y_{n-1}` where $n = \text{meta.n\_days}$.
- **Invariant (L1 & L2)**: Every object is created by a PUT on day 0, counted in $y_0$ ($y_0 \ge 1$). Objects are alive throughout $[0, n)$ and start in tier 0 ($i_0 = 0$).
- **Ordering**: Object IDs are strictly increasing lexicographically; duplicate or decreasing IDs are rejected.
- **Trace Metadata**: `trace.meta.json` specifies schema (`rgw-tiering-algo/trace/v2`), `source`, `n_days`, `n_objects`, and `trace_sha256`.

---

## 2. Synthetic Generator (v3)

`gen` creates deterministic synthetic daily count matrices per schema `rgw-tiering-algo/synthetic/v3`:
- Configured via Zipf popularity rank $s$, total daily reads, class mixture (`decay`, `steady`, `periodic`, `write_once`), lognormal distribution parameters for $\tau$, periodic multiples, and geometric burst lengths.
- Day 0 includes the creation PUT access ($y_0 = \text{reads} + 1$).
- Generates `trace.csv.gz` with deterministic gzip headers and `trace.meta.json`.

---

## 3. Size Categories & Experiment Specification (Experiment v3)

Experiments are configured via `experiment.json` under schema `rgw-tiering-algo/experiment/v3`:
- **`size_categories`**: Explicit list of 1..16 categories `{"name": "...", "size_bytes": ...}` (e.g., `4KiB`, `128KiB`, `1MiB`, `10MiB`, `100MiB`, `1GiB`, `10GiB`). All objects within a category share that fixed size; each category is evaluated as an independent pipeline over the same count trace.
- **`trace` | `generator_config`**: Exactly one input source.
- **`cost`**: Cost model configuration path.
- **`base_policy`**: Base policy configuration path.
- **`warmup_days`**: Days preceding evaluation windows ($\ge 0$).
- **`train_fraction` | `split_day`**: Exactly one split specification enforcing $0 \le \text{trainStart} < \text{split} < \text{end}$.
- **`objective`**: `{"minimize": "total_cost", "constraints": [...]}`. Constraint `cold_access_ratio` requires `tier_from`; `mean_latency_ms` forbids `tier_from`.
- **`alpha_grid`**: Explicit list of coarse EWMA alphas in $(0, 1)$.
- **`refine_rounds`, `refine_top`, `refine_points`**: Logarithmic refinement parameters.
- **`theta_grid`**: Bounded before allocation: `{"min": 1e-4, "max": 100.0, "rel_step": 0.05, "max_points": 1024, "extra": [...]}`.
- **`k_per_alpha`, `top_k`**: Candidate retention limits ($\ge 1$).
- **`cd`**: Coordinate descent settings `{"restarts": 1, "max_rounds": 5, "seed": 101}`.
- **`workers`, `max_objects`, `max_records`**: Concurrency and resource safety bounds.

---

## 4. CLI Subcommands and Run Directory Layout

### 4.1. CLI Subcommands
```sh
# Generate synthetic trace
rgw-tiering-sim gen --config <synthetic.json> --out-dir <dir>

# Compute Viterbi lower bound for a category
rgw-tiering-sim opt --experiment <exp> --category <name> --out <opt.json> [--trace <path>]

# Run Layer A parameter sweep for a category
rgw-tiering-sim sweep --experiment <exp> --category <name> --opt <opt.json> --out <sweep.json> [--trace <path>]

# Simulate Layer B agent schedule for a category
rgw-tiering-sim simulate --experiment <exp> --category <name> --sweep <sweep.json> --opt <opt.json> --out <full.json> [--trace <path>]

# Propose optimal policy for a category
rgw-tiering-sim propose --experiment <exp> --category <name> --full <full.json> --out-dir <dir>

# Replay recency baseline (AWS S3 Intelligent-Tiering style) for a category
rgw-tiering-sim recency --experiment <exp> --category <name> --opt <opt.json> --out <recency.json> [--trace <path>] [--idle-days 30,90] [--min-size-bytes 131072]

# Cross-check artifacts and generate summary report
rgw-tiering-sim report --run-dir <dir> --out <report.md>

# End-to-end multi-category pipeline execution
rgw-tiering-sim run --experiment <exp> --out-dir <dir> [--run-id <id>] [--recency-idle-days 30,90] [--recency-min-size-bytes 131072]
```

### 4.2. Run Directory Layout
```text
manifest.json
trace/trace.csv.gz  trace/trace.meta.json    (when generated via generator_config)
trace_summary.json  payback.json
categories/<name>/opt.json sweep.json full.json proposal.json [proposed_policy.json] recency.json
report.md (includes section 4a when recency artifacts are present)
logs/gen.log  logs/<name>/{opt,sweep,simulate,propose,recency}.log  logs/report.log
```

---

## 5. Layer A Optimization & Coordinate Descent with 1D Slices

For $T \ge 4$, coordinate descent optimizes threshold indices without repeatedly scanning all transition pairs across candidate grid values:
- **1D Slices**: For coordinate $p$, a difference array slice is constructed by scanning `Train.Pairs` once, splitting into intervals based on $b_{\text{prev}}$ and $b_{\text{cur}}$, and accumulating move costs via prefix sums.
- **Complexity**: Evaluating $K$ points along coordinate $p$ takes $O(K)$ after a single $O(|\text{Pairs}|)$ slice build.
- **Metrics**: `CDStats{SliceBuilds, PairVisits, TestEvals}` are tracked and verified against expected bounds.

---

## 5a. Candidate Ordering

Candidates are ordered by `Better` (sweep) and `candBetter` (propose), which must stay identical:

1. feasible before infeasible;
2. both feasible: smaller train `total_cost`; both infeasible: smaller `violation`, then smaller train `total_cost`;
3. ties: smaller `alpha`, then lexicographically smaller `theta` (`theta_0`, `theta_1`, ...), then smaller `m`.

Floats are compared exactly. Step 3 is conservative on purpose: a tie on train cost means the train window holds no
evidence for demoting more objects, so the candidate that demotes least is preferred. Selection uses the train window
only; test metrics are reported, never used to choose.

---

## 5b. Recency Baseline (AWS S3 Intelligent-Tiering Style)

The simulator includes a deterministic baseline replicating AWS S3 Intelligent-Tiering access recency:
- **No Fitted Parameters**: Recency has fixed parameters (`idle_days`, `min_object_size_bytes`) and does not fit any parameters to the train window.
- **Demotion**: An object is moved to tier $j$ once it has not been accessed for `idle_days[j-1]` consecutive days.
- **Promotion**: Any access on day $d$ triggers an immediate return to the primary tier (tier 0) on day $d + 1$.
- **Size Threshold**: Objects smaller than `min_object_size_bytes` never move from the initial tier.
- **Cost Accounting**: Move costs follow the experiment's cost model; AWS Intelligent-Tiering monitoring fees and free tier moves are not modelled.
- **Comparison**: Evaluated on both train and test windows, reported in section 4a of `report.md` alongside OPT and the chosen EWMA candidate.

---

## 6. Typed Artifacts and Fail-Closed Validation

All artifacts enforce fail-closed presence checking (`ReadJSON` checks raw JSON tree presence and rejects null on non-nullable fields and unknown keys) and call semantic `Validate()`:
- `manifest/v3`: Absolute input paths, input SHA256 hashes, build VCS revision, base policy horizons, and embedded snapshot.
- `trace_summary/v2`: Total access counts, access distribution across windows (`warmup`, `train`, `test`), class counts, accesses per class, put-only object counts, and max daily count.
- `payback/v2`: Break-even payback rows across all size categories and downward transition pairs.
- `opt/v3`: Category metadata, tiers, initial tier, window bounds, and lower bound metrics.
- `sweep/v3`: Shared theta grid, per-alpha statistics, out-of-range counts, `CDStats`, transition pair counts (`pairs_train`, `pairs_test`), and Top-K candidates ($m = 0$).
- `full/v3`: Candidate list (baseline preserving base $m$, candidate entries with $m = 0$), Layer A vs Layer B deltas, `ratio_to_opt`, and `by_class` breakdowns.
- `proposal/v2`: Selection status (`FEASIBLE` or `NO_FEASIBLE_CANDIDATE`), chosen candidate, baseline ID, Pareto front, stability (`k`, nullable `spearman`), and ties with chosen.
- `recency/v1`: Recency baseline replay data, idle days, min object size bytes, train/test window metrics, feasibility, transitions, final tier fraction, and by-class breakdowns.
- `report.md`: Complete audit report rendering Alpha Summary, Layer B vs Layer A comparison, Section 4a EWMA vs Recency Baseline comparison (when present), Pareto front, and policy proposal metadata across FEASIBLE and NO_FEASIBLE_CANDIDATE states.
- `proposed_policy.json`: Validated agent policy block for Ceph deployment.

---

## 7. Simulator Simplifications (Verbatim)

1. Transitions always succeed immediately; no STALE/BUSY/errors, no lease/PENDING.
2. No cross-day counter ingestion: counters read at the start of `today` include only accesses up to `today − 1`.
3. Every object is unversioned, current and has a real `id_tag`; `no_id_tag`, `null_noncurrent` and delete markers are not simulated.
4. The trace is a matrix of daily access counts. Every object is created by a PUT on day 0 (counted in `y_0`), starts in the first tier of the policy and lives until the end of the trace; DELETE and re-creation are not simulated.
5. Scheduler/queue delay, multiple workers, clock skew and the reconciler are not simulated.
6. Request filtering (HEAD, LIST, failed requests) happens before the trace is built; every count is a successful data access.
7. Every counted access is priced as a GET that reads the whole object (no byte ranges).
8. All objects of a size category have the same size; each category is simulated independently on the same trace.

---

## 8. Validation and Verification

```sh
# Run unit tests
go test ./...

# Run race detector tests
go test -race ./...

# Generate comprehensive validation report
./scripts/validation-report.sh --evidence <evidence_dir> --runs <runs_dir>
```
