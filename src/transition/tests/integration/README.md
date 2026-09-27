# Integration and Concurrency Verification Harness

This directory contains the integration test harness for `rgw-tier-transitiond`, implementing the verification test suites defined in `docs/PLANS/transition/FIX_v2.md` Section 9.

## Overview and Boundaries

- The harness does **not** deploy or stop the Ceph cluster itself. It assumes a test vstart cluster is running on `build-host` according to `scripts/rgw-tier-helper/docs/03-VSTART-CLUSTER.md` and PLAN Section 21.
- The harness controls the lifecycle of `rgw-tier-transitiond` and `rgw-tier-transitiond-testhooks` within an isolated workspace (`IT_WS`).
- All test runs produce machine-readable evidence under `$IT_WS/evidence/<CASE_ID>/` without logging credentials or secrets.

## Prerequisites

On the execution machine (`build-host`):
- Pinned Ceph Reef build tree (`/work/rgw-tier-helper/ceph-build`)
- Active vstart test cluster with COLD storage class configured
- Standard tools: `bash`, `jq`, `aws` (AWS CLI), `python3` (standard library)

## Environment Variables

Copy `env.example` to an unversioned environment file (e.g. `$IT_WS/it.env`) and configure:

| Variable | Description |
|---|---|
| `IT_WS` | Dedicated absolute workspace directory outside the repo |
| `CEPH_BIN` | Path to Ceph build `bin/` directory |
| `CEPH_CONF` | Path to `ceph.conf` (e.g. `$CEPH_BUILD/ceph.conf`) |
| `DAEMON_KEYRING` | CephX keyring (e.g. `$CEPH_BUILD/helper.keyring`) |
| `DAEMON_ID` | CephX client identity (`client.rgw-tier-helper`) |
| `DAEMON_BIN` | Path to `rgw-tier-transitiond` |
| `DAEMON_TESTHOOKS_BIN` | Path to `rgw-tier-transitiond-testhooks` |
| `HELPER_BIN` | Path to `rgw-tier-helper-smoke` (required for H8b native transitions) |
| `CLI_BIN` | Path to `rgw-tier-transition-cli` |
| `RAMP_BIN` | Path to `rgw-tier-transition-ramp` |
| `IT_CLEANUP` | S3 cleanup mode: `always` (default), `pass` (keep failed buckets), `never` |
| `IT_CASE_TIMEOUT_S` | Per-case execution timeout in seconds (default: 300) |
| `IT_SELFTEST` | Set to 1 to run harness standalone unit tests without Ceph |
| `S3_ENDPOINT` | RGW endpoint URL (e.g. `http://127.0.0.1:8000`) |
| `AWS_ACCESS_KEY_ID` | S3 test user access key |
| `AWS_SECRET_ACCESS_KEY`| S3 test user secret key |
| `COLD_CLASS` | Destination storage class (default: `COLD`) |
| `PLACEMENT_ID` | Target placement rule ID (default: `default-placement`) |
| `COLD_POOL` | Destination RADOS pool name (default: `default.rgw.buckets.cold`) |

## Running Tests

List all test cases in exact registry order:
```bash
./run.sh --list
```

Run specific test cases:
```bash
./run.sh C1 C2 G1 H8a H8b L1 T1
```

Run full integration suite (61 cases from `registry.txt`):
```bash
./run.sh
```

Generate markdown summary report from run evidence:
```bash
./report.sh "$IT_WS/evidence/$RUN_ID" > report.md
```

Run harness self-test (12 verification assertions without Ceph/S3):
```bash
./selftest.sh
```

## Special Test Considerations & Operational Warnings

- **H8a RADOS Deletion Warning**: Case `H8a` intentionally deletes a secondary tail data chunk from the RADOS pool via `rados -p <pool> rm` to simulate missing tail corruption (Row 8). **NEVER execute H8a on a production or shared Ceph cluster**. It is strictly confined to dedicated, disposable vstart test clusters.
- **H8b Concurrent Helper & GC**: Case `H8b` creates a 64 MiB multipart object, pauses before transition, runs `rgw-tier-helper-smoke` to rewrite storage class while preserving mtime, triggers Ceph GC (`radosgw-admin gc process`), and tests concurrent transition behavior.
- **L1 Latency Profiling**: Case `L1` measures end-to-end DISCOVER vs S3 HEAD latency across 100 iterations on a 1 MiB object, validating that Unix socket DISCOVER avoids HTTP parsing overhead and achieves p95 latency comparable to or better than S3 HEAD.
- **Large Objects**: Cases `H8a`, `H8b`, and `F20` operate on 16 MiB to 64 MiB objects to exercise multipart tail handling and slow-op thresholds. Ensure sufficient storage space in the test cluster.

## Evidence Layout

For each executed test case, output is recorded in `$IT_WS/evidence/$RUN_ID/cases/<CASE_ID>/`:
- `status`: One of `PASS`, `FAIL`, `ERROR`, `NOT_RUN`, `INCONCLUSIVE`.
- `reason`: Machine-readable reason string (e.g. `no_status`, `timeout`, `signal`).
- `assertions.txt`: Individual assertion results with actual and expected values.
- `commands.txt`: Sanitized shell commands executed during the case.
- `responses/*.json`: CLI stdout responses and exit codes.
- `daemon.stdout`, `daemon.stderr`: Extracted daemon logs and test probe records.
- `s3/*.json`: HeadObject and ListObjectVersions query results.
- `stat.json`, `md5.txt`: Object metadata and data integrity checksums.
