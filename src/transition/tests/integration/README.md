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
| `CLI_BIN` | Path to `rgw-tier-transition-cli` |
| `RAMP_BIN` | Path to `rgw-tier-transition-ramp` |
| `S3_ENDPOINT` | RGW endpoint URL (e.g. `http://127.0.0.1:8000`) |
| `AWS_ACCESS_KEY_ID` | S3 test user access key |
| `AWS_SECRET_ACCESS_KEY`| S3 test user secret key |
| `COLD_CLASS` | Destination storage class (default: `COLD`) |
| `PLACEMENT_ID` | Target placement rule ID (default: `default-placement`) |
| `COLD_POOL` | Destination RADOS pool name (default: `default.rgw.buckets.cold`) |

## Running Tests

List all available test cases:
```bash
./run.sh --list
```

Run specific test cases:
```bash
./run.sh N1 N1t A1 A2 A3 R0 R1
```

Run all test suites:
```bash
./run.sh
```

## Evidence Layout

For each executed test case, output is recorded in `$IT_WS/evidence/<CASE_ID>/`:
- `status`: One of `PASS`, `FAIL`, `NOT_RUN`, `INCONCLUSIVE`.
- `assertions.txt`: Individual assertion results with actual and expected values.
- `commands.txt`: Shell commands executed (sanitized of secrets).
- `responses/*.json`: CLI stdout responses and exit codes.
- `daemon.stdout`, `daemon.stderr`: Extracted daemon logs and test probe records.
- `s3/*.json`: HeadObject and ListObjectVersions query results.
- `stat.json`, `md5.txt`: Object metadata and data integrity checksums.
