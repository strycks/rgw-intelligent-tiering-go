# Integration and Concurrency Verification Harness

This directory contains the integration test harness for `rgw-tier-transitiond`, implementing the verification test suites defined in `docs/PLANS/transition/FIX_v2.md` and updated in `FIX_v5.md`.

## Overview and Boundaries

- The test environment runs on `build-host` using a dedicated single-OSD BlueStore vstart cluster on `/scratch` deployed by `vstart_bluestore.sh`.
- The harness controls the lifecycle of `rgw-tier-transitiond` and `rgw-tier-transitiond-testhooks` within an isolated workspace (`IT_WS`).
- All test runs produce machine-readable evidence under `$IT_WS/evidence/$RUN_ID/<CASE_ID>/` without logging credentials or secrets.

## Preparing `/scratch` on `build-host`

Per FIX_v5 §3.1, before deploying the cluster:
1. Ensure `/dev/sdX` (a dedicated test disk) is formatted as ext4 with label `tier-scratch`:
   ```bash
   sudo mkfs.ext4 -L tier-scratch -E discard /dev/sdX
   ```
2. Mount to `/scratch` and add to `/etc/fstab` by UUID:
   ```bash
   sudo mkdir -p /scratch
   sudo mount -o discard,noatime /dev/sdX /scratch
   ```
3. Prepare directories for vstart and test workspaces:
   ```bash
   sudo mkdir -p /scratch/vstart /scratch/it /scratch/tmp
   sudo chown -R ubuntu:ubuntu /scratch/vstart /scratch/it /scratch/tmp
   ```

Deploy the cluster using:
```bash
src/transition/tests/integration/vstart_bluestore.sh --yes
source /scratch/vstart/runtime/vstart-test.env
```

## Environment Variables

Copy `env.example` to an unversioned environment file (or source `/scratch/vstart/runtime/vstart-test.env`) and configure:

| Variable | Description | Default / Example |
|---|---|---|
| `IT_WS` | Dedicated absolute workspace directory outside the repo | `/scratch/it/transitiond-ws` |
| `TMPDIR` | Temporary directory for scratch files and downloads | `/scratch/tmp` |
| `CEPH_BIN` | Path to Ceph build `bin/` directory | `/work/rgw-tier-helper/ceph-build/bin` |
| `CEPH_CONF` | Path to `ceph.conf` | `/scratch/vstart/ceph.conf` |
| `DAEMON_KEYRING` | CephX keyring | `/scratch/vstart/helper.keyring` |
| `DAEMON_ID` | CephX client identity | `client.rgw-tier-helper` |
| `DAEMON_BIN` | Path to `rgw-tier-transitiond` | `$CEPH_BUILD/rgw-tier-transitiond/rgw-tier-transitiond` |
| `DAEMON_TESTHOOKS_BIN` | Path to `rgw-tier-transitiond-testhooks` | `$CEPH_BUILD/rgw-tier-transitiond/rgw-tier-transitiond-testhooks` |
| `HELPER_BIN` | Path to `rgw-tier-helper-smoke` (required for H8b) | `$CEPH_BUILD/rgw-tier-helper-smoke/rgw-tier-helper-smoke` |
| `CLI_BIN` | Path to `rgw-tier-transition-cli` | `/scratch/it/bin/rgw-tier-transition-cli` |
| `RAMP_BIN` | Path to `rgw-tier-transition-ramp` | `/scratch/it/bin/rgw-tier-transition-ramp` |
| `IT_CLEANUP` | S3 cleanup mode: `pass` (default), `always`, `never` | `pass` |
| `IT_CASE_TIMEOUT_S` | Per-case execution timeout in seconds | `3600` |
| `IT_SELFTEST` | Set to 1 to run harness standalone self-tests without Ceph | `0` |
| `S3_ENDPOINT` | RGW endpoint URL | `http://127.0.0.1:8000` |
| `AWS_ACCESS_KEY_ID` | S3 test user access key | Test user access key |
| `AWS_SECRET_ACCESS_KEY`| S3 test user secret key | Test user secret key |
| `COLD_CLASS` | Destination storage class | `COLD` |
| `PLACEMENT_ID` | Target placement rule ID | `default-placement` |
| `COLD_POOL` | Destination RADOS pool name | `default.rgw.buckets.cold` |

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
export IT_SOURCE_REV="$(git rev-parse HEAD) dirty=0 diff_sha256=$(git diff -- src/transition | sha256sum | cut -d' ' -f1)"
./run.sh
```

Generate markdown summary report from run evidence:
```bash
./report.sh "$IT_WS/evidence/$RUN_ID" > report.md
```

Run harness self-test (21 verification assertions without Ceph/S3):
```bash
./selftest.sh
```

## Special Test Considerations & Operational Warnings

- **H8a RADOS Deletion Warning**: Case `H8a` intentionally deletes a secondary tail data chunk from the RADOS pool via `rados -c "$CEPH_CONF" -p <pool> rm` to simulate missing tail corruption (Row 8). **NEVER execute H8a on a production, staging, or shared Ceph cluster**. It is strictly confined to dedicated, disposable vstart test clusters.
- **H8b Concurrent Helper & GC**: Case `H8b` creates a 64 MiB multipart object, pauses before transition, runs `rgw-tier-helper-smoke` to rewrite storage class while preserving mtime, triggers Ceph GC (`radosgw-admin gc process`), and tests concurrent transition behavior.
- **L1 LogSink Non-Blocking & Backpressure**: Case `L1` verifies daemon stdout LogSink non-blocking behavior under consumer backpressure. The daemon output is connected to a named FIFO (`daemon.fifo`) drained by a background consumer. Sending `SIGSTOP` to the reader simulates consumer stalling; the harness dispatches 100 transitions, verifies that transition operations proceed without blocking on stdout (p95 latency bounded), and confirms dropped log records are counted via metrics and log sink counters.
- **Large Objects**: Cases `H8a`, `H8b`, and `F20` operate on 16 MiB to 64 MiB objects to exercise multipart tail handling and slow-op thresholds. Ensure sufficient storage space in the `/scratch` test cluster.

## Evidence Layout

For each executed test case, output is recorded under `$IT_WS/evidence/$RUN_ID/<CASE_ID>/`:
- `status`: One of `PASS`, `FAIL`, `ERROR`, `NOT_RUN`, `INCONCLUSIVE`.
- `error_reason`: Machine-readable reason string when status is not PASS.
- `assertions.txt`: Individual assertion results with actual and expected values.
- `commands.txt`: Sanitized shell commands executed during the case.
- `responses/*.json`: CLI stdout responses and exit codes.
- `responses/*.meta.json`: Request metadata (job_id, invocation, op, key, version).
- `daemon/<NN>-<label>/`: Daemon execution artifacts per invocation (stdout, stderr, config, pid, exit code).
- `s3/*.json`: HeadObject and ListObjectVersions query results.
- `stat.json`, `md5.txt`: Object metadata and data integrity checksums.
