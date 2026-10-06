# Integration and Concurrency Verification Harness

This directory contains the integration test harness for `rgw-tier-transitiond`, implementing the verification test suites defined in `docs/PLANS/transition/FIX_v2.md` and updated in `FIX_v5.md`.

## Overview and Boundaries

- The test environment runs on `build-host` using a dedicated single-OSD BlueStore vstart cluster on `/scratch` deployed by `vstart_bluestore.sh`.
- The harness controls the lifecycle of `rgw-tier-transitiond` and `rgw-tier-transitiond-testhooks` within an isolated workspace (`IT_WS`).
- All test runs produce machine-readable evidence under `$IT_WS/evidence/$RUN_ID/<CASE_ID>/` without logging credentials or secrets.

## Preparing `/scratch` on `build-host`

This follows `docs/PLANS/transition/FIX_v5.md` §3.1, which is authoritative. Run it once, on the
disposable `build-host` only. Check the exit code of every step; if any condition below is not met,
**stop and ask** — do not try another device and do not format.

1. Inspect the device (read-only):
   ```bash
   lsblk -b -o NAME,SIZE,TYPE,FSTYPE,MOUNTPOINT /dev/sdX
   sudo blkid /dev/sdX || true          # exit 2 = no signature
   sudo wipefs --no-act /dev/sdX
   ```
   Decide from the output:
   - **Reuse, do not format:** `/dev/sdX` already carries ext4 label `tier-scratch` from a previous
     run and is mounted at `/scratch`. Skip step 2 and go to step 3.
   - **Format allowed only if all hold:** `/dev/sdX` is a `disk`, dedicated to this test,
     no partitions, no filesystem or other signature, not mounted.
   - **Anything else** (unknown signature, partitions, different size): stop and ask.
2. Format and mount (only in the "format allowed" case):
   ```bash
   sudo mkfs.ext4 -L tier-scratch -E lazy_itable_init=0,lazy_journal_init=0 /dev/sdX
   uuid=$(sudo blkid -s UUID -o value /dev/sdX)
   sudo mkdir -p /scratch
   grep -q "$uuid" /etc/fstab || \
     echo "UUID=$uuid /scratch ext4 defaults,noatime,discard,nofail 0 2" | sudo tee -a /etc/fstab
   sudo mount /scratch
   sudo chown "$USER": /scratch
   mkdir -p /scratch/vstart /scratch/it /scratch/tmp
   ```
3. Verify and record into `$WS/setup/scratch.txt`: `findmnt /scratch`, `df -B1 /scratch`,
   `lsblk -o NAME,SIZE,ROTA,DISC-GRAN,DISC-MAX /dev/sdX`, the `/scratch` fstab line, and
   `sudo fstrim -v /scratch` (must exit 0).

Do not touch the system disk, and use `/scratch` only for the directories above.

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
# on the host, from the repository root
export IT_SOURCE_REV="$(git rev-parse HEAD) dirty=$(test -n "$(git status --porcelain -- src/transition)" && echo 1 || echo 0) diff_sha256=$(git diff -- src/transition | sha256sum | cut -d' ' -f1)"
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
- **H8b Concurrent Helper & GC**: Case `H8b` creates a 64 MiB object with a single `s3api put-object`, pauses the transition at the `pretransition` hook, runs `rgw-tier-helper-smoke` to rewrite the object STANDARD→STANDARD with the discovered mtime, triggers Ceph GC (`radosgw-admin gc process --include-all`), then releases the hook and records the transition outcome.
- **L1 LogSink Non-Blocking & Backpressure**: Case `L1` connects daemon stdout to a FIFO (`daemon/<NN>-<label>/stdout.fifo`) drained by a registered `cat` reader. It measures a baseline p95 over 20 sequential TRANSITION calls on already-COLD objects, sends `SIGSTOP` to the reader, then sends `int((4096 + pipe_size / avg_line_len) * 1.2)` requests (several thousand in practice) to fill the ring and the pipe. It requires proof that the writer is blocked (`wchan` or `FIONREAD`), checks that the stuck-phase p95 is at most 2× the baseline, and after `SIGCONT` and stop requires `log_records_dropped > 0`.
- **Large Objects**: `H8a` and `H8b` use 64 MiB objects. `F16`, `F18`, `F19`, `F20`, `T1` and `L3` use the size selected by `large_object_ensure`: starting at 256 MiB and doubling up to `IT_LARGE_MAX_MIB` (default 2048) until one copy takes at least 5 s. Each sample needs 3× its size free on both the `VSTART_DEST` and `IT_WS` filesystems.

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
