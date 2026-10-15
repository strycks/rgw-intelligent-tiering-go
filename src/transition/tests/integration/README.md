# Integration and Concurrency Verification Harness

<!-- Spec: docs/PLANS/transition-nopostcheck/FIX_v2.md §3.3, §4.4 -->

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
| `PENDING_TOOL_BIN` | Path to `rgw-tier-index-pending-tool` (required for LK09, LK10) | `$CEPH_BUILD/rgw-tier-transitiond/rgw-tier-index-pending-tool` |
| `CLI_BIN` | Path to `rgw-tier-transition-cli` | `/scratch/it/bin/rgw-tier-transition-cli` |
| `RAMP_BIN` | Path to `rgw-tier-transition-ramp` | `/scratch/it/bin/rgw-tier-transition-ramp` |
| `IT_CLEANUP` | S3 cleanup mode: `pass` (default), `always`, `never` | `pass` |
| `IT_CLEANUP_CMD_TIMEOUT_S` | Timeout in seconds for cleanup commands | `120` |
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

Run full integration suite (83 cases from `registry.txt` covering primary suite, lookup LK01–LK14, and no-postcheck NP01–NP03):
```bash
# on the host, from the repository root
export IT_SOURCE_REV="$(git rev-parse HEAD) dirty=$(test -n "$(git status --porcelain -- src/transition)" && echo 1 || echo 0) diff_sha256=$(git diff -- src/transition | sha256sum | cut -d' ' -f1)"
./run.sh
```

Generate markdown summary report from run evidence:
```bash
./report.sh "$IT_WS/evidence/$RUN_ID" > report.md
```

Generate the index point lookup report (LK01–LK14) from run evidence:
```bash
python3 lookup_report.py "$IT_WS/evidence/$RUN_ID" > lookup_report.md
```

Package run evidence into a standalone, sanitized archive:
```bash
./package_evidence.sh "$IT_WS/evidence/$RUN_ID" "$OUT_DIR"
```

Run harness self-test (33 verification assertions without Ceph/S3):
```bash
(cd src/transition/tests/integration && IT_SELFTEST=1 ./selftest.sh)
```

Run native transition no-postcheck tests (NP01–NP03):
```bash
./run.sh NP01 NP02 NP03
```

## Special Test Considerations & Operational Warnings

- **H8a RADOS Deletion Warning**: Case `H8a` intentionally deletes a secondary tail data chunk from the RADOS pool via `rados -c "$CEPH_CONF" -p <pool> rm` to simulate missing tail corruption (Row 8). **NEVER execute H8a on a production, staging, or shared Ceph cluster**. It is strictly confined to dedicated, disposable vstart test clusters.
- **H8b Concurrent Helper & GC**: Case `H8b` creates a 64 MiB multipart object (16 MiB × 4 parts), pauses the transition at the `pretransition` hook, runs `rgw-tier-helper-smoke` to rewrite the object STANDARD→STANDARD with the discovered mtime, triggers Ceph GC (`radosgw-admin gc process --include-all`), then releases the hook and records the transition outcome with post-check validation.
- **L1 / L2 LogSink Non-Blocking & Backpressure**: Cases `L1` and `L2` connect daemon stdout to a FIFO drained by a registered background reader. Baseline p95 is measured across transition calls on already-COLD objects. The buffer and pipe are filled via `rgw-tier-transition-ramp` after sending `SIGSTOP` to the reader. Requires proof that the writer is blocked (`wchan` or `FIONREAD`), checks that p95 remains bounded, and after `SIGCONT` and stop requires `log_records_dropped > 0`.
- **L3 Execution Order & In-Progress Copy Proof**: Case `L3` launches the daemon with FIFO stdout and an active reader, dispatches a transition for a large object, polls daemon metrics from the same invocation until `busy_workers >= 1` and `inflight >= 1` (proving the copy is actively running), then sends `SIGSTOP` to the reader to build backpressure during the large copy, verifying the daemon completes without crash or deadlock.
- **Large Objects**: Large object size calibration is measured in a dedicated invocation `measure` before the case's `main` invocation (starting at 256 MiB and doubling up to `IT_LARGE_MAX_MIB`, default 2048, until one copy takes at least 5 s) and cached for remaining cases (`F16`, `F18`, `F19`, `F20`, `T1`, `L3`). Each sample requires 3× free space on both `VSTART_DEST` and `IT_WS` filesystems.
- **Index Point Lookup Cases (LK01–LK14)**: comparison cases run the same requests against two daemon invocations, `point` (default `index_lookup`) first and then `list` (`index_lookup: list`), both with `log_discover: true`, and compare responses and lookup paths with `lookup_compare.py`. Point runs first because listing may clean pending entries.
  - `LK01`: unversioned object and absent key
  - `LK02`: keys starting with `_`
  - `LK03`: three versions of one key and the empty instance
  - `LK04`: delete marker, removed version and live versions
  - `LK05`: suspended versioning, null version and older version
  - `LK06`: null delete marker in a suspended bucket
  - `LK07`: objects written before versioning was enabled
  - `LK08`: 20 objects after a bucket reshard
  - `LK09`: pending index entry on an existing object
  - `LK10`: pending index entry for an object that was never written
  - `LK11`: multipart object with a second, uncompleted upload of the same key
  - `LK12`: TRANSITION pre-check in both modes (completed, already in target, noncurrent version, stale mtime, missing object)
  - `LK13`: invalid `index_lookup` rejected at startup; default config uses point lookup without discover logs
  - `LK14`: 200-object ramp per mode on vstart; descriptive numbers only, no performance conclusion
- **Native Transition No-Postcheck Cases (NP01–NP03)**:
  - Note: these three cases are not the PLAN_v1 §8.1 scenarios (timeout inside the native call, reshard after `get_bucket`). Those scenarios are not implemented; the timeout and reshard `-ENOENT` paths have unit tests only (FIX_v2).
  - `NP01`: happy path unversioned transition across both index lookup modes (`point` and `list`), verifying no postcheck phase in transition log and clean classification.
  - `NP02`: happy path versioned transition across both index lookup modes (`point` and `list`), verifying object version integrity and cold class transition.
  - `NP03`: raced cancel classification with patch marker verification, asserting `rc_canceled`, `outcome=STALE`, `error_code=-125`, and preserving uncommitted cold tails without publication.
- **Pending Tool Warning**: `rgw-tier-index-pending-tool` writes pending entries into a bucket index shard. Run it only on the disposable vstart test cluster.

## Evidence Layout

For each executed test case, output is recorded under `$IT_WS/evidence/$RUN_ID/<CASE_ID>/`:
- `status`: One of `PASS`, `FAIL`, `ERROR`, `NOT_RUN`, `INCONCLUSIVE`.
- `error_reason`: Machine-readable reason string when status is not PASS.
- `assertions.txt`: Individual assertion results with actual and expected values.
- `commands.txt`: Sanitized shell commands executed during the case.
- `daemons.tsv`: Table mapping daemon PID, launcher PID, invocation ID, and invocation directory.
- `daemon/<NN>-<label>/`: Daemon execution artifacts per invocation (stdout, stderr, config, pid, and launcher-owned `exit_code`).
- `responses/*.json`: CLI stdout responses and exit codes.
- `responses/*.meta.json`: Request metadata (job_id, invocation, op, key, version).
- `s3/*.json`: HeadObject and ListObjectVersions query results.
- `s3_assertions.jsonl`: S3 assertions recorded with exact object identity and invocation ID.
- `stat/index.jsonl`: Object stat records indexed with exact identity correlation.
- `stat.json`, `md5.txt`: Object metadata and data integrity checksums.
- `ramp/`: Input parameters, per-request records, and summary outcome metrics from `rgw-tier-transition-ramp`.
- `timing.json`: Timestamps, monotonic clock durations, and overlap proof records for async operations.
