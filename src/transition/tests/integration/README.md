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
| `PENDING_TOOL_BIN` | Path to `rgw-tier-index-pending-tool` (required for LK09, LK10) | `$CEPH_BUILD/rgw-tier-transitiond/rgw-tier-index-pending-tool` |
| `CLI_BIN` | Path to `rgw-tier-transition-cli` | `/scratch/it/bin/rgw-tier-transition-cli` |
| `RAMP_BIN` | Path to `rgw-tier-transition-ramp` | `/scratch/it/bin/rgw-tier-transition-ramp` |
| `IT_CLEANUP` | S3 cleanup mode: `pass` (default), `always`, `never` | `pass` |
| `IT_CLEANUP_CMD_TIMEOUT_S` | Timeout in seconds for cleanup commands | `120` |
| `IT_CASE_TIMEOUT_S` | Per-case execution timeout in seconds | `3600` |
| `LK_MAX_PARALLEL` | Maximum concurrency for lookup suite operations | `4` |
| `LK_TIMEOUT_SECS` | Execution timeout in seconds for lookup cases | `300` |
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

Package run evidence into a standalone, sanitized archive:
```bash
./package_evidence.sh "$IT_WS/evidence/$RUN_ID" "$OUT_DIR"
```

Run harness self-test (33 verification assertions without Ceph/S3):
```bash
./selftest.sh
```

## Special Test Considerations & Operational Warnings

- **H8a RADOS Deletion Warning**: Case `H8a` intentionally deletes a secondary tail data chunk from the RADOS pool via `rados -c "$CEPH_CONF" -p <pool> rm` to simulate missing tail corruption (Row 8). **NEVER execute H8a on a production, staging, or shared Ceph cluster**. It is strictly confined to dedicated, disposable vstart test clusters.
- **H8b Concurrent Helper & GC**: Case `H8b` creates a 64 MiB multipart object (16 MiB × 4 parts), pauses the transition at the `pretransition` hook, runs `rgw-tier-helper-smoke` to rewrite the object STANDARD→STANDARD with the discovered mtime, triggers Ceph GC (`radosgw-admin gc process --include-all`), then releases the hook and records the transition outcome with post-check validation.
- **L1 / L2 LogSink Non-Blocking & Backpressure**: Cases `L1` and `L2` connect daemon stdout to a FIFO drained by a registered background reader. Baseline p95 is measured across transition calls on already-COLD objects. The buffer and pipe are filled via `rgw-tier-transition-ramp` after sending `SIGSTOP` to the reader. Requires proof that the writer is blocked (`wchan` or `FIONREAD`), checks that p95 remains bounded, and after `SIGCONT` and stop requires `log_records_dropped > 0`.
- **L3 Execution Order & In-Progress Copy Proof**: Case `L3` launches the daemon with FIFO stdout and an active reader, dispatches a transition for a large object, polls daemon metrics from the same invocation until `busy_workers >= 1` and `inflight >= 1` (proving the copy is actively running), then sends `SIGSTOP` to the reader to build backpressure during the large copy, verifying the daemon completes without crash or deadlock.
- **Large Objects**: Large object size calibration is measured in a dedicated invocation `measure` before the case's `main` invocation (starting at 256 MiB and doubling up to `IT_LARGE_MAX_MIB`, default 2048, until one copy takes at least 5 s) and cached for remaining cases (`F16`, `F18`, `F19`, `F20`, `T1`, `L3`). Each sample requires 3× free space on both `VSTART_DEST` and `IT_WS` filesystems.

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

## Daemon Configuration Parameters

The daemon supports the following JSON configuration fields:

| Parameter | Type | Default | Description |
|---|---|---|---|
| `socket_path` | string | required | Absolute filesystem path for domain socket (max 107 bytes, no NUL) |
| `socket_mode` | string | `"0660"` | Octal file mode permissions for domain socket |
| `lock_path` | string | required | Absolute filesystem path for advisory flock file |
| `worker_threads` | integer | required | Number of worker execution threads |
| `accept_queue_capacity` | integer | required | Maximum capacity of pending connection accept queue |
| `osd_op_timeout_seconds` | integer | required | RADOS OSD operation timeout |
| `mon_op_timeout_seconds` | integer | required | RADOS Monitor operation timeout |
| `rados_osd_op_timeout_seconds`| integer | required | RADOS OSD timeout for client initialization |
| `rados_mon_op_timeout_seconds`| integer | required | RADOS Monitor timeout for client initialization |
| `ceph_conf` | string | required | Absolute path to `ceph.conf` |
| `keyring` | string | required | Absolute path to CephX keyring |
| `client_id` | string | required | CephX client identity name |
| `rgw_realm` | string | required | RGW realm name |
| `rgw_zonegroup` | string | required | RGW zonegroup name |
| `rgw_zone` | string | required | RGW zone name |
| `index_lookup` | string | `"point"` | Index lookup mode: `"point"` (point lookup with list fallback) or `"list"` (ordered list only) |
| `log_discover` | boolean | `false` | When true, emits structured JSON event logs for `discover` operations to stdout |
| `metrics_interval_ms` | integer | `0` | Periodic metrics dump interval in milliseconds (0 = disabled) |

## Test Suites and Case Catalog

### Index Point Lookup Test Suite (LK01–LK14)

| Case ID | Description |
|---|---|
| `LK01` | Basic point lookup and fallback absent on non-versioned bucket |
| `LK02` | Underline prefix handling for non-versioned objects (`_`, `__`) |
| `LK03` | Versioned object lookup across multiple versions and empty instance fallback |
| `LK04` | Delete marker direct NOT_FOUND and fallback on explicitly deleted versions |
| `LK05` | Suspended bucket versioning with null version resolution |
| `LK06` | Null delete marker direct NOT_FOUND in suspended bucket |
| `LK07` | Transition from non-versioned to enabled versioning (null version shadowed) |
| `LK08` | Dynamic bucket resharding and shard generation index layout resilience |
| `LK09` | Inflight pending entry detection via external tool prepare and fallback |
| `LK10` | Non-existent object with pending state fallback to ordered list |
| `LK11` | Multipart upload pending state isolation and completed object point lookup |
| `LK12` | Transition pre-check parity and execution phase metrics under point vs list modes |
| `LK13` | Configuration validation (`index_lookup`, `log_discover`) and default behavior |
| `LK14` | Micro-benchmark ramp comparison across point and list lookup modes |

## Metrics

The daemon exposes internal telemetry counters via periodic stdout events (`"event":"metrics"`):

### Index Lookup Telemetry
- `lookup_point`: Total number of requests resolved via bucket index point lookup.
- `lookup_point_not_found`: Point lookups that directly returned NOT_FOUND on clean delete markers.
- `lookup_fallback_absent`: Point lookups falling back to ordered list because target key was absent.
- `lookup_fallback_pending`: Point lookups falling back because entry has non-empty pending map.
- `lookup_fallback_mismatch`: Point lookups falling back due to key/instance mismatch.
- `lookup_fallback_error`: Point lookups falling back due to OMAP read errors or corrupted buffers.
- `lookup_list`: Total number of requests dispatched directly to ordered list (`index_lookup="list"`).
- `index_lookup_us_sum`: Cumulative microsecond duration of index lookup operations.
- `index_lookup_us_max`: Maximum microsecond duration of an index lookup operation.

### Transition Phase Duration Telemetry
- `transition_precheck_us_sum`: Cumulative duration of transition pre-checks in microseconds.
- `transition_precheck_us_max`: Maximum duration of a transition pre-check in microseconds.
- `transition_copy_us_sum`: Cumulative duration of native transition copy in microseconds.
- `transition_copy_us_max`: Maximum duration of a native transition copy in microseconds.
- `transition_postcheck_us_sum`: Cumulative duration of transition post-checks in microseconds.
- `transition_postcheck_us_max`: Maximum duration of a transition post-check in microseconds.
