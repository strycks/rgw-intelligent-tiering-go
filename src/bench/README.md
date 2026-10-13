# Pilot Benchmark Tool (`rgw-tiering-bench`)

This directory contains the pilot benchmark harness and tooling for intelligent storage tiering on Ceph Object Gateway (RGW).

The benchmark tool orchestrates end-to-end evaluation runs of RGW with intelligent tiering components (`rgw-tiering-agent`, `rgw-tiering-ingress`, `rgw-tiering-transitiond`), measuring PUT/GET client performance, tier transition settling curves, container operational health, and cluster-level metrics.

---

## 1. Operator Runbook (§14)

### 1.1. Path & Socket Conventions

The benchmark deployment uses a unified set of host and container paths across all components:

| Item | Value |
|---|---|
| Socket directory on RGW host | `/run/rgw-tiering-ingress` (`install -d -o 10001 -g 10001 -m 0755`) |
| Mount into RGW container | `/run/rgw-tiering-ingress` (same path) |
| Mount into ingress container | `/run/rgw-tiering-ingress` (`INGRESS_SOCKET_DIR` in `.env`) |
| Access socket path | `/run/rgw-tiering-ingress/access.sock` (= `socket_path` in `compose/config/ingress.json` = build default) |
| Native `.so` in RGW container | `/opt/rgw-tiering/sender/rgw_tiering_sender.so` |

### 1.1.1. Compose Environment Variables (`.env`)

The Docker Compose services in `compose/compose.yaml` are parameterized using `.env` (template in `compose/env.example`):

| Variable | Description | Default / Example |
|---|---|---|
| `TAG` | Container image git revision tag | `a5b0e13` |
| `TIERING_UID` | Non-root UID inside containers | `10001` |
| `TIERING_GID` | Non-root GID inside containers | `10001` |
| `CEPH_CONF` | Absolute path to `ceph.conf` on host | `/etc/ceph/ceph.conf` |
| `TRANSITIOND_KEYRING` | Path to transitiond keyring on host | `/etc/ceph/ceph.client.rgw-tier-transition.keyring` |
| `AGENT_KEYRING` | Path to tiering agent keyring on host | `/etc/ceph/ceph.client.rgw-tiering-agent.keyring` |
| `INGRESS_KEYRING` | Path to ingress keyring on host | `/etc/ceph/ceph.client.rgw-tiering-ingress.keyring` |
| `TRANSITION_SOCKET_DIR` | Host socket directory for transitiond | `/run/rgw-tiering-transition` |
| `INGRESS_SOCKET_DIR` | Host socket directory for ingress | `/run/rgw-tiering-ingress` |
| `INGRESS_ID_FILE` | Decimal ingress ID file (`1`, `2`, `3`) | `/etc/rgw-tiering/ingress-id` |
| `AGENT_CONFIG_FILE` | Host file path for agent configuration | `./config/agent.json` |

Example cephadm RGW spec snippet demonstrating `extra_container_args` mounts (example only; operators must check and adapt to their cluster configuration):

```yaml
service_type: rgw
service_id: rgw.example
placement:
  hosts:
    - rgw-1
extra_container_args:
  - "-v"
  - "/run/rgw-tiering-ingress:/run/rgw-tiering-ingress"
  - "-v"
  - "/opt/rgw-tiering/sender:/opt/rgw-tiering/sender:ro"
```

### 1.2. Build on Build VM
1. From development repository root, build container images and sender Lua module:
   ```bash
   ./src/bench/container/build-on-vm.sh
   ```
   Artifacts generated under `build-host:/scratch/bench/out/<tag>/`:
   - `images/rgw-tiering-agent-<tag>.tar.gz`
   - `images/rgw-tiering-ingress-<tag>.tar.gz`
   - `images/rgw-tiering-transitiond-<tag>.tar.gz`
   - `sender/rgw_tiering_sender.so`
   - `bin/rgw-tiering-bench`
   - `provenance.json`
2. Copy `images/*.tar.gz`, `provenance.json`, `sender/`, `src/bench/compose/`, and `bin/rgw-tiering-bench` to target cluster nodes.

### 1.3. Host & Container Preparation on Cluster
1. **Load Container Images:**
   - On the agent host:
     ```bash
     docker load -i images/rgw-tiering-agent-<tag>.tar.gz
     docker load -i images/rgw-tiering-transitiond-<tag>.tar.gz
     ```
   - On each RGW host (1..3):
     ```bash
     docker load -i images/rgw-tiering-ingress-<tag>.tar.gz
     ```
2. **CephX Credentials and Permissions:**
   - Create CephX service identities and keyrings (see [§5 CephX Setup](#5-cephx-identity-setup)).
   - Set up host socket directories and permissions (see [§4 Permissions & Socket Setup](#4-permissions--socket-setup)).
3. **Lua Postrequest Script:**
   - Place `rgw_tiering_sender.so` at `/opt/rgw-tiering/sender/rgw_tiering_sender.so` (mounted into RGW container).
   - Upload the Lua postrequest script:
     ```bash
     radosgw-admin script put --context=postrequest --infile=/path/to/postrequest.lua
     ```
   - Ensure the module path (`/opt/rgw-tiering/sender/rgw_tiering_sender.so`) and socket path (`/run/rgw-tiering-ingress/access.sock`) inside the trusted config block match the in-container mounts.
4. **Deploy Containers via Docker Compose:**
   - On each host, configure `.env` based on `compose/env.example` specifying `TAG`, `CEPH_CONF`, and keyring paths.
   - On each RGW host, assign a distinct ingress ID (`1`, `2`, `3`) via `INGRESS_ID_FILE`.
   - Update `policy.tiers` in `config/agent.json` and `allowed_storage_classes` in `config/transitiond.json` to match the target cluster placement.
5. **Initialize Bucket & Service Lifecycle Management:**
   - Create the target bucket configured with the `intelligent-tiering` placement rule:
     ```bash
     aws --endpoint-url http://<rgw-endpoint> s3api create-bucket --bucket <bucket> --create-bucket-configuration LocationConstraint=<zonegroup_api_name>:intelligent-tiering
     radosgw-admin bucket stats --bucket <bucket>
     ```
     Confirm that `placement_rule` is `intelligent-tiering`.
   - Service startup sequence (commands executed on the respective host with cwd set to the directory containing the copied `compose.yaml`):
     1. Stop any existing services:
        - Host agent:
          ```bash
          docker compose --profile agent down
          ```
        - Each RGW host (1..3):
          ```bash
          docker compose --profile ingress down
          ```
     2. When all services are down, configure the agent logical day duration on host agent:
        ```bash
        docker compose --profile agent run --rm --no-deps agent mode set --config /etc/rgw-tiering/agent.json --day-seconds 60
        ```
     3. Start services:
        - Host agent:
          ```bash
          docker compose --profile agent up -d
          ```
        - Each RGW host (`.env` of that host pointing `INGRESS_ID_FILE` to its distinct ID file 1/2/3):
          ```bash
          docker compose --profile ingress up -d
          ```
     4. Note: Repeat steps 1–3 before each benchmark run to ensure clean containers and fresh logs; preflight rejects containers older than `max_container_age_s`.

### 1.4. Executing the Benchmark Run Pipeline
Run the benchmark orchestration subcommands sequentially:

```bash
# 1. Preflight validation
rgw-tiering-bench preflight --config bench.json
# Outputs generated RUN_ID, e.g. 20261008T014222Z

# 2. Upload N objects (PUT phase)
rgw-tiering-bench warp put --config bench.json --run <RUN_ID>

# 3. Wait for all objects to transition to target tier
rgw-tiering-bench wait --config bench.json --run <RUN_ID> --phase settle

# 4. Generate access traffic (GET phase)
rgw-tiering-bench warp get --config bench.json --run <RUN_ID>

# 5. Wait for access-induced promotions to settle back down
rgw-tiering-bench wait --config bench.json --run <RUN_ID> --phase resettle

# 6. Collect all logs and post-run state
rgw-tiering-bench collect --config bench.json --run <RUN_ID>

# 7. Capture Grafana dashboards per grafana/links.txt and store in grafana/screenshots/

# 8. Scan for credentials and package evidence into tar.gz
rgw-tiering-bench pack --config bench.json --run <RUN_ID>
```

#### Important Operational Notes:
- **Tail GETs during PUT Phase:** The preparation phase of `warp put` records tail GET requests in raw benchdata (`warp-put.csv.zst`) and `analyze.json`. Objects touched by tail GETs experience access activity and therefore settle more slowly.
- **`NO_PROMOTION` Status:** During `wait --phase resettle`, if all objects remain in the target storage class throughout the entire `stall_window_s` without any observed promotion (target object count never drops below observed count), the command terminates with `NO_PROMOTION` (exit 3). This indicates GET requests did not generate hot access events or ingress events were lost.

### 1.5. Analysis on Development Machine
Copy `<RUN_ID>.tar.gz` to development workstation and extract to `docs/PLANS/benchmark/evidence/<RUN_ID>/`:

```bash
# Export CSV series for graphs
rgw-tiering-bench export --evidence docs/PLANS/benchmark/evidence/<RUN_ID>
```

### 1.6. Dual-System Comparison Runbook (Agent vs. Native Lifecycle)
Execute two benchmark runs on the same cluster with matching parameters (`object_count = 10000`, `object_size = 4KiB`, `put_concurrent`, `list_interval_s = 10`, `day_seconds = 60`), each using a new, empty bucket with placement `intelligent-tiering`. Allow the cluster to rest at least `stall_window_s` between runs and confirm `ceph -s` HEALTH matches before starting.

**Prerequisites:** Build images via `build-on-vm.sh --baseline <merge-commit>` ensuring `component_diff_empty = true`.

**Run A — Agent:**
1. Bucket without lifecycle configuration. Lua sender installed, docker compose started as documented in §1.3 (down -> `mode set --day-seconds 60` -> up).
2. Execute pipeline: `preflight` -> `warp put` -> `wait --phase settle` -> `collect` -> capture Grafana dashboards per `grafana/links.txt` -> `pack`.

**Run B — Native Lifecycle:**
1. On all hosts: `docker compose --profile agent down`, `docker compose --profile ingress down`.
2. Remove postrequest script: `radosgw-admin script rm --context=postrequest`.
3. Set debug interval and restart RGW:
   ```bash
   ceph config set client.rgw rgw_lc_debug_interval 60
   ceph orch restart rgw.<service>
   ```
   Wait for RGW to be available.
4. Create new bucket and apply lifecycle configuration:
   ```bash
   aws s3api put-bucket-lifecycle-configuration --bucket <bucket> --lifecycle-configuration file://lifecycle.json
   ```
   For each RGW daemon listed by `ceph orch ps --daemon_type rgw`, run `ceph config show client.<daemon_name> rgw_lc_debug_interval`; if it fails, run `ceph config show <daemon_name> rgw_lc_debug_interval`. Put the form that prints `60` into `rgw_daemons`. If neither form prints a value, stop: `preflight` will exit 1.
5. Execute pipeline: `preflight` -> `warp put` -> `wait --phase settle` -> `collect` -> capture Grafana dashboards -> `pack`.
6. Restore cluster settings: `ceph config rm client.rgw rgw_lc_debug_interval`, restart RGW, reinstall Lua script if needed for subsequent runs.

**Analysis on Development Machine:**
Extract both archives into `docs/PLANS/bench-lifecycle/evidence/<RUN_ID>/`, run `export` for each:
```bash
rgw-tiering-bench export --evidence docs/PLANS/bench-lifecycle/evidence/<RUN_A>
rgw-tiering-bench export --evidence docs/PLANS/bench-lifecycle/evidence/<RUN_B>
```
Then run compare:
```bash
rgw-tiering-bench compare --evidence docs/PLANS/bench-lifecycle/evidence/<RUN_A> --evidence docs/PLANS/bench-lifecycle/evidence/<RUN_B> --out docs/PLANS/bench-lifecycle/evidence/compare-<RUN_A>-<RUN_B>
```

---

## 2. Configuration Reference (`bench.json`) (§7)

The configuration file is strictly validated. Unknown fields, null values, and trailing tokens cause immediate rejection.

### 2.1. Example Schema (system = agent)
```json
{
  "system": "agent",
  "evidence_root": "/var/tmp/rgw-tiering-bench",
  "s3_endpoints": ["http://rgw-1:8080", "http://rgw-2:8080", "http://rgw-3:8080"],
  "s3_region": "us-east-1",
  "bucket": "bench-it",
  "target_storage_class": "GLACIER",
  "storage_classes": ["STANDARD", "COLD", "GLACIER"],
  "warp_cmd": ["warp"],
  "warp_version": "v1.6.1",
  "object_size": "4KiB",
  "object_count": 10000,
  "put_concurrent": 64,
  "put_tail_duration": "1s",
  "get_duration": "5m",
  "get_concurrent": 64,
  "list_interval_s": 10,
  "settle_timeout_s": 3600,
  "stall_window_s": 900,
  "resettle_timeout_s": 7200,
  "max_container_age_s": 3600,
  "ceph_cmd": ["cephadm", "shell", "--"],
  "docker_cmd": ["docker"],
  "ssh": {
    "user": "root",
    "options": ["-o", "BatchMode=yes"]
  },
  "hosts": [
    {"name": "rgw-1", "address": "rgw-1", "components": ["ingress"]},
    {"name": "rgw-2", "address": "rgw-2", "components": ["ingress"]},
    {"name": "rgw-3", "address": "rgw-3", "components": ["ingress"]},
    {"name": "agent-1", "address": "rgw-1", "components": ["agent", "transitiond"]},
    {"name": "agent-2", "address": "rgw-2", "components": ["agent", "transitiond"]}
  ],
  "agent_config_in_container": "/etc/rgw-tiering/agent.json",
  "prometheus_url": "http://prom-host:9095",
  "prometheus_step_s": 15,
  "grafana_url": "http://grafana-host:3000",
  "provenance_file": "/root/rgw-tiering/provenance.json"
}
```

### 2.2. Multiple agent shards
1. Each agent host runs one `agent` and one `transitiond` (1:1); list both components on the host in `bench.json`.
2. With `N` agent hosts, every agent config sets `agent_shard_count = N` and a distinct `agent_shard_index` in `0..N-1`; create one config file per host (for example `config/agent-0.json`) and set `AGENT_CONFIG_FILE` in that host's `.env`.
3. Preflight checks that all agents return the same `day_seconds` and that shard indexes form a permutation of `0..N-1`, and records `preflight/agent_shards.json`.
4. Changing `N` requires stopping every agent first; `reconcile` is not sharded and runs as a single instance.
5. Background schedule OID reaping is tuned with `schedule_reap_workers` and `schedule_reap_ops_per_sec`.

### 2.3. Example Schema (system = lifecycle)
```json
{
  "system": "lifecycle",
  "evidence_root": "/var/tmp/rgw-tiering-bench",
  "s3_endpoints": ["http://rgw-1:8080", "http://rgw-2:8080", "http://rgw-3:8080"],
  "s3_region": "us-east-1",
  "bucket": "bench-lc",
  "target_storage_class": "GLACIER",
  "storage_classes": ["STANDARD", "COLD", "GLACIER"],
  "lifecycle_config_file": "compose/config/lifecycle.json",
  "rgw_daemons": ["client.rgw.rgw-1.zone1"],
  "warp_cmd": ["warp"],
  "warp_version": "v1.6.1",
  "object_size": "4KiB",
  "object_count": 10000,
  "put_concurrent": 64,
  "put_tail_duration": "1s",
  "get_duration": "5m",
  "get_concurrent": 64,
  "list_interval_s": 10,
  "settle_timeout_s": 3600,
  "stall_window_s": 900,
  "resettle_timeout_s": 7200,
  "max_container_age_s": 3600,
  "ceph_cmd": ["cephadm", "shell", "--"],
  "docker_cmd": ["docker"],
  "ssh": {
    "user": "root",
    "options": ["-o", "BatchMode=yes"]
  },
  "hosts": [
    {"name": "rgw-1", "address": "rgw-1", "components": []},
    {"name": "rgw-2", "address": "rgw-2", "components": []},
    {"name": "rgw-3", "address": "rgw-3", "components": []}
  ],
  "prometheus_url": "http://prom-host:9095",
  "prometheus_step_s": 15,
  "grafana_url": "http://grafana-host:3000",
  "provenance_file": "/root/rgw-tiering/provenance.json"
}
```

With the sample policy (`ewma_alpha = 0.5`, `min_score` 1.0/0.25/0.0), the pilot timeline in `docs/PLANS/benchmark/evidence/plan_v1/20261008T014222Z/wait/settle/listing.jsonl` showed the agent transitioning objects to COLD after ~1 logical day and to GLACIER after ~3-4 logical days; the lifecycle thresholds (Days 1 and 3 in `compose/config/lifecycle.json`) ensure both systems traverse COLD without attempting to artificially match timings.

### 2.4. Credentials Handling
- S3 access credentials (`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`) are read exclusively from environment variables.
- Subprocesses invoking `warp` receive credentials via `WARP_ACCESS_KEY` and `WARP_SECRET_KEY` environment variables to prevent leaking keys into command-line arguments, process tables (`ps`), or command transcripts.

---

## 3. Subcommands Reference (§8)

All commands accept `--config bench.json`. Commands operating on a run accept `--run <RUN_ID>`.

- `preflight`: Performs cluster daemon version (Reef 18.2.5), bucket state, container uptime, clock offset, and Prometheus metric availability checks. Emits a new `RUN_ID`.

#### Preflight Validation Steps (§4.4)
1. **Run Directory Creation:** Creates `<evidence_root>/<RUN_ID>` and ensures it did not previously exist.
2. **Credential Validation:** Checks S3 access credentials (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`).
3. **Ceph Cluster Health:** Checks Ceph daemon versions (Reef 18.2.5), cluster status, health details, df, osd pool ls detail, and zonegroup placement list.
4. **Clock Offsets:** Checks clock offsets across all hosts relative to the local runner clock.
5. **Container Health:** Inspects containers (`docker inspect`), confirming they are running, `RestartCount == 0`, bounded `json-file` logging (`max-size`, `max-file`), and container age ≤ `max_container_age_s`.
6. **Container Provenance:** Validates running container image IDs against `provenance.json`.
7. **Agent Logical Day Duration:** Runs `rgw-tiering-agent mode get` on each host in `AgentHosts()`. Uses runner label `agent-mode-get` (for single-agent topology) or `agent-mode-get-<host>` (for multi-agent topologies). All agent hosts must return identical `day_seconds`.
8. **Configuration Extraction & Secret Scan:** Copies container configurations (`/etc/rgw-tiering/*.json`) to `config/<host>/` and scans for sensitive tokens.
8b. **Agent Shard Check:** For system `agent`, parses each agent's configuration from `config/<host>/agent.json`. Validates that `agent_shard_count` matches the number of agent hosts, and that each `agent_shard_index` is distinct and within `[0, agent_shard_count)`. Writes `preflight/agent_shards.json`.
9. **Bucket Inspection:** Queries bucket stats (`radosgw-admin bucket stats`) to check `intelligent-tiering` placement rule and empty bucket.
9b. **Bucket Lifecycle Check:** Confirms no active lifecycle configuration exists on the bucket for system `agent`.
10. **Warp Version & Metrics:** Checks `warp --version` matches `warp_version` and checks Prometheus metric availability.
11. **Manifest Generation:** Atomically writes `manifest.json`.

#### Preflight Artifacts
The preflight phase emits the following artifacts under `<evidence_root>/<RUN_ID>/`:
- `config/bench.json`: Complete benchmark configuration snapshot.
- `config/<host>/<component>.json`: Extracted container configurations.
- `provenance.json`: Verbatim copy of provenance metadata.
- `preflight/ceph_versions.json`: JSON output of `ceph versions`.
- `preflight/ceph_status.json`: JSON output of `ceph -s`.
- `preflight/ceph_health_detail.json`: JSON output of `ceph health detail`.
- `preflight/ceph_df.json`: JSON output of `ceph df`.
- `preflight/containers/<host>/rgw-tiering-<component>.json`: Output of `docker inspect`.
- `preflight/agent_shards.json`: Array of `{"host", "shard_count", "shard_index"}` records validating static sharding across agent hosts.
- `preflight/bucket_stats.json`: Output of `radosgw-admin bucket stats`.
- `preflight/bucket_lifecycle.json`: S3 bucket lifecycle inspection result.
- `preflight/warp_version.txt`: Output of `warp --version`.
- `preflight/prom_availability.json`: Prometheus endpoint probe results (if configured).
- `manifest.json`: Run manifest containing system, day_seconds, host clock offsets, and provenance checks.

- `warp put`: Uploads exactly `object_count` objects via Warp prepare phase with fixed flags (`--objects`, `--noclear`, `--full`). Records listing and tail GET metrics.
- `wait`: Polls bucket object distribution every `list_interval_s`.
  - `--phase settle`: Blocks until all observed objects reach `target_storage_class`.
  - `--phase resettle`: Blocks until access-induced promotions settle back into `target_storage_class`. When `system == "lifecycle"`, `wait --phase resettle` is rejected with exit code 2.
- `warp get`: Generates S3 GET access workload using `warp get --list-existing --full`. When `system == "lifecycle"`, `warp get` is rejected with exit code 2 (settle-only execution).
- `collect`: Gathers stdout/stderr container logs, Docker inspect state, post-run container check, and queries Prometheus metric time ranges. Under `system == "lifecycle"`, container inspection is omitted and native RGW LC commands are executed.
- `pack`: Scans the run evidence directory for sensitive tokens (CephX keys, AWS secrets, private keys). Warp benchdata files (`warp/put/warp-put.csv.zst` and `warp/get/warp-get.csv.zst`) are exempted from secret scanning because Warp does not record credentials into benchdata; all other files in the run directory are scanned. Upon passing, compresses evidence into `<RUN_ID>.tar.gz` and calculates SHA256 checksums. Re-running pack for the same run replaces its tar archive and checksum entry; a failed run preserves the previous tar archive and SHA256SUMS.
- `export`: Reads evidence locally and generates deterministic, sorted CSV series into `graphs/` for plotting. Also produces `settle_summary.csv` summarizing transition timing bounds (`first_lo_s`, `first_hi_s`, `all_lo_s`, `all_hi_s`, `ramp_min_s`, `ramp_max_s`, `rate_min_obj_s`, `rate_max_obj_s`) from `t0` (last successful PUT end). Output is replaced atomically as a whole set; if only cleaning up the old backup fails after the new output has been published, the command still exits 0 and prints a warning with the path that needs manual removal.
- `compare`: Compares two exported evidence directories (`--evidence <dir_A> --evidence <dir_B> --out <dir>`), checking consistency across `object_count`, `object_size`, `storage_classes`, `target_storage_class`, `list_interval_s`, and `day_seconds`. Produces concatenated `compare.csv` and metadata `compare.json`.
- `mark`: Appends manual operational events (e.g. restarts or configuration changes) into `phases.jsonl`.

### 3.1. RGW Lifecycle Probes (Reef v18.2.5)
- Probe P-01 (running RGW config): `preflight` reads each LC option with `ceph config show <who> <option>`, which is served by `ceph-mgr` and returns the value the running daemon uses. `ceph config get` is not used: it returns the monitor config database value, which can differ from the running value (daemon not restarted, local override). The build-host vstart cluster runs without `ceph-mgr` (`WITH_MGR=OFF`, `MGR=0`), so `config show` never returns there; the validation harness sets `ceph_cmd` to a test-only shim that answers `ceph config show <who> <option>` from the daemon admin socket (`ceph --admin-daemon <asok> config get <option>`). On vstart, `<who>` is `client.rgw.8000`. The `<who>` form accepted on the cephadm dev cluster has not been probed; see runbook §1.6 Run B step 4.
- Probe P-02 (script absent exit code and stdout): Exit code 0, stdout `no script exists for context: postrequest`.

---

## 4. Permissions & Socket Setup (§6.5)

To allow unprivileged container operation without compromising host isolation:

- **UID / GID:** Container processes run as `10001:10001` (`TIERING_UID:TIERING_GID`).
- **Socket Directories:**
  ```bash
  install -d -o 10001 -g 10001 -m 0755 /run/rgw-tiering-ingress
  install -d -o 10001 -g 10001 -m 0755 /run/rgw-tiering-transition
  ```
- **Socket Permissions:**
  - `ingress` automatically sets permission `0666` on its Unix datagram socket `/run/rgw-tiering-ingress/access.sock`. This allows the RGW daemon (running as user `ceph` inside its container) to forward access event datagrams.
  - `transitiond` binds a Unix domain socket with permissions `0660`. Because `agent` runs under the same UID/GID (`10001:10001`), communication between agent and transitiond succeeds without root privileges.
- **Keyrings:**
  Host CephX keyrings must be readable by GID 10001:
  ```bash
  chown root:10001 /etc/ceph/ceph.client.rgw-tier*.keyring
  chmod 0640 /etc/ceph/ceph.client.rgw-tier*.keyring
  ```
- **Docker Logging:**
  Containers use `driver: json-file` with `max-size: "256m"` and `max-file: "4"` (at most 1 GiB per container). Preflight rejects a container whose json-file log has no `max-size` or `max-file`. `docker logs` reads all rotated files; if the agent log still lost its head (no `startup` event as the first line), `collect` records a `logs` error. Operators may also set `log-opts` in `/etc/docker/daemon.json` on each host as a second bound.

---

## 5. CephX Identity Setup (§6.6)

Three dedicated CephX service identities are required:

1. `client.rgw-tiering-agent`
2. `client.rgw-tier-transition`
3. `client.rgw-tiering-ingress`

### Sample Generation Commands
```bash
ceph auth get-or-create client.rgw-tiering-agent \
  mon 'allow r' \
  osd 'allow rwx' \
  -o /etc/ceph/ceph.client.rgw-tiering-agent.keyring

ceph auth get-or-create client.rgw-tier-transition \
  mon 'allow r' \
  osd 'allow rwx' \
  -o /etc/ceph/ceph.client.rgw-tier-transition.keyring

ceph auth get-or-create client.rgw-tiering-ingress \
  mon 'allow r' \
  osd 'allow rwx' \
  -o /etc/ceph/ceph.client.rgw-tiering-ingress.keyring
```

> **Note:** The `osd 'allow rwx'` capability specified above is an experimental/test configuration used in the lab environment. Production deployment policies should restrict pool capabilities strictly to the relevant control and data pools (`pool=tiering-control`, etc.).

---

## 6. Warp v1.6.1 Probe Format Findings (§8.2, §8.3a)

During milestone M2 validation on Ceph Reef v18.2.5, empirical tests with MinIO Warp v1.6.1 established the following format specifications:

### 6.1. File Compression & Encoding
- Warp `--benchdata <prefix>` with `--full` produces `<prefix>.csv.zst`.
- The archive is compressed with Facebook Zstandard (`zstd`, magic bytes `0x28 0xb5 0x2f 0xfd`).
- The decompressed stream is **Tab-Separated Values (TSV)**, not comma-separated, UTF-8 encoded.

### 6.2. Column Schema
The decompressed TSV header consists of 15 columns:
```text
idx	thread	op	client_id	n_objects	bytes	endpoint	file	error	start	first_byte	last_byte	end	duration_ns	cat
```
- Timestamps (`start`, `first_byte`, `last_byte`, `end`) are RFC3339Nano formatted.
- `cat` indicates request category integer.
- The final line of the TSV output is a metadata comment prefixed with `#` containing the full warp invocation command line. Parsers must skip `#` comment lines.

### 6.3. Prepare Phase PUT Operations
- In `warp get --objects N --benchdata ... --full`, Warp executes a preparation phase where it uploads `N` objects before starting the GET benchmark.
- **Probe Finding:** All prepare-phase PUT requests **are fully recorded** in the raw `--full` TSV records.
- In stdout, Warp outputs:
  ```text
  Operation: PUT. Concurrency: 0
  Skipping PUT too few samples. Longer benchmark run required for reliable results.
  ```
  While Warp's internal analyzer skips statistical throughput analysis for the preparation phase, records are kept verbatim in `<run>/warp/put/warp-put.csv.zst`; the tool does not parse them, and `export` does not read them.
- Warp appends a small duration of GET requests (tail GETs) during the prepare phase. These tail GET operations are documented in `analyze.json`.
