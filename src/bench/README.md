# Pilot Benchmark Tool (`rgw-tiering-bench`)

This directory contains the pilot benchmark harness and tooling for intelligent storage tiering on Ceph Object Gateway (RGW).

The benchmark tool orchestrates end-to-end evaluation runs of RGW with intelligent tiering components (`rgw-tiering-agent`, `rgw-tiering-ingress`, `rgw-tiering-transitiond`), measuring PUT/GET client performance, tier transition settling curves, container operational health, and cluster-level metrics.

---

## 1. Operator Runbook (§14)

### 1.1. Prerequisites & Build on Build VM
1. From development repository root, build container images and sender Lua module:
   ```bash
   ./src/bench/container/build-on-vm.sh
   ```
   Artifacts will be produced at `build-host:/scratch/bench/out/<tag>/`:
   - Stripped container image archives: `rgw-tiering-agent.<tag>.tar.gz`, `rgw-tiering-ingress.<tag>.tar.gz`, `rgw-tiering-transitiond.<tag>.tar.gz`
   - Stripped Lua sender library: `sender/rgw_tiering_sender.so`
   - Provenance manifest: `provenance.json`
   - Stripped benchmark orchestrator binary: `bin/rgw-tiering-bench`
2. Copy `images/*.tar.gz`, `provenance.json`, `sender/rgw_tiering_sender.so`, `src/bench/compose/`, and `rgw-tiering-bench` to the target cluster nodes.

### 1.2. Host & Container Preparation on Cluster
1. **Load Images:**
   - On the agent host:
     ```bash
     docker load -i rgw-tiering-agent.<tag>.tar.gz
     docker load -i rgw-tiering-transitiond.<tag>.tar.gz
     ```
   - On each RGW host (1..3):
     ```bash
     docker load -i rgw-tiering-ingress.<tag>.tar.gz
     ```
2. **CephX Credentials and Permissions:**
   - Generate CephX identities and keyrings (see [§5 CephX Setup](#5-cephx-identity-setup-66)).
   - Set up host socket directories and permissions (see [§4 Permissions & Socket Setup](#4-permissions--socket-setup-65)).
3. **Lua Postrequest Script:**
   - Place `rgw_tiering_sender.so` into the RGW host luarocks/library search path.
   - Upload the Lua postrequest script:
     ```bash
     radosgw-admin script put --context=postrequest --infile=/path/to/postrequest.lua
     ```
   - Ensure the module path and unix datagram socket path configured in the script match the container socket mount `/run/rgw-tiering-ingress/ingress.sock`.
4. **Deploy Containers via Docker Compose:**
   - On each host, configure `.env` based on `compose/env.example` specifying `TAG`, `CEPH_CONF`, and keyring paths.
   - On agent host:
     ```bash
     cd compose
     docker compose --profile agent down
     docker compose --profile agent up -d
     ```
   - On each RGW host:
     ```bash
     cd compose
     docker compose --profile ingress down
     docker compose --profile ingress up -d
     ```
5. **Initialize Bucket & Set Agent Logical Day:**
   - Create the target bucket with `intelligent-tiering` placement:
     ```bash
     aws --endpoint-url http://<rgw-endpoint> s3 mb s3://bench-it
     ```
   - Set logic day compression (e.g. 60s per logical day for test runs):
     ```bash
     docker exec rgw-tiering-agent rgw-tiering-agent mode set --config /etc/rgw-tiering/agent.json --day-seconds 60
     ```

### 1.3. Executing the Benchmark Run Pipeline
Run the benchmark orchestration subcommands sequentially:

```bash
# 1. Preflight validation
rgw-tiering-bench preflight --config bench.json
# Outputs generated RUN_ID, e.g. 20261008T014222Z

# 2. Upload N objects (PUT phase)
rgw-tiering-bench warp put --config bench.json --run <RUN_ID>

# 3. Wait for all objects to transition to target tier (GLACIER)
rgw-tiering-bench wait --config bench.json --run <RUN_ID> --until settled

# 4. Generate access traffic (GET phase)
rgw-tiering-bench warp get --config bench.json --run <RUN_ID>

# 5. Wait for access-induced demotions / promotions to quiet down
rgw-tiering-bench wait --config bench.json --run <RUN_ID> --until quiet

# 6. Collect all logs and post-run state
rgw-tiering-bench collect --config bench.json --run <RUN_ID>

# 7. Run automated verification checks (V-01..V-15)
rgw-tiering-bench verify --config bench.json --run <RUN_ID>

# 8. Scan for credentials and package evidence into tar.gz
rgw-tiering-bench pack --config bench.json --run <RUN_ID>
```

### 1.4. Analysis on Development Machine
Copy `<RUN_ID>.tar.gz` to development workstation and extract to `docs/PLANS/benchmark/evidence/<RUN_ID>/`:

```bash
# Generate CSV series for graphs
rgw-tiering-bench export --evidence docs/PLANS/benchmark/evidence/<RUN_ID>

# Generate comprehensive markdown report
rgw-tiering-bench report --evidence docs/PLANS/benchmark/evidence/<RUN_ID>
```

---

## 2. Configuration Reference (`bench.json`) (§7)

The configuration file is strictly validated. Unknown fields, null values, and trailing tokens cause immediate rejection.

### 2.1. Example Schema
```json
{
  "evidence_root": "/var/tmp/rgw-tiering-bench",
  "s3_endpoints": ["http://rgw-1:8080", "http://rgw-2:8080", "http://rgw-3:8080"],
  "s3_region": "us-east-1",
  "bucket": "bench-it",
  "target_storage_class": "GLACIER",
  "storage_classes": ["STANDARD", "COLD", "GLACIER"],
  "warp_cmd": ["warp"],
  "warp_version": "v1.6.1",
  "object_size": "4KiB",
  "object_count": 100000,
  "put_concurrent": 64,
  "put_tail_duration": "1s",
  "get_duration": "5m",
  "get_concurrent": 64,
  "expected_gets": 50000,
  "list_interval_s": 300,
  "settle_timeout_s": 21600,
  "quiet_window_s": 900,
  "quiet_timeout_s": 7200,
  "health_interval_s": 60,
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
    {"name": "agent-1", "address": "rgw-1", "components": ["agent", "transitiond"]}
  ],
  "agent_config_in_container": "/etc/rgw-tiering/agent.json",
  "control_pool": "tiering-control",
  "base_namespace": "tiering-v1",
  "inspect_sample": 1000,
  "prometheus_url": "http://prom-host:9095",
  "prometheus_step_s": 15,
  "grafana_url": "http://grafana-host:3000",
  "provenance_file": "/root/rgw-tiering/provenance.json"
}
```

### 2.2. Credentials Handling
- S3 access credentials (`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`) are read exclusively from environment variables.
- Subprocesses invoking `warp` receive credentials via `WARP_ACCESS_KEY` and `WARP_SECRET_KEY` environment variables to prevent leaking keys into command-line arguments, process tables (`ps`), or command transcripts.

---

## 3. Subcommands Reference (§8)

All commands accept `--config bench.json`. Commands operating on a run accept `--run <RUN_ID>`.

- `preflight`: Performs cluster health, daemon version (Reef 18.2.5), bucket state, container uptime, and Prometheus metric availability checks. Emits a new `RUN_ID`.
- `warp put`: Uploads exactly `object_count` objects via Warp prepare phase with fixed flags (`--objects`, `--noclear`, `--full`). Records listing and tail GET metrics.
- `wait`: Polls bucket object distribution every `list_interval_s` and cluster health/df every `health_interval_s`.
  - `--until settled`: Blocks until all `object_count` objects reach `target_storage_class`.
  - `--until quiet`: Blocks until storage class counts remain stable across `quiet_window_s`.
- `warp get`: Generates S3 GET access workload using `warp get --list-existing --full`. Parses per-second metrics and reads-per-object distributions.
- `collect`: Gathers stdout/stderr container logs, Docker inspect state, post-run Ceph DF and status, and queries Prometheus metric time ranges.
- `verify`: Executes the fixed 15-point verification registry (V-01 through V-15).
- `pack`: Scans the run evidence directory for sensitive tokens (CephX keys, AWS secrets, private keys). Upon passing, compresses evidence into `<RUN_ID>.tar.gz` and calculates SHA256 checksums.
- `export`: Reads evidence locally and generates deterministic, sorted CSV series into `graphs/` for plotting.
- `report`: Synthesizes all run evidence and graph data into `report.md` covering all 10 specification sections (§13).
- `mark`: Appends manual operational events (e.g. restarts or configuration changes) into `phases.jsonl`.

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
  - `ingress` automatically sets permission `0666` on its Unix datagram socket. This allows the RGW daemon (running as user `ceph` inside its container) to forward access event datagrams.
  - `transitiond` binds a Unix domain socket with permissions `0660`. Because `agent` runs under the same UID/GID (`10001:10001`), communication between agent and transitiond succeeds without root privileges.
- **Keyrings:**
  Host CephX keyrings must be readable by GID 10001:
  ```bash
  chown root:10001 /etc/ceph/ceph.client.rgw-tier*.keyring
  chmod 0640 /etc/ceph/ceph.client.rgw-tier*.keyring
  ```
- **Docker Logging:**
  Containers must use `driver: json-file` with no log rotation (`max-size` unset) during benchmark runs to avoid log rate-limiting or message dropping.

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
- In stdout, Warp reports:
  ```text
  Operation: PUT. Concurrency: 0
  Skipping PUT too few samples. Longer benchmark run required for reliable results.
  ```
  While Warp's internal analyzer skips statistical throughput analysis for the preparation phase, `rgw-tiering-bench` parses every individual PUT record from the raw TSV stream, computing exact per-second throughput and latency percentiles.
- Warp appends a small duration of GET requests (tail GETs) during the prepare phase. These tail GET operations are isolated and recorded separately in `tail_gets.json` to monitor their impact on tiering settlement.
