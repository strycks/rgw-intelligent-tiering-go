#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# vstart_bluestore.sh — Starts a fresh BlueStore vstart cluster for rgw-tier-transition tests.
#
# Responsibility: Sets up a 1-MON, 1-OSD (BlueStore), 1-RGW Ceph cluster on /scratch/vstart.
# Inputs/Outputs: CLI flags -> Ceph cluster on /scratch/vstart, /scratch/vstart/runtime/vstart-test.env.
# Ownership: Integration test cluster deployment script.
# What it does NOT do: Does not run test suites or modify helper runtime.

set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
project_dir=$(cd -- "$script_dir/../../.." && pwd)

if [ -z "${CEPH_SOURCE:-}" ]; then
  if [ -d "/work/rgw-tier-helper/source/ceph-v18.2.5" ]; then
    ceph_source="/work/rgw-tier-helper/source/ceph-v18.2.5"
  elif [ -d "$project_dir/scripts/rgw-tier-helper/source/ceph-v18.2.5" ]; then
    ceph_source="$project_dir/scripts/rgw-tier-helper/source/ceph-v18.2.5"
  else
    ceph_source="$project_dir/source/ceph-v18.2.5"
  fi
else
  ceph_source="$CEPH_SOURCE"
fi

if [ -z "${CEPH_BUILD:-}" ]; then
  if [ -d "/work/rgw-tier-helper/ceph-build" ]; then
    ceph_build="/work/rgw-tier-helper/ceph-build"
  elif [ -d "$project_dir/scripts/rgw-tier-helper/ceph-build" ]; then
    ceph_build="$project_dir/scripts/rgw-tier-helper/ceph-build"
  else
    ceph_build="$project_dir/ceph-build"
  fi
else
  ceph_build="$CEPH_BUILD"
fi

vstart_dest="/scratch/vstart"
rgw_port="${RGW_PORT:-8000}"
test_user="${RGW_TEST_USER:-tier-test-user}"
test_bucket="${RGW_TEST_BUCKET:-tier-test}"
versioned_bucket="${RGW_VERSIONED_BUCKET:-tier-versioned}"
assume_yes=0
cluster_start_attempted=0
helper_keyring_tmp=""

on_exit() {
  local exit_code=$?
  if [ -n "$helper_keyring_tmp" ] && [ -e "$helper_keyring_tmp" ]; then
    rm -f -- "$helper_keyring_tmp"
  fi
  if [ $exit_code -ne 0 ] && [ $cluster_start_attempted -eq 1 ]; then
    echo "NOTE: setup failed after vstart was invoked; inspect test daemons with: pgrep -af 'ceph-mon|ceph-osd|radosgw'" >&2
  fi
}

trap on_exit EXIT

usage() {
  cat <<'EOF'
Usage: vstart_bluestore.sh [--yes] [--help]

Creates a fresh one-MON, one-BlueStore-OSD, and one-RGW Ceph test cluster on /scratch/vstart:
  * verifies /scratch mount and filesystem label tier-scratch;
  * creates default.rgw.buckets.cold;
  * maps storage class COLD to that pool;
  * restarts only RGW so it reads the new placement;
  * creates an S3 test user, tier-test and tier-versioned buckets;
  * creates client.rgw-tier-helper CephX identity and keyring.

Options:
  --yes    Skip confirmation prompt and allow stopping existing daemons via stop.sh
  --help   Show this help message
EOF
}

die() {
  echo "ERROR: $*" >&2
  exit 1
}

need_executable() {
  [ -x "$1" ] || die "missing executable: $1"
}

need_command() {
  command -v "$1" >/dev/null 2>&1 || die "missing required command: $1"
}

wait_for_command() {
  local label="$1"
  local attempts="$2"
  shift 2
  local attempt
  for attempt in $(seq 1 "$attempts"); do
    if "$@" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  die "timed out waiting for $label"
}

osd_is_ready() {
  "$ceph_build/bin/ceph" osd dump --format json \
    -c "$vstart_dest/ceph.conf" --connect-timeout 2 \
    | jq -e '[.osds[] | select(.up == 1 and .["in"] == 1)] | length >= 1' >/dev/null
}

pid_is_live() {
  local pid_file="$1"
  [ -r "$pid_file" ] || return 1
  local pid
  read -r pid < "$pid_file" || return 1
  [[ "$pid" =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null
}

pid_is_expected_rgw() {
  local pid_file="$1"
  pid_is_live "$pid_file" || return 1
  local pid actual_executable expected_executable
  read -r pid < "$pid_file"
  actual_executable=$(readlink -f -- "/proc/$pid/exe" 2>/dev/null) || return 1
  expected_executable=$(readlink -f -- "$ceph_build/bin/radosgw") || return 1
  [ "$actual_executable" = "$expected_executable" ]
}

check_and_stop_existing_daemons() {
  local running=0
  local daemon
  for daemon in ceph-mon ceph-osd radosgw; do
    local exp_bin
    exp_bin=$(readlink -f -- "$ceph_build/bin/$daemon" 2>/dev/null) || continue
    for proc_exe in /proc/[0-9]*/exe; do
      local p_bin
      p_bin=$(readlink -f -- "$proc_exe" 2>/dev/null) || continue
      if [ "$p_bin" = "$exp_bin" ]; then
        running=1
        break 2
      fi
    done
  done

  if [ $running -eq 1 ]; then
    if [ $assume_yes -ne 1 ]; then
      echo "ERROR: Ceph daemons from $ceph_build are running. Rerun with --yes to stop them via stop.sh." >&2
      exit 1
    fi
    echo "Stopping existing Ceph daemons via stop.sh..."
    if [ -f "$vstart_dest/ceph.conf" ]; then
      (cd "$ceph_build" && VSTART_DEST="$vstart_dest" "$ceph_source/src/stop.sh") || true
    fi
    if [ -f "$ceph_build/ceph.conf" ]; then
      (cd "$ceph_build" && "$ceph_source/src/stop.sh") || true
    fi

    local stopped=0
    for iter in $(seq 1 30); do
      local still_running=0
      for daemon in ceph-mon ceph-osd radosgw; do
        local exp_bin
        exp_bin=$(readlink -f -- "$ceph_build/bin/$daemon" 2>/dev/null) || continue
        for proc_exe in /proc/[0-9]*/exe; do
          local p_bin
          p_bin=$(readlink -f -- "$proc_exe" 2>/dev/null) || continue
          if [ "$p_bin" = "$exp_bin" ]; then
            still_running=1
            break 2
          fi
        done
      done
      if [ $still_running -eq 0 ]; then
        stopped=1
        break
      fi
      sleep 1
    done

    if [ $stopped -ne 1 ]; then
      die "Ceph daemons from $ceph_build are still running after stop.sh"
    fi
    echo "All existing Ceph daemons stopped successfully."
  fi
}

stop_rgw() {
  local pid_file="$vstart_dest/out/radosgw.$rgw_port.pid"
  if ! pid_is_expected_rgw "$pid_file"; then
    if pid_is_live "$pid_file"; then
      die "refusing to stop PID from stale or unexpected RGW pid file: $pid_file"
    fi
    return 0
  fi

  local pid
  read -r pid < "$pid_file"
  printf 'Stopping existing RGW PID %s...\n' "$pid"
  kill -TERM "$pid"

  local attempt
  for attempt in $(seq 1 30); do
    if ! pid_is_expected_rgw "$pid_file"; then
      return 0
    fi
    sleep 1
  done

  printf 'RGW PID %s did not stop after 30 seconds; sending SIGKILL...\n' "$pid" >&2
  kill -KILL "$pid" 2>/dev/null || true
  for attempt in $(seq 1 10); do
    if ! pid_is_expected_rgw "$pid_file"; then
      return 0
    fi
    sleep 1
  done
  die "RGW PID $pid still exists after SIGKILL"
}

start_rgw() {
  local rgw="$ceph_build/bin/radosgw"
  local conf="$vstart_dest/ceph.conf"
  local log="$vstart_dest/out/radosgw.$rgw_port.log"
  local admin_socket="$vstart_dest/out/radosgw.$rgw_port.asok"
  local pid_file="$vstart_dest/out/radosgw.$rgw_port.pid"
  local rgw_name="client.rgw.$rgw_port"

  mkdir -p "$vstart_dest/out/luarocks"
  rm -f -- "$pid_file" "$admin_socket"
  nohup "$rgw" \
    -c "$conf" \
    --log-file="$log" \
    --admin-socket="$admin_socket" \
    --pid-file="$pid_file" \
    --rgw_luarocks_location="$vstart_dest/out/luarocks" \
    -n "$rgw_name" \
    --rgw_frontends="beast port=$rgw_port" \
    >/dev/null 2>&1 &
}

while [ $# -gt 0 ]; do
  case "$1" in
    --yes)
      assume_yes=1
      ;;
    --help|-h)
      usage
      exit 0
      ;;
    *)
      usage >&2
      die "unknown option: $1"
      ;;
  esac
  shift
done

# 1. Verify /scratch filesystem and label per FIX_v5 §3.2
target="$(findmnt -n -o TARGET /scratch 2>/dev/null || true)"
label="$(findmnt -n -o LABEL /scratch 2>/dev/null || true)"
if [ "$target" != "/scratch" ] || [ "$label" != "tier-scratch" ]; then
  echo "ERROR: /scratch is not mounted or label is not tier-scratch (target='$target', label='$label')" >&2
  exit 2
fi

# 2. Check required commands and executables
need_command aws
need_command curl
need_command jq
need_command git
need_executable "$ceph_source/src/vstart.sh"
need_executable "$ceph_source/src/stop.sh"
need_executable "$ceph_build/bin/ceph"
need_executable "$ceph_build/bin/ceph-mon"
need_executable "$ceph_build/bin/ceph-osd"
need_executable "$ceph_build/bin/radosgw"
need_executable "$ceph_build/bin/radosgw-admin"

[[ "$rgw_port" =~ ^[0-9]+$ ]] && ((rgw_port >= 1024 && rgw_port <= 65535)) || \
  die "RGW_PORT must be an integer from 1024 to 65535"

expected_ceph_commit="a5b0e13f9c96f3b45f596a95ad098f51ca0ccce1"
actual_ceph_commit=$(git -C "$ceph_source" rev-parse HEAD 2>/dev/null) || \
  die "CEPH_SOURCE is not a readable Git checkout: $ceph_source"
[ "$actual_ceph_commit" = "$expected_ceph_commit" ] || \
  die "expected Reef v18.2.5 commit $expected_ceph_commit, found $actual_ceph_commit"

# 3. Check and stop existing Ceph daemons if --yes
check_and_stop_existing_daemons

if [ $assume_yes -ne 1 ]; then
  cat <<EOF
This creates a NEW local vstart BlueStore test cluster in:
  $vstart_dest

It uses --bluestore and vstart.sh -n. Existing vstart test data/config in
$vstart_dest will be replaced. Ceph source and compiled binaries are not
rebuilt or deleted.
EOF
  if ! read -r -p 'Continue? Type yes: ' answer; then
    die "confirmation requires an interactive terminal; rerun with --yes if intended"
  fi
  [ "$answer" = "yes" ] || die "cancelled"
fi

ceph="$ceph_build/bin/ceph"
rgw_admin="$ceph_build/bin/radosgw-admin"
conf="$vstart_dest/ceph.conf"
endpoint="http://127.0.0.1:$rgw_port"

mkdir -p "$vstart_dest"

printf 'Starting a fresh BlueStore vstart cluster on %s...\n' "$vstart_dest"
cluster_start_attempted=1
(
  cd "$ceph_build"
  VSTART_DEST="$vstart_dest" MON=1 OSD=1 MGR=0 RGW=1 MDS=0 FS=0 \
    "$ceph_source/src/vstart.sh" -n -x --bluestore --rgw_port "$rgw_port"
)

wait_for_command 'monitor quorum' 60 \
  "$ceph" -s -c "$conf" --connect-timeout 2
wait_for_command 'one OSD to become up and in' 60 osd_is_ready
wait_for_command 'initial RGW endpoint' 60 \
  curl -sS --connect-timeout 2 --max-time 3 -o /dev/null "$endpoint"

# 4. Verify BlueStore and /scratch storage per FIX_v5 §3.2
osd_store=$("$ceph" osd metadata 0 -c "$conf" 2>/dev/null | jq -r .osd_objectstore 2>/dev/null || true)
if [ "$osd_store" != "bluestore" ]; then
  die "OSD 0 objectstore is '$osd_store', expected 'bluestore'"
fi

if [ ! -e "$vstart_dest/dev/osd0/block" ]; then
  die "expected block device $vstart_dest/dev/osd0/block does not exist"
fi
printf 'BlueStore verified on OSD 0 with backing store in %s.\n' "$vstart_dest/dev/osd0/block"

# 5. Create COLD pool and placement mapping
printf 'Creating COLD pool and placement mapping...\n'
"$ceph" osd pool create default.rgw.buckets.cold 1 1 -c "$conf"
"$rgw_admin" zonegroup placement add \
  --rgw-zonegroup=default \
  --placement-id=default-placement \
  --storage-class=COLD \
  -c "$conf"
"$rgw_admin" zone placement add \
  --rgw-zone=default \
  --placement-id=default-placement \
  --storage-class=COLD \
  --data-pool=default.rgw.buckets.cold \
  -c "$conf"

"$ceph" osd pool ls -c "$conf" | grep -Fxq default.rgw.buckets.cold || \
  die "COLD pool was not created"
"$rgw_admin" zonegroup placement get \
  --rgw-zonegroup=default \
  --placement-id=default-placement \
  -c "$conf" \
  | jq -e '.. | strings | select(. == "COLD")' >/dev/null || \
  die "zonegroup does not advertise storage class COLD"
"$rgw_admin" zone placement get \
  --rgw-zone=default \
  --placement-id=default-placement \
  -c "$conf" \
  | jq -e '.. | strings | select(. == "default.rgw.buckets.cold")' >/dev/null || \
  die "zone does not map COLD to default.rgw.buckets.cold"
printf 'COLD pool and placement mapping confirmed.\n'

# 6. Restart RGW to load COLD placement
printf 'Restarting only RGW to load COLD placement...\n'
stop_rgw
start_rgw
wait_for_command 'new RGW process' 30 \
  pid_is_expected_rgw "$vstart_dest/out/radosgw.$rgw_port.pid"
wait_for_command 'RGW endpoint after placement restart' 60 \
  curl -sS --connect-timeout 2 --max-time 3 -o /dev/null "$endpoint"

# 7. Create dedicated CephX identity for the helper / transition daemon
printf 'Creating dedicated CephX identity client.rgw-tier-helper...\n'
helper_keyring_tmp=$(mktemp "$vstart_dest/helper.keyring.tmp.XXXXXX")
"$ceph" auth get-or-create client.rgw-tier-helper \
  mon 'allow r' \
  osd 'allow rwx' \
  -o "$helper_keyring_tmp" \
  -c "$conf"
chmod 600 "$helper_keyring_tmp"
mv -f -- "$helper_keyring_tmp" "$vstart_dest/helper.keyring"
helper_keyring_tmp=""

# 8. Create S3 test user and buckets
umask 077
install -d -m 700 "$vstart_dest/runtime"
s3_user_json="$vstart_dest/runtime/tier-test-user.json"
runtime_env="$vstart_dest/runtime/vstart-test.env"

printf 'Creating S3 test user and buckets...\n'
"$rgw_admin" user create \
  --uid="$test_user" \
  --display-name='Tier Test User' \
  -c "$conf" > "$s3_user_json"

aws_access_key=$(jq -r '.keys[0].access_key' "$s3_user_json")
aws_secret_key=$(jq -r '.keys[0].secret_key' "$s3_user_json")
[ -n "$aws_access_key" ] && [ "$aws_access_key" != "null" ] || die "could not read S3 access key"
[ -n "$aws_secret_key" ] && [ "$aws_secret_key" != "null" ] || die "could not read S3 secret key"

export AWS_ACCESS_KEY_ID="$aws_access_key"
export AWS_SECRET_ACCESS_KEY="$aws_secret_key"
export AWS_DEFAULT_REGION="us-east-1"
export AWS_PAGER=""
unset AWS_SESSION_TOKEN AWS_SECURITY_TOKEN

aws --endpoint-url "$endpoint" s3api create-bucket --bucket "$test_bucket"
aws --endpoint-url "$endpoint" s3api create-bucket --bucket "$versioned_bucket"
aws --endpoint-url "$endpoint" s3api put-bucket-versioning \
  --bucket "$versioned_bucket" \
  --versioning-configuration Status=Enabled
versioning_status=$(aws --endpoint-url "$endpoint" \
  s3api get-bucket-versioning --bucket "$versioned_bucket" \
  | jq -r '.Status // empty')
[ "$versioning_status" = "Enabled" ] || die "versioning was not enabled on $versioned_bucket"

test_bucket_id=$("$rgw_admin" bucket stats --bucket "$test_bucket" -c "$conf" | jq -r .id)
[ -n "$test_bucket_id" ] && [ "$test_bucket_id" != "null" ] || die "could not read bucket instance ID"
versioned_bucket_id=$("$rgw_admin" bucket stats --bucket "$versioned_bucket" -c "$conf" | jq -r .id)
[ -n "$versioned_bucket_id" ] && [ "$versioned_bucket_id" != "null" ] || die "could not read versioned bucket instance ID"

# 9. Output environment file (mode 600)
{
  printf '# Generated by %s. Contains test-only S3 credentials; do not commit.\n' "${BASH_SOURCE[0]##*/}"
  printf 'export VSTART_DEST=%q\n' "$vstart_dest"
  printf 'export CEPH_CONF=%q\n' "$conf"
  printf 'export CEPH_BIN=%q\n' "$ceph_build/bin"
  printf 'export DAEMON_KEYRING=%q\n' "$vstart_dest/helper.keyring"
  printf 'export DAEMON_ID=%q\n' "client.rgw-tier-helper"
  printf 'export S3_ENDPOINT=%q\n' "$endpoint"
  printf 'export AWS_ACCESS_KEY_ID=%q\n' "$aws_access_key"
  printf 'export AWS_SECRET_ACCESS_KEY=%q\n' "$aws_secret_key"
  printf 'export AWS_DEFAULT_REGION=%q\n' "us-east-1"
  printf 'export AWS_PAGER=%q\n' ""
  printf 'unset AWS_SESSION_TOKEN AWS_SECURITY_TOKEN\n'
  printf 'export RGW_TEST_USER=%q\n' "$test_user"
  printf 'export RGW_TEST_BUCKET=%q\n' "$test_bucket"
  printf 'export TEST_BUCKET_ID=%q\n' "$test_bucket_id"
  printf 'export RGW_VERSIONED_BUCKET=%q\n' "$versioned_bucket"
  printf 'export VERSIONED_BUCKET_ID=%q\n' "$versioned_bucket_id"
  printf 'export COLD_CLASS=%q\n' "COLD"
  printf 'export PLACEMENT_ID=%q\n' "default-placement"
  printf 'export COLD_POOL=%q\n' "default.rgw.buckets.cold"
} > "$runtime_env"
chmod 600 "$runtime_env" "$s3_user_json"

# 10. Record cluster verification if WS is set
if [ -n "${WS:-}" ] && [ -d "${WS:-}/setup" ]; then
  {
    echo "osd_objectstore: $osd_store"
    echo "block_path: $vstart_dest/dev/osd0/block"
    echo "rgw_endpoint: $endpoint"
    echo "test_bucket: $test_bucket ($test_bucket_id)"
    echo "versioned_bucket: $versioned_bucket ($versioned_bucket_id)"
  } > "$WS/setup/cluster.txt"
fi

printf '\nBlueStore vstart cluster is ready.\n'
printf '  Endpoint:        %s\n' "$endpoint"
printf '  VSTART_DEST:     %s\n' "$vstart_dest"
printf '  CEPH_CONF:       %s\n' "$conf"
printf '  COLD pool:       default.rgw.buckets.cold\n'
printf '  Test bucket:     %s (instance %s)\n' "$test_bucket" "$test_bucket_id"
printf '  Versioned bucket: %s (instance %s)\n' "$versioned_bucket" "$versioned_bucket_id"
printf '  Helper CephX:    client.rgw-tier-helper\n'
printf '\nTo load environment variables in your test shell:\n'
printf '  source %q\n' "$runtime_env"
