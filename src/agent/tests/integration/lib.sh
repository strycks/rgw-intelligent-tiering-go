#!/usr/bin/env bash
# Purpose: Shared library helper functions for rgw-tiering-agent integration tests.
# Spec reference: PLAN_v1.md §21.4, §21.5.
# Key Invariant: Exact key encoding; binary omap keys passed via files, never raw shell strings.
# Boundary: Used by run.sh, setup.sh, and cases/*.sh.

set -euo pipefail

: "${WS:?WS environment variable must be set}"
: "${CEPH_BUILD:=/work/rgw-tier-helper/ceph-build}"

if [[ -f "${WS}/run/vstart-test.env" ]]; then
  # shellcheck source=/dev/null
  source "${WS}/run/vstart-test.env"
elif [[ -f "/work/rgw-tier-helper/runtime/vstart-test.env" ]]; then
  # shellcheck source=/dev/null
  source "/work/rgw-tier-helper/runtime/vstart-test.env"
fi

conf="${CEPH_BUILD}/ceph.conf"
rgw_admin="${CEPH_BUILD}/bin/radosgw-admin"
rados_bin="${CEPH_BUILD}/bin/rados"
endpoint="${RGW_ENDPOINT:-http://127.0.0.1:8000}"

# Assertion tracking for the current test case
declare -a CURRENT_ASSERTIONS=()
CURRENT_STATUS="PASS"

reset_assertions() {
  CURRENT_ASSERTIONS=()
  CURRENT_STATUS="PASS"
}

record_assertion() {
  local name="$1"
  local expected="$2"
  local actual="$3"
  local ok="$4"

  if [[ "$ok" != "true" ]]; then
    CURRENT_STATUS="FAIL"
  fi

  local json_assert
  json_assert=$(python3 -c '
import sys, json
print(json.dumps({
    "name": sys.argv[1],
    "expected": sys.argv[2],
    "actual": sys.argv[3],
    "ok": sys.argv[4] == "true"
}))' "$name" "$expected" "$actual" "$ok")

  CURRENT_ASSERTIONS+=("$json_assert")
}

float_eq() {
  python3 -c '
import sys
a = float(sys.argv[1])
b = float(sys.argv[2])
diff = abs(a - b)
sys.exit(0 if diff <= 1e-12 else 1)
' "$1" "$2"
}

write_result() {
  local id="$1"
  local status="${2:-$CURRENT_STATUS}"
  local out_file="${WS}/tests/integration/results/${id}.json"
  mkdir -p "$(dirname "$out_file")"

  local asserts_json="[]"
  if [[ ${#CURRENT_ASSERTIONS[@]} -gt 0 ]]; then
    asserts_json=$(python3 -c '
import sys, json
items = [json.loads(a) for a in sys.argv[1:]]
print(json.dumps(items))
' "${CURRENT_ASSERTIONS[@]}")
  fi

  local evidence_dir="results/${id}"
  python3 -c '
import sys, json
data = {
    "id": sys.argv[1],
    "status": sys.argv[2],
    "assertions": json.loads(sys.argv[3]),
    "evidence": [sys.argv[4]]
}
with open(sys.argv[5], "w") as f:
    json.dump(data, f, indent=2)
' "$id" "$status" "$asserts_json" "$evidence_dir" "$out_file"
}

bucket_id() {
  local bucket="$1"
  "$rgw_admin" bucket stats --bucket "$bucket" -c "$conf" | jq -r .id
}

key_hex() {
  python3 -c '
import sys
name = sys.argv[1].encode("utf-8")
if len(sys.argv) > 2 and sys.argv[2]:
    ver = sys.argv[2].encode("utf-8")
    k = name + b"\xff" + ver
else:
    k = name
print(k.hex())
' "$@"
}

agent() {
  "$WS/bin/rgw-tiering-agent" "$@" --config "$WS/agent.json"
}

agent_hooks() {
  local hook="$1"
  shift
  RGW_TIERING_AGENT_TEST_HOOK="$hook" "$WS/bin/rgw-tiering-agent-testhooks" "$@" --config "$WS/agent.json"
}

inspect_json() {
  local bucket="$1"
  local k_hex="$2"
  local b_id
  b_id=$(bucket_id "$bucket")
  agent inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
}

wait_day_closed() {
  local d="$1"
  local target
  target=$(( (d + 1) * 60 + 10 + 1 ))
  while true; do
    local now
    now=$(date +%s)
    if [[ $now -ge $target ]]; then
      break
    fi
    sleep 1
  done
}

wait_fresh_day() {
  local now
  now=$(date +%s)
  local target
  target=$(( ((now / 60) + 1) * 60 + 12 ))
  local sleep_s=$(( target - now ))
  if [[ $sleep_s -gt 0 ]]; then
    sleep "$sleep_s"
  fi
}

wait_flush() {
  sleep 5
}

cnt_value() {
  local bucket="$1"
  local k_hex="$2"
  local b_id
  b_id=$(bucket_id "$bucket")

  local tmp_key
  tmp_key=$(mktemp "${WS}/tmp_key.XXXXXX")
  python3 -c 'import sys; sys.stdout.buffer.write(bytes.fromhex(sys.argv[1]))' "$k_hex" > "$tmp_key"

  local tmp_val
  tmp_val=$(mktemp "${WS}/tmp_val.XXXXXX")

  local effNS="tiering-v1-d60"
  local val=0

  for oid in $("$rados_bin" -c "$conf" -p tiering-cnt -N "$effNS" ls 2>/dev/null | grep -F "${b_id}"); do
    if "$rados_bin" -c "$conf" -p tiering-cnt -N "$effNS" getomapval "$oid" --omap-key-file "$tmp_key" "$tmp_val" >/dev/null 2>&1; then
      val=$(python3 -c 'import sys, struct; d = open(sys.argv[1], "rb").read(); print(struct.unpack("<q", d)[0] if len(d)==8 else int(d.decode()))' "$tmp_val" 2>/dev/null || echo 0)
      if [[ "$val" -ne 0 ]]; then
        break
      fi
    fi
  done

  rm -f "$tmp_key" "$tmp_val"
  echo "$val"
}

schedule_has() {
  local d="$1"
  local bucket="$2"
  local k_hex="$3"
  local b_id
  b_id=$(bucket_id "$bucket")

  local tmp_key
  tmp_key=$(mktemp "${WS}/tmp_key.XXXXXX")
  python3 -c 'import sys; sys.stdout.buffer.write(bytes.fromhex(sys.argv[1]))' "$k_hex" > "$tmp_key"

  local tmp_val
  tmp_val=$(mktemp "${WS}/tmp_val.XXXXXX")

  local effNS="tiering-v1-d60"
  local has=1

  for oid in $("$rados_bin" -c "$conf" -p tiering-schedule -N "$effNS" ls 2>/dev/null | grep -E "^${d}\.\..*${b_id}\."); do
    if "$rados_bin" -c "$conf" -p tiering-schedule -N "$effNS" getomapval "$oid" --omap-key-file "$tmp_key" "$tmp_val" >/dev/null 2>&1; then
      has=0
      break
    fi
  done

  rm -f "$tmp_key" "$tmp_val"
  return "$has"
}
