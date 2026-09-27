#!/usr/bin/env bash
# Purpose: Ingress integration test cases (sender filter, operations, multipart, versioning).
# Spec reference: PLAN_v1.md §21.6 (I-ING-01..04, O-01).
# Key Invariant: Counts only successful data access (GET 200/206, PUT 200); ignores HEAD, LIST, multipart, copy.
# Boundary: Interacts with RGW via S3 API and verifies counters in tiering-cnt pool.

set -euo pipefail

I_ING_01() {
  reset_assertions
  local id="I-ING-01"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # 1. PUT object
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue > "${evidence_dir}/put.json"
  wait_flush

  # 2. Check counter == 1
  local cnt
  cnt=$(cnt_value it-unver "$k_hex")
  if [[ "$cnt" -eq 1 ]]; then
    record_assertion "counter_increment" "1" "$cnt" "true"
  else
    record_assertion "counter_increment" "1" "$cnt" "false"
  fi

  # 3. Check schedule hint in today OID
  local nowSec
  nowSec=$(date +%s)
  local today=$(( nowSec / 60 ))
  if schedule_has "$today" it-unver "$k_hex"; then
    record_assertion "schedule_hint_today" "true" "true" "true"
  else
    record_assertion "schedule_hint_today" "true" "false" "false"
  fi

  # Cleanup
  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}

I_ING_02() {
  reset_assertions
  local id="I-ING-02"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue > "${evidence_dir}/put.json"
  wait_flush
  local cnt_before
  cnt_before=$(cnt_value it-unver "$k_hex")

  # HEAD
  aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k" > "${evidence_dir}/head.json" 2>&1 || true
  # LIST
  aws --endpoint-url "$endpoint" s3api list-objects-v2 --bucket it-unver --prefix "$k" > "${evidence_dir}/list.json" 2>&1 || true
  # GET 404 (non-existent key)
  aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "non-existent-${RANDOM}" "${evidence_dir}/404.tmp" >/dev/null 2>&1 || true
  # GET 206 (Range request)
  aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" --range "bytes=0-0" "${evidence_dir}/206.tmp" >/dev/null 2>&1 || true

  wait_flush
  local cnt_after
  cnt_after=$(cnt_value it-unver "$k_hex")

  local delta=$(( cnt_after - cnt_before ))
  if [[ "$delta" -eq 1 ]]; then
    record_assertion "delta_equals_one" "1" "$delta" "true"
  else
    record_assertion "delta_equals_one" "1" "$delta" "false"
  fi

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}

I_ING_03() {
  reset_assertions
  local id="I-ING-03"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local kA="case-${id}-A-${RANDOM}"
  local kB="case-${id}-B-${RANDOM}"
  local kA_hex
  kA_hex=$(key_hex "$kA")
  local kB_hex
  kB_hex=$(key_hex "$kB")

  local part_file="${evidence_dir}/part.dat"
  dd if=/dev/urandom of="$part_file" bs=5M count=1 >/dev/null 2>&1

  # Create multipart upload
  local upload_id
  upload_id=$(aws --endpoint-url "$endpoint" s3api create-multipart-upload --bucket it-unver --key "$kA" | jq -r .UploadId)

  # Upload 2 parts
  local etag1
  etag1=$(aws --endpoint-url "$endpoint" s3api upload-part --bucket it-unver --key "$kA" --part-number 1 --upload-id "$upload_id" --body "$part_file" | jq -r .ETag)
  local etag2
  etag2=$(aws --endpoint-url "$endpoint" s3api upload-part --bucket it-unver --key "$kA" --part-number 2 --upload-id "$upload_id" --body "$part_file" | jq -r .ETag)

  # Complete multipart upload
  local parts_json="{\"Parts\": [{\"PartNumber\": 1, \"ETag\": $etag1}, {\"PartNumber\": 2, \"ETag\": $etag2}]}"
  aws --endpoint-url "$endpoint" s3api complete-multipart-upload --bucket it-unver --key "$kA" --upload-id "$upload_id" --multipart-upload "$parts_json" > "${evidence_dir}/complete.json"

  # Copy object to kB
  aws --endpoint-url "$endpoint" s3api copy-object --bucket it-unver --key "$kB" --copy-source "it-unver/$kA" > "${evidence_dir}/copy.json"

  wait_flush
  local cntA
  cntA=$(cnt_value it-unver "$kA_hex")
  local cntB
  cntB=$(cnt_value it-unver "$kB_hex")

  if [[ "$cntA" -eq 0 && "$cntB" -eq 0 ]]; then
    record_assertion "multipart_and_copy_skipped" "0,0" "${cntA},${cntB}" "true"
  else
    record_assertion "multipart_and_copy_skipped" "0,0" "${cntA},${cntB}" "false"
  fi

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$kA" >/dev/null 2>&1 || true
  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$kB" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}

I_ING_04() {
  reset_assertions
  local id="I-ING-04"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k="case-${id}-${RANDOM}"
  local put_out="${evidence_dir}/put.json"

  aws --endpoint-url "$endpoint" s3api put-object --bucket it-ver --key "$k" --body /etc/issue > "$put_out"
  local ver_id
  ver_id=$(jq -r .VersionId "$put_out")

  if [[ -z "$ver_id" || "$ver_id" == "null" ]]; then
    record_assertion "has_version_id" "non-empty" "$ver_id" "false"
    write_result "$id" "FAIL"
    return
  fi

  wait_flush
  local k_hex
  k_hex=$(key_hex "$k" "$ver_id")

  local cnt
  cnt=$(cnt_value it-ver "$k_hex")
  if [[ "$cnt" -eq 1 ]]; then
    record_assertion "versioned_counter_increment" "1" "$cnt" "true"
  else
    record_assertion "versioned_counter_increment" "1" "$cnt" "false"
  fi

  # Store for O-01
  echo "$k" > "${WS}/last_ver_key"
  echo "$ver_id" > "${WS}/last_ver_id"

  write_result "$id" "$CURRENT_STATUS"
}

O_01() {
  reset_assertions
  local id="O-01"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k
  k=$(cat "${WS}/last_ver_key" 2>/dev/null || echo "case-O-01-${RANDOM}")
  local ver_id
  ver_id=$(cat "${WS}/last_ver_id" 2>/dev/null || echo "")

  local k_ver_hex
  k_ver_hex=$(key_hex "$k" "$ver_id")
  local k_unver_hex
  k_unver_hex=$(key_hex "$k")

  local cnt_ver_before
  cnt_ver_before=$(cnt_value it-ver "$k_ver_hex")
  local cnt_unver_before
  cnt_unver_before=$(cnt_value it-ver "$k_unver_hex")

  # GET without versionId
  aws --endpoint-url "$endpoint" s3api get-object --bucket it-ver --key "$k" "${evidence_dir}/get.tmp" > "${evidence_dir}/get.json" 2>&1

  wait_flush
  local cnt_ver_after
  cnt_ver_after=$(cnt_value it-ver "$k_ver_hex")
  local cnt_unver_after
  cnt_unver_after=$(cnt_value it-ver "$k_unver_hex")

  local d_ver=$(( cnt_ver_after - cnt_ver_before ))
  local d_unver=$(( cnt_unver_after - cnt_unver_before ))

  record_assertion "versioned_key_increment" "observed" "$d_ver" "true"
  record_assertion "unversioned_key_increment" "observed" "$d_unver" "true"

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-ver --key "$k" --version-id "$ver_id" >/dev/null 2>&1 || true
  write_result "$id" "OBSERVED"
}
