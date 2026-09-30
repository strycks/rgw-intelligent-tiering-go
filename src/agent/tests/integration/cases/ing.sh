#!/usr/bin/env bash
# Purpose: Ingress integration test cases (sender filter, operations, multipart, versioning).
# Spec reference: docs/PLANS/agent/FIX_v1.md section 8.4 (I-ING-01..04, O-01).
# Key Invariant: Counts only successful data access (GET 200/206, PUT 200); ignores HEAD, LIST, multipart, copy.
# Boundary: Interacts with RGW via S3 API and verifies counters via itlib cnt_total.

set -euo pipefail

I_ING_01() {
  local id="I-ING-01"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # 1. PUT object
  run_cmd "put_object" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  wait_flush

  # 2. Check cnt_total == 1
  local res tot
  res=$(cnt_total "tiering-v1-d60" "it-unver" "$k_hex")
  tot=$(echo "$res" | jq -r .total)
  local ok_tot=$([[ "$tot" -eq 1 ]] && echo "true" || echo "false")
  record_assertion "counter_increment_equals_1" "1" "$tot" "$ok_tot"

  # 3. Check schedule hint in today or today-1 OID
  local nowSec today
  nowSec=$(date +%s)
  today=$(( nowSec / 60 ))

  local has_sched=false
  local used_day="$today"
  if schedule_has "tiering-v1-d60" "$today" "it-unver" "$k_hex"; then
    has_sched=true
    used_day="$today"
  elif schedule_has "tiering-v1-d60" "$((today - 1))" "it-unver" "$k_hex"; then
    has_sched=true
    used_day="$((today - 1))"
  fi

  record_assertion "schedule_hint_present" "true (day $used_day)" "$has_sched" "$has_sched"

  # Cleanup
  run_cmd "cleanup_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  write_result "$id" "$CURRENT_STATUS"
}

I_ING_02() {
  local id="I-ING-02"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  run_cmd "put_initial" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  wait_flush

  local res_before cnt_before
  res_before=$(cnt_total "tiering-v1-d60" "it-unver" "$k_hex")
  cnt_before=$(echo "$res_before" | jq -r .total)

  # HEAD
  run_cmd "head_obj" -- aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k"

  # LIST
  run_cmd "list_objs" -- aws --endpoint-url "$endpoint" s3api list-objects-v2 --bucket it-unver --prefix "$k"

  # GET 404 (non-existent key)
  local rc_404=0
  run_cmd_allow_fail "get_missing_404" -- aws --debug --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "non-existent-${RANDOM}" "${CURRENT_CASE_DIR}/missing.tmp" || rc_404=$?
  local err_404_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-get_missing_404.err"
  local is_404="false"
  if grep -qiE '404|NoSuchKey' "$err_404_file"; then
    is_404="true"
  fi
  record_assertion "missing_key_returned_404" "true" "$is_404" "$is_404"

  # GET 206 (Range request)
  run_cmd "get_range_206" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" --range "bytes=0-0" "${CURRENT_CASE_DIR}/range.tmp"
  local out_206_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-get_range_206.out"
  local is_206="false"
  if grep -qiE 'ContentRange|bytes 0-0/' "$out_206_file" || [[ $(wc -c < "${CURRENT_CASE_DIR}/range.tmp") -eq 1 ]]; then
    is_206="true"
  fi
  record_assertion "range_request_success" "true" "$is_206" "$is_206"

  wait_flush
  local res_after cnt_after
  res_after=$(cnt_total "tiering-v1-d60" "it-unver" "$k_hex")
  cnt_after=$(echo "$res_after" | jq -r .total)

  local delta=$(( cnt_after - cnt_before ))
  local ok_delta=$([[ "$delta" -eq 1 ]] && echo "true" || echo "false")
  record_assertion "delta_equals_one" "1" "$delta" "$ok_delta"

  run_cmd "cleanup_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  write_result "$id" "$CURRENT_STATUS"
}

I_ING_03() {
  local id="I-ING-03"
  local kA="case-${id}-A-${RANDOM}"
  local kB="case-${id}-B-${RANDOM}"
  local kA_hex
  kA_hex=$(key_hex "$kA")
  local kB_hex
  kB_hex=$(key_hex "$kB")

  local part_file="${CURRENT_CASE_DIR}/part.dat"
  dd if=/dev/urandom of="$part_file" bs=5M count=1 status=none

  # Create multipart upload
  run_cmd "create_mp" -- aws --endpoint-url "$endpoint" s3api create-multipart-upload --bucket it-unver --key "$kA"
  local upload_id
  upload_id=$(jq -r .UploadId "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-create_mp.out")

  # Upload 2 parts
  run_cmd "upload_part1" -- aws --endpoint-url "$endpoint" s3api upload-part --bucket it-unver --key "$kA" --part-number 1 --upload-id "$upload_id" --body "$part_file"
  local etag1
  etag1=$(jq -r .ETag "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-upload_part1.out")

  run_cmd "upload_part2" -- aws --endpoint-url "$endpoint" s3api upload-part --bucket it-unver --key "$kA" --part-number 2 --upload-id "$upload_id" --body "$part_file"
  local etag2
  etag2=$(jq -r .ETag "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-upload_part2.out")

  # Complete multipart upload
  local parts_json="{\"Parts\": [{\"PartNumber\": 1, \"ETag\": $etag1}, {\"PartNumber\": 2, \"ETag\": $etag2}]}"
  run_cmd "complete_mp" -- aws --endpoint-url "$endpoint" s3api complete-multipart-upload --bucket it-unver --key "$kA" --upload-id "$upload_id" --multipart-upload "$parts_json"

  # Head A exists
  run_cmd "head_A" -- aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$kA"

  # Copy object to kB
  run_cmd "copy_to_B" -- aws --endpoint-url "$endpoint" s3api copy-object --bucket it-unver --key "$kB" --copy-source "it-unver/$kA"

  # Head B exists
  run_cmd "head_B" -- aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$kB"

  wait_flush

  local resA resB
  resA=$(cnt_total "tiering-v1-d60" "it-unver" "$kA_hex")
  resB=$(cnt_total "tiering-v1-d60" "it-unver" "$kB_hex")

  local presA presB
  presA=$(echo "$resA" | jq -r .present_any)
  presB=$(echo "$resB" | jq -r .present_any)

  local ok_presA=$([[ "$presA" == "false" ]] && echo "true" || echo "false")
  local ok_presB=$([[ "$presB" == "false" ]] && echo "true" || echo "false")

  record_assertion "multipart_A_present_any_false" "false" "$presA" "$ok_presA"
  record_assertion "copy_B_present_any_false" "false" "$presB" "$ok_presB"

  run_cmd "cleanup_A" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$kA"
  run_cmd "cleanup_B" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$kB"
  rm -f "$part_file"
  write_result "$id" "$CURRENT_STATUS"
}

I_ING_04() {
  local id="I-ING-04"
  local k="case-${id}-${RANDOM}"

  run_cmd "put_ver" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-ver --key "$k" --body /etc/issue
  local ver_id
  ver_id=$(jq -r '.VersionId // empty' "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-put_ver.out")

  local has_ver=$([[ -n "$ver_id" && "$ver_id" != "null" ]] && echo "true" || echo "false")
  record_assertion "has_version_id" "true" "$has_ver" "$has_ver"

  wait_flush
  local k_hex
  k_hex=$(key_hex "$k" "$ver_id")

  local res tot
  res=$(cnt_total "tiering-v1-d60" "it-ver" "$k_hex")
  tot=$(echo "$res" | jq -r .total)

  local ok_tot=$([[ "$tot" -eq 1 ]] && echo "true" || echo "false")
  record_assertion "versioned_counter_equals_1" "1" "$tot" "$ok_tot"

  # Store for O-01
  echo "$k" > "${WS}/it/${RUN_ID}/last_ver_key"
  echo "$ver_id" > "${WS}/it/${RUN_ID}/last_ver_id"

  write_result "$id" "$CURRENT_STATUS"
}

O_01() {
  local id="O-01"
  local k ver_id
  k=$(cat "${WS}/it/${RUN_ID}/last_ver_key")
  ver_id=$(cat "${WS}/it/${RUN_ID}/last_ver_id")

  local k_ver_hex k_unver_hex
  k_ver_hex=$(key_hex "$k" "$ver_id")
  k_unver_hex=$(key_hex "$k")

  local res_ver_before res_unver_before
  res_ver_before=$(cnt_total "tiering-v1-d60" "it-ver" "$k_ver_hex")
  res_unver_before=$(cnt_total "tiering-v1-d60" "it-ver" "$k_unver_hex")

  local cnt_ver_before cnt_unver_before
  cnt_ver_before=$(echo "$res_ver_before" | jq -r .total)
  cnt_unver_before=$(echo "$res_unver_before" | jq -r .total)

  # GET without versionId
  run_cmd "get_unversioned" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-ver --key "$k" "${CURRENT_CASE_DIR}/get.tmp"

  wait_flush

  local res_ver_after res_unver_after
  res_ver_after=$(cnt_total "tiering-v1-d60" "it-ver" "$k_ver_hex")
  res_unver_after=$(cnt_total "tiering-v1-d60" "it-ver" "$k_unver_hex")

  local cnt_ver_after cnt_unver_after
  cnt_ver_after=$(echo "$res_ver_after" | jq -r .total)
  cnt_unver_after=$(echo "$res_unver_after" | jq -r .total)

  local d_ver=$(( cnt_ver_after - cnt_ver_before ))
  local d_unver=$(( cnt_unver_after - cnt_unver_before ))

  record_assertion "versioned_key_hex" "$k_ver_hex" "$k_ver_hex" "true"
  record_assertion "unversioned_key_hex" "$k_unver_hex" "$k_unver_hex" "true"
  record_assertion "versioned_key_delta" "observed" "$d_ver" "true"
  record_assertion "unversioned_key_delta" "observed" "$d_unver" "true"

  run_cmd "cleanup_ver_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-ver --key "$k" --version-id="$ver_id"
  write_result "$id" "OBSERVED"
}
