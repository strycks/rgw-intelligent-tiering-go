#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Ingress integration test cases (sender filter, operations, multipart, versioning).
# Spec reference: docs/PLANS/agent/FIX_v1.md section 8.4 (I-ING-01..04, O-01); docs/PLANS/ingress/PLAN_v4.md §7; docs/PLANS/agent/FIX_v2.md §8.3.
# Key Invariant: Counts only successful GET 200/206, PUT 200, CopyObject destination and CompleteMultipartUpload; ignores every other operation.
# Boundary: Interacts with RGW via S3 API and verifies counters via itlib cnt_total.

set -euo pipefail

# ing_cnt <var> <bucket> <key> <version-id or ""> <field: total|present_any>
ing_cnt() {
  local __var="$1" __bucket="$2" __key="$3" __ver="$4" __field="$5"
  local __k_hex __cnt_json
  __k_hex=$(key_hex "$__key" "$__ver")
  cnt_total __cnt_json "tiering-v1-d60" "$__bucket" "$__k_hex"
  capture "$__var" "ing_cnt_${__field}" -- jq -r --arg f "$__field" 'if has($f) then .[$f] else error("missing field: " + $f) end' <<<"$__cnt_json"
}

# ing_out <step-name>: path of the stdout file of the most recent run_cmd step with that name
ing_out() {
  local matches=()
  while IFS= read -r f; do
    [[ -n "$f" ]] && matches+=("$f")
  done < <(find "${CURRENT_CASE_DIR}" -maxdepth 1 -name "*-$1.out" | sort)
  if [[ ${#matches[@]} -gt 0 ]]; then
    echo "${matches[-1]}"
  else
    echo "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-$1.out"
  fi
}

I_ING_01() {
  local id="I-ING-01"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # 1. PUT object
  run_cmd "put_object" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  register_cleanup purge_obj -- python3 "$ITLIB_PY" s3_purge_key it-unver "$k"
  wait_flush

  # 2. Check cnt_total == 1
  local res tot
  cnt_total res "tiering-v1-d60" "it-unver" "$k_hex"
  tot=$(jq -r .total <<<"$res")
  local ok_tot=$([[ "$tot" -eq 1 ]] && echo "true" || echo "false")
  record_assertion "counter_increment_equals_1" "1" "$tot" "$ok_tot"

  # 3. Check schedule hint in today or today-1 OID
  local nowSec today
  nowSec=$(date +%s)
  today=$(( nowSec / 60 ))

  local has_sched=false
  local used_day="$today"
  local sh
  schedule_has sh "tiering-v1-d60" "$today" "it-unver" "$k_hex"
  if [[ "$(jq -r .key_present <<<"$sh")" == "true" ]]; then
    has_sched=true
    used_day="$today"
  else
    schedule_has sh "tiering-v1-d60" "$((today - 1))" "it-unver" "$k_hex"
    if [[ "$(jq -r .key_present <<<"$sh")" == "true" ]]; then
      has_sched=true
      used_day="$((today - 1))"
    fi
  fi

  record_assertion "schedule_hint_present" "true (day $used_day)" "$has_sched" "$has_sched"

  # 4. Check control pool layout
  local b_id
  bucket_id b_id it-unver

  local ctrl_oids
  bucket_oids_inst ctrl_oids "tiering-control" "tiering-v1-d60" "$b_id"
  local has_ctrl="false"
  if [[ "$(jq -r --arg ctl ".$b_id" 'if . == [$ctl] then "true" else "false" end' <<<"$ctrl_oids")" == "true" ]]; then
    has_ctrl="true"
  fi
  record_assertion "control_oid_in_control_pool" "true" "$has_ctrl" "$has_ctrl"

  run_cmd "ls_state_pool" -- "$IT_OMAP_BIN" ls --pool "tiering-state" --ns "tiering-v1-d60" --conf "$conf"
  local ls_state_file
  ls_state_file="$(ing_out ls_state_pool)"
  local absent_state
  absent_state=$(jq -r --arg oid ".$b_id" 'if (.oids | index($oid)) == null then "true" else "false" end' "$ls_state_file")
  record_assertion "control_oid_absent_from_state_pool" "true" "$absent_state" "$absent_state"

  write_result "$id" "$CURRENT_STATUS"
}

I_ING_02() {
  local id="I-ING-02"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  run_cmd "put_initial" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  register_cleanup purge_obj -- python3 "$ITLIB_PY" s3_purge_key it-unver "$k"
  wait_flush

  local res_before cnt_before
  cnt_total res_before "tiering-v1-d60" "it-unver" "$k_hex"
  cnt_before=$(jq -r .total <<<"$res_before")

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
  cnt_total res_after "tiering-v1-d60" "it-unver" "$k_hex"
  cnt_after=$(jq -r .total <<<"$res_after")

  local delta=$(( cnt_after - cnt_before ))
  local ok_delta=$([[ "$delta" -eq 1 ]] && echo "true" || echo "false")
  record_assertion "delta_equals_one" "1" "$delta" "$ok_delta"

  write_result "$id" "$CURRENT_STATUS"
}

I_ING_04() {
  local id="I-ING-04"
  local k="case-${id}-${RANDOM}"

  run_cmd "put_ver" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-ver --key "$k" --body /etc/issue
  register_run_cleanup it-ver "$k"
  local ver_id
  ver_id=$(jq -r '.VersionId // empty' "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-put_ver.out")

  local has_ver=$([[ -n "$ver_id" && "$ver_id" != "null" ]] && echo "true" || echo "false")
  record_assertion "has_version_id" "true" "$has_ver" "$has_ver"

  wait_flush
  local k_hex
  k_hex=$(key_hex "$k" "$ver_id")

  local res tot
  cnt_total res "tiering-v1-d60" "it-ver" "$k_hex"
  tot=$(jq -r .total <<<"$res")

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
  cnt_total res_ver_before "tiering-v1-d60" "it-ver" "$k_ver_hex"
  cnt_total res_unver_before "tiering-v1-d60" "it-ver" "$k_unver_hex"

  local cnt_ver_before cnt_unver_before
  cnt_ver_before=$(jq -r .total <<<"$res_ver_before")
  cnt_unver_before=$(jq -r .total <<<"$res_unver_before")

  # GET without versionId
  run_cmd "get_unversioned" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-ver --key "$k" "${CURRENT_CASE_DIR}/get.tmp"

  wait_flush

  local res_ver_after res_unver_after
  cnt_total res_ver_after "tiering-v1-d60" "it-ver" "$k_ver_hex"
  cnt_total res_unver_after "tiering-v1-d60" "it-ver" "$k_unver_hex"

  local cnt_ver_after cnt_unver_after
  cnt_ver_after=$(jq -r .total <<<"$res_ver_after")
  cnt_unver_after=$(jq -r .total <<<"$res_unver_after")

  local d_ver=$(( cnt_ver_after - cnt_ver_before ))
  local d_unver=$(( cnt_unver_after - cnt_unver_before ))

  record_assertion "versioned_key_hex" "$k_ver_hex" "$k_ver_hex" "true"
  record_assertion "unversioned_key_hex" "$k_unver_hex" "$k_unver_hex" "true"
  record_assertion "versioned_key_delta" "observed" "$d_ver" "true"
  record_assertion "unversioned_key_delta" "observed" "$d_unver" "true"

  local raw_shared="${CURRENT_CASE_DIR}/$(printf '%02d' $(( CMD_STEP_SEQ + 1 )))-cleanup_shared.raw"
  mkdir -p "$raw_shared"
  run_cmd "cleanup_shared" -- env "ITLIB_RAW_DIR=${raw_shared}" python3 "$ITLIB_PY" s3_purge_key it-ver "$k"
  local f
  for f in "$raw_shared"/*; do
    [[ -e "$f" ]] || continue
    CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/${CMD_STEP_SEQ_STR}-cleanup_shared.raw/${f##*/}")
  done
  write_result "$id" "OBSERVED"
}

I_ING_05() {
  local id="I-ING-05"
  local kA="case-${id}-A-${RANDOM}"
  local part_file="${CURRENT_CASE_DIR}/part.dat"
  dd if=/dev/urandom of="$part_file" bs=5M count=1 status=none
  register_cleanup rm_part -- rm -f "$part_file"

  # 1. create_mp
  run_cmd "create_mp" -- aws --endpoint-url "$endpoint" s3api create-multipart-upload --bucket it-unver --key "$kA"
  register_cleanup purge_kA -- python3 "$ITLIB_PY" s3_purge_key it-unver "$kA"
  local U
  U=$(jq -r .UploadId "$(ing_out create_mp)")

  # 2. upload_part1, upload_part2
  run_cmd "upload_part1" -- aws --endpoint-url "$endpoint" s3api upload-part --bucket it-unver --key "$kA" --part-number 1 --upload-id "$U" --body "$part_file"
  local etag1
  etag1=$(jq -r .ETag "$(ing_out upload_part1)")

  run_cmd "upload_part2" -- aws --endpoint-url "$endpoint" s3api upload-part --bucket it-unver --key "$kA" --part-number 2 --upload-id "$U" --body "$part_file"
  local etag2
  etag2=$(jq -r .ETag "$(ing_out upload_part2)")

  # 3. list_parts
  run_cmd "list_parts" -- aws --endpoint-url "$endpoint" s3api list-parts --bucket it-unver --key "$kA" --upload-id "$U"

  # 4. wait_flush and verify parts not counted
  wait_flush
  local parts_cnt
  ing_cnt parts_cnt it-unver "$kA" "" present_any
  assert_eq "parts_not_counted" "false" "$parts_cnt"

  # 5. complete_mp
  local parts_json="{\"Parts\":[{\"PartNumber\":1,\"ETag\":$etag1},{\"PartNumber\":2,\"ETag\":$etag2}]}"
  run_cmd "complete_mp" -- aws --endpoint-url "$endpoint" s3api complete-multipart-upload --bucket it-unver --key "$kA" --upload-id "$U" --multipart-upload "$parts_json"
  run_cmd rm_part -- rm -f "$part_file"
  unregister_cleanup rm_part

  # 6. wait_flush and verify complete counted once
  wait_flush
  local comp_cnt
  ing_cnt comp_cnt it-unver "$kA" "" total
  assert_eq "complete_counted_once" "1" "$comp_cnt"

  # 7. schedule hint present
  local kA_hex
  kA_hex=$(key_hex "$kA")
  local nowSec today
  nowSec=$(date +%s)
  today=$(( nowSec / 60 ))

  local has_sched=false
  local used_day="$today"
  local sh
  schedule_has sh "tiering-v1-d60" "$today" "it-unver" "$kA_hex"
  if [[ "$(jq -r .key_present <<<"$sh")" == "true" ]]; then
    has_sched=true
    used_day="$today"
  else
    schedule_has sh "tiering-v1-d60" "$((today - 1))" "it-unver" "$kA_hex"
    if [[ "$(jq -r .key_present <<<"$sh")" == "true" ]]; then
      has_sched=true
      used_day="$((today - 1))"
    fi
  fi
  record_assertion "schedule_hint_present" "true (day $used_day)" "$has_sched" "$has_sched"

  write_result "$id" "$CURRENT_STATUS"
}

I_ING_06() {
  local id="I-ING-06"
  local kS="case-${id}-S-${RANDOM}"
  local kD="case-${id}-D-${RANDOM}"

  # 1. put_src
  run_cmd "put_src" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$kS" --body /etc/issue
  register_cleanup purge_src -- python3 "$ITLIB_PY" s3_purge_key it-unver "$kS"
  wait_flush
  local c_src
  ing_cnt c_src it-unver "$kS" "" total
  assert_eq "src_put_counted" "1" "$c_src"

  # 2. copy_1
  run_cmd "copy_1" -- aws --endpoint-url "$endpoint" s3api copy-object --bucket it-unver --key "$kD" --copy-source "it-unver/$kS"
  register_cleanup purge_dst -- python3 "$ITLIB_PY" s3_purge_key it-unver "$kD"
  wait_flush
  local c_dst c_src2
  ing_cnt c_dst it-unver "$kD" "" total
  ing_cnt c_src2 it-unver "$kS" "" total
  assert_eq "dst_copy_counted" "1" "$c_dst"
  assert_eq "src_not_counted_by_copy" "1" "$c_src2"

  # 3. copy_2 (overwrite D)
  run_cmd "copy_2" -- aws --endpoint-url "$endpoint" s3api copy-object --bucket it-unver --key "$kD" --copy-source "it-unver/$kS"
  wait_flush
  local c_dst2 c_src3
  ing_cnt c_dst2 it-unver "$kD" "" total
  ing_cnt c_src3 it-unver "$kS" "" total
  assert_eq "dst_overwrite_accumulates" "2" "$c_dst2"
  assert_eq "src_not_counted_by_second_copy" "1" "$c_src3"

  write_result "$id" "$CURRENT_STATUS"
}

I_ING_07() {
  local id="I-ING-07"
  local kM="case-${id}-M-${RANDOM}"
  local kS="case-${id}-S-${RANDOM}"
  local kD="case-${id}-D-${RANDOM}"
  local part_file="${CURRENT_CASE_DIR}/part.dat"
  dd if=/dev/urandom of="$part_file" bs=5M count=1 status=none
  register_cleanup rm_part -- rm -f "$part_file"

  # 1. create_mp, upload_part1, complete_mp
  run_cmd "create_mp" -- aws --endpoint-url "$endpoint" s3api create-multipart-upload --bucket it-ver --key "$kM"
  register_cleanup purge_m -- python3 "$ITLIB_PY" s3_purge_key it-ver "$kM"
  local U
  U=$(jq -r .UploadId "$(ing_out create_mp)")

  run_cmd "upload_part1" -- aws --endpoint-url "$endpoint" s3api upload-part --bucket it-ver --key "$kM" --part-number 1 --upload-id "$U" --body "$part_file"
  local etag1
  etag1=$(jq -r .ETag "$(ing_out upload_part1)")

  local parts_json="{\"Parts\":[{\"PartNumber\":1,\"ETag\":$etag1}]}"
  run_cmd "complete_mp" -- aws --endpoint-url "$endpoint" s3api complete-multipart-upload --bucket it-ver --key "$kM" --upload-id "$U" --multipart-upload "$parts_json"
  local VM
  VM=$(jq -r '.VersionId // empty' "$(ing_out complete_mp)")
  local b_vm="false"
  [[ -n "$VM" && "$VM" != "null" ]] && b_vm="true"
  record_assertion "complete_has_version_id" "true" "$b_vm" "$b_vm"
  run_cmd rm_part -- rm -f "$part_file"
  unregister_cleanup rm_part

  # 2. head_m
  run_cmd "head_m" -- aws --endpoint-url "$endpoint" s3api head-object --bucket it-ver --key "$kM"
  local HV
  HV=$(jq -r '.VersionId // empty' "$(ing_out head_m)")
  assert_eq "head_version_matches_complete" "$VM" "$HV"

  # 3. put_src
  run_cmd "put_src" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-ver --key "$kS" --body /etc/issue
  register_cleanup purge_s -- python3 "$ITLIB_PY" s3_purge_key it-ver "$kS"
  local VS
  VS=$(jq -r '.VersionId // empty' "$(ing_out put_src)")

  # 4. copy_1, head_d
  run_cmd "copy_1" -- aws --endpoint-url "$endpoint" s3api copy-object --bucket it-ver --key "$kD" --copy-source "it-ver/$kS"
  register_cleanup purge_d -- python3 "$ITLIB_PY" s3_purge_key it-ver "$kD"
  run_cmd "head_d" -- aws --endpoint-url "$endpoint" s3api head-object --bucket it-ver --key "$kD"
  local VD
  VD=$(jq -r '.VersionId // empty' "$(ing_out head_d)")
  local b_vd="false"
  [[ -n "$VD" && "$VD" != "null" ]] && b_vd="true"
  record_assertion "copy_has_version_id" "true" "$b_vd" "$b_vd"

  # 5. wait_flush
  wait_flush
  local c_vm c_mn c_vd c_dn c_vs
  ing_cnt c_vm it-ver "$kM" "$VM" total
  ing_cnt c_mn it-ver "$kM" "" present_any
  ing_cnt c_vd it-ver "$kD" "$VD" total
  ing_cnt c_dn it-ver "$kD" "" present_any
  ing_cnt c_vs it-ver "$kS" "$VS" total
  assert_eq "complete_version_counted" "1" "$c_vm"
  assert_eq "complete_null_key_absent" "false" "$c_mn"
  assert_eq "copy_version_counted" "1" "$c_vd"
  assert_eq "copy_null_key_absent" "false" "$c_dn"
  assert_eq "src_version_only_put" "1" "$c_vs"

  write_result "$id" "$CURRENT_STATUS"
}

I_ING_08() {
  local id="I-ING-08"
  local kK="case-${id}-K-${RANDOM}"
  local kX="case-${id}-X-${RANDOM}"
  local kP="case-${id}-P-${RANDOM}"
  local kV="case-${id}-V-${RANDOM}"

  # 1. put_k, put_x, put_v
  run_cmd "put_k" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$kK" --body /etc/issue
  register_cleanup purge_k -- python3 "$ITLIB_PY" s3_purge_key it-unver "$kK"
  run_cmd "put_x" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$kX" --body /etc/issue
  register_cleanup purge_x -- python3 "$ITLIB_PY" s3_purge_key it-unver "$kX"
  run_cmd "put_v" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-ver --key "$kV" --body /etc/issue
  register_cleanup purge_v -- python3 "$ITLIB_PY" s3_purge_key it-ver "$kV"
  local VID
  VID=$(jq -r '.VersionId // empty' "$(ing_out put_v)")
  wait_flush
  local c_k c_x c_v
  ing_cnt c_k it-unver "$kK" "" total
  ing_cnt c_x it-unver "$kX" "" total
  ing_cnt c_v it-ver "$kV" "$VID" total
  assert_eq "base_k" "1" "$c_k"
  assert_eq "base_x" "1" "$c_x"
  assert_eq "base_v" "1" "$c_v"

  # 2. metadata ops on K
  run_cmd "head_k" -- aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$kK"
  run_cmd "get_tagging_k" -- aws --endpoint-url "$endpoint" s3api get-object-tagging --bucket it-unver --key "$kK"
  run_cmd "put_tagging_k" -- aws --endpoint-url "$endpoint" s3api put-object-tagging --bucket it-unver --key "$kK" --tagging 'TagSet=[{Key=t,Value=v}]'
  run_cmd "get_acl_k" -- aws --endpoint-url "$endpoint" s3api get-object-acl --bucket it-unver --key "$kK"
  run_cmd "list_v2" -- aws --endpoint-url "$endpoint" s3api list-objects-v2 --bucket it-unver --prefix "$kK"
  run_cmd "list_versions" -- aws --endpoint-url "$endpoint" s3api list-object-versions --bucket it-unver --prefix "$kK"

  # 3. multipart ops on P
  run_cmd "create_mp_p" -- aws --endpoint-url "$endpoint" s3api create-multipart-upload --bucket it-unver --key "$kP"
  register_cleanup purge_p -- python3 "$ITLIB_PY" s3_purge_key it-unver "$kP"
  local U
  U=$(jq -r .UploadId "$(ing_out create_mp_p)")
  run_cmd "upload_part_copy_p" -- aws --endpoint-url "$endpoint" s3api upload-part-copy --bucket it-unver --key "$kP" --part-number 1 --upload-id "$U" --copy-source "it-unver/$kK"
  run_cmd "list_parts_p" -- aws --endpoint-url "$endpoint" s3api list-parts --bucket it-unver --key "$kP" --upload-id "$U"
  run_cmd "list_uploads" -- aws --endpoint-url "$endpoint" s3api list-multipart-uploads --bucket it-unver
  run_cmd "abort_mp_p" -- aws --endpoint-url "$endpoint" s3api abort-multipart-upload --bucket it-unver --key "$kP" --upload-id "$U"

  # 4. wait_flush and verify metadata and upload_part_copy not counted
  wait_flush
  local c_k_meta c_p_part
  ing_cnt c_k_meta it-unver "$kK" "" total
  ing_cnt c_p_part it-unver "$kP" "" present_any
  assert_eq "metadata_ops_not_counted" "1" "$c_k_meta"
  assert_eq "upload_part_copy_dest_not_counted" "false" "$c_p_part"

  # 5. delete_k, delete_objects_x
  run_cmd "delete_k" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$kK"
  local del_json="{\"Objects\":[{\"Key\":\"$kX\"}]}"
  run_cmd "delete_objects_x" -- aws --endpoint-url "$endpoint" s3api delete-objects --bucket it-unver --delete "$del_json"

  # 6. delete_v (delete marker)
  run_cmd "delete_v" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-ver --key "$kV"
  local MID DM
  MID=$(jq -r '.VersionId // empty' "$(ing_out delete_v)")
  DM=$(jq -r '.DeleteMarker // false' "$(ing_out delete_v)")
  assert_eq "delete_marker_created" "true" "$DM"

  # 7. get_v_after_marker (allowed to fail)
  local rc_get=0
  run_cmd_allow_fail "get_v_after_marker" -- aws --debug --endpoint-url "$endpoint" s3api get-object --bucket it-ver --key "$kV" "${CURRENT_CASE_DIR}/v.tmp" || rc_get=$?
  local err_v_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-get_v_after_marker.err"
  local m_match="no"
  if grep -qiE '404|NoSuchKey' "$err_v_file"; then
    m_match="yes"
  fi
  local b_get="false"
  [[ "$rc_get" -ne 0 && "$m_match" == "yes" ]] && b_get="true"
  record_assertion "get_after_marker_fails" "rc!=0 and 404/NoSuchKey" "${rc_get}:${m_match}" "$b_get"

  # 8. wait_flush
  wait_flush
  local c_k_del c_x_del c_v_mark c_v_mid c_v_null
  ing_cnt c_k_del it-unver "$kK" "" total
  ing_cnt c_x_del it-unver "$kX" "" total
  ing_cnt c_v_mark it-ver "$kV" "$VID" total
  ing_cnt c_v_mid it-ver "$kV" "$MID" present_any
  ing_cnt c_v_null it-ver "$kV" "" present_any
  assert_eq "delete_not_counted" "1" "$c_k_del"
  assert_eq "delete_objects_not_counted" "1" "$c_x_del"
  assert_eq "version_unchanged_by_marker" "1" "$c_v_mark"
  assert_eq "marker_key_absent" "false" "$c_v_mid"
  assert_eq "null_key_absent" "false" "$c_v_null"

  write_result "$id" "$CURRENT_STATUS"
}

I_ING_09() {
  local id="I-ING-09"
  local kF="case-${id}-F-${RANDOM}"
  local kC="case-${id}-C-${RANDOM}"
  local kG="case-${id}-G-${RANDOM}"
  local part_file="${CURRENT_CASE_DIR}/part.dat"
  dd if=/dev/urandom of="$part_file" bs=5M count=1 status=none
  register_cleanup rm_part -- rm -f "$part_file"

  # 1. create_mp_f, upload_part1_f
  run_cmd "create_mp_f" -- aws --endpoint-url "$endpoint" s3api create-multipart-upload --bucket it-unver --key "$kF"
  register_cleanup purge_f -- python3 "$ITLIB_PY" s3_purge_key it-unver "$kF"
  local U
  U=$(jq -r .UploadId "$(ing_out create_mp_f)")
  run_cmd "upload_part1_f" -- aws --endpoint-url "$endpoint" s3api upload-part --bucket it-unver --key "$kF" --part-number 1 --upload-id "$U" --body "$part_file"

  # 2. complete_bad_etag (allowed to fail)
  local rc_bad=0
  run_cmd_allow_fail "complete_bad_etag" -- aws --debug --endpoint-url "$endpoint" s3api complete-multipart-upload --bucket it-unver --key "$kF" --upload-id "$U" --multipart-upload '{"Parts":[{"PartNumber":1,"ETag":"\"00000000000000000000000000000000\""}]}' || rc_bad=$?
  local err_bad_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-complete_bad_etag.err"
  local m_bad="no"
  if grep -qi 'InvalidPart' "$err_bad_file"; then
    m_bad="yes"
  fi
  local b_bad="false"
  [[ "$rc_bad" -ne 0 && "$m_bad" == "yes" ]] && b_bad="true"
  record_assertion "complete_bad_etag_fails" "rc!=0 and InvalidPart" "${rc_bad}:${m_bad}" "$b_bad"

  # 3. abort_mp_f
  run_cmd "abort_mp_f" -- aws --endpoint-url "$endpoint" s3api abort-multipart-upload --bucket it-unver --key "$kF" --upload-id "$U"
  run_cmd rm_part -- rm -f "$part_file"
  unregister_cleanup rm_part

  # 4. copy_missing_src (allowed to fail)
  local rc_copy=0
  local missing_src="it-unver/case-I-ING-09-missing-${RANDOM}"
  run_cmd_allow_fail "copy_missing_src" -- aws --debug --endpoint-url "$endpoint" s3api copy-object --bucket it-unver --key "$kC" --copy-source "$missing_src" || rc_copy=$?
  local err_copy_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-copy_missing_src.err"
  local m_copy="no"
  if grep -qiE '404|NoSuchKey' "$err_copy_file"; then
    m_copy="yes"
  fi
  local b_copy="false"
  [[ "$rc_copy" -ne 0 && "$m_copy" == "yes" ]] && b_copy="true"
  record_assertion "copy_missing_source_fails" "rc!=0 and 404/NoSuchKey" "${rc_copy}:${m_copy}" "$b_copy"

  # 5. put_g
  run_cmd "put_g" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$kG" --body /etc/issue
  register_cleanup purge_g -- python3 "$ITLIB_PY" s3_purge_key it-unver "$kG"
  local ETAG
  ETAG=$(jq -r .ETag "$(ing_out put_g)")
  wait_flush
  local c_g
  ing_cnt c_g it-unver "$kG" "" total
  assert_eq "base_g" "1" "$c_g"

  # 6. get_g_not_modified (allowed to fail)
  local rc_get=0
  run_cmd_allow_fail "get_g_not_modified" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$kG" --if-none-match "$ETAG" "${CURRENT_CASE_DIR}/g.tmp" || rc_get=$?
  local err_get_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-get_g_not_modified.err"
  local m_get="no"
  if grep -qiE '304|Not Modified' "$err_get_file"; then
    m_get="yes"
  fi
  local b_get="false"
  [[ "$rc_get" -ne 0 && "$m_get" == "yes" ]] && b_get="true"
  record_assertion "conditional_get_304" "rc!=0 and 304/Not Modified" "${rc_get}:${m_get}" "$b_get"

  # 7. wait_flush
  wait_flush
  local c_f_fail c_c_fail c_g_notmod
  ing_cnt c_f_fail it-unver "$kF" "" present_any
  ing_cnt c_c_fail it-unver "$kC" "" present_any
  ing_cnt c_g_notmod it-unver "$kG" "" total
  assert_eq "failed_complete_not_counted" "false" "$c_f_fail"
  assert_eq "failed_copy_not_counted" "false" "$c_c_fail"
  assert_eq "not_modified_not_counted" "1" "$c_g_notmod"

  write_result "$id" "$CURRENT_STATUS"
}
