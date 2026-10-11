#!/usr/bin/env bash
# lookup.sh — Integration test cases LK01–LK14 for index point lookup per PLAN_v1 §8.
# Responsibility: Validate correctness, invariants, edge cases and fallback for point lookup.
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/.

set -euo pipefail

lk_get_transition_field() {
  local jid="$1"
  local field="$2"
  local val=""
  for out in "$CURRENT_CASE_DIR/daemon/"*/stdout "$CURRENT_CASE_DIR/daemon.stdout"; do
    [ -f "$out" ] || continue
    val="$(grep "\"job_id\":\"$jid\"" "$out" 2>/dev/null | grep '"event":"transition"' | jq -r ".$field // empty" | head -n1 || true)"
    [ -n "$val" ] && break
  done
  echo "$val"
}

lk_run_variants() {
  local b="$1"
  local bid="$2"
  local cfg_point="$CURRENT_CASE_DIR/cfg-point.json"
  local cfg_list="$CURRENT_CASE_DIR/cfg-list.json"
  it_config "$cfg_point" log_discover=true
  it_config "$cfg_list" index_lookup=list log_discover=true

  # Invocation point
  daemon_start "$DAEMON_BIN" "$cfg_point"
  while IFS=$'\t' read -r name key ver raw_exp_path raw_exp_outcome || [ -n "$name" ]; do
    [[ "$name" =~ ^#.* ]] && continue
    [ -z "$name" ] && continue
    local actual_ver=""
    if [ "$ver" != '""' ] && [ -n "$ver" ]; then
      actual_ver="$ver"
    fi
    cli_discover "$b" "$bid" "$key" "$actual_ver" "point-$name" || true
  done < "$CURRENT_CASE_DIR/variants.tsv"
  daemon_stop

  # Invocation list
  daemon_start "$DAEMON_BIN" "$cfg_list"
  while IFS=$'\t' read -r name key ver raw_exp_path raw_exp_outcome || [ -n "$name" ]; do
    [[ "$name" =~ ^#.* ]] && continue
    [ -z "$name" ] && continue
    local actual_ver=""
    if [ "$ver" != '""' ] && [ -n "$ver" ]; then
      actual_ver="$ver"
    fi
    cli_discover "$b" "$bid" "$key" "$actual_ver" "list-$name" || true
  done < "$CURRENT_CASE_DIR/variants.tsv"
  daemon_stop

  # Compare
  python3 "$SCRIPT_DIR/lookup_compare.py" "$CURRENT_CASE_DIR" > "$CURRENT_CASE_DIR/compare_output.tsv"

  while IFS=$'\t' read -r name equal point_path list_path || [ -n "$name" ]; do
    [ -z "$name" ] && continue
    assert_eq "equal_${name}" "$equal" "true"

    local exp_path exp_outcome point_out
    exp_path="$(jq -r --arg n "$name" '.variants[] | select(.name == $n) | .expected_path' "$CURRENT_CASE_DIR/lookup_compare.json")"
    exp_outcome="$(jq -r --arg n "$name" '.variants[] | select(.name == $n) | .expected_outcome' "$CURRENT_CASE_DIR/lookup_compare.json")"
    point_out="$(jq -r --arg n "$name" '.variants[] | select(.name == $n) | .point_outcome' "$CURRENT_CASE_DIR/lookup_compare.json")"

    if [ "$point_path" != "$exp_path" ] && [ "$equal" = "true" ]; then
      # TLI assertion path mismatch dump per §8.7
      radmin bi list --bucket "$b" > "$CURRENT_CASE_DIR/bi_list_${name}.dump" 2>&1 || true
    fi

    assert_eq "path_point_${name}" "$point_path" "$exp_path"
    assert_eq "path_list_${name}" "$list_path" "list"
    if [ "$exp_outcome" != "-" ]; then
      assert_eq "outcome_${name}" "$point_out" "$exp_outcome"
    fi
  done < "$CURRENT_CASE_DIR/compare_output.tsv"
}

case_LK01() {
  bucket_new none b bid
  echo "content-a" | s3 put-object --bucket "$b" --key "lk01-a" --body /dev/stdin >/dev/null
  cat <<'EOF' > "$CURRENT_CASE_DIR/variants.tsv"
a	lk01-a	""	P	D
missing	lk01-missing	""	FA	NF
EOF
  lk_run_variants "$b" "$bid"
}

case_LK02() {
  bucket_new none b bid
  echo "content-_a" | s3 put-object --bucket "$b" --key "_lk02-a" --body /dev/stdin >/dev/null
  echo "content-__b" | s3 put-object --bucket "$b" --key "__lk02-b" --body /dev/stdin >/dev/null
  cat <<'EOF' > "$CURRENT_CASE_DIR/variants.tsv"
a	_lk02-a	""	P	D
b	__lk02-b	""	P	D
EOF
  lk_run_variants "$b" "$bid"
}

case_LK03() {
  bucket_new enabled b bid
  local v1 v2 v3
  v1="$(echo "content-v1" | s3 put-object --bucket "$b" --key "lk03-a" --body /dev/stdin --query VersionId --output text)"
  v2="$(echo "content-v2" | s3 put-object --bucket "$b" --key "lk03-a" --body /dev/stdin --query VersionId --output text)"
  v3="$(echo "content-v3" | s3 put-object --bucket "$b" --key "lk03-a" --body /dev/stdin --query VersionId --output text)"
  cat <<EOF > "$CURRENT_CASE_DIR/variants.tsv"
v1	lk03-a	$v1	P	D
v2	lk03-a	$v2	P	D
v3	lk03-a	$v3	P	D
empty	lk03-a	""	FA	NF
EOF
  lk_run_variants "$b" "$bid"
  assert_eq "is_current_v3" "$(jq -r .is_current "$CURRENT_CASE_DIR/responses/point-v3.json")" "true"
  assert_eq "is_current_v1" "$(jq -r .is_current "$CURRENT_CASE_DIR/responses/point-v1.json")" "false"
}

case_LK04() {
  bucket_new enabled b bid
  local v1 del_out d1 w1 w2
  v1="$(echo "content-v1" | s3 put-object --bucket "$b" --key "lk04-a" --body /dev/stdin --query VersionId --output text)"
  del_out="$(s3 delete-object --bucket "$b" --key "lk04-a")"
  echo "$del_out" > "$CURRENT_CASE_DIR/delete_out.json"
  d1="$(echo "$del_out" | jq -r .VersionId)"
  assert_eq "delete_marker_output" "$(echo "$del_out" | jq -r .DeleteMarker)" "true"

  w1="$(echo "content-w1" | s3 put-object --bucket "$b" --key "lk04-b" --body /dev/stdin --query VersionId --output text)"
  w2="$(echo "content-w2" | s3 put-object --bucket "$b" --key "lk04-b" --body /dev/stdin --query VersionId --output text)"
  s3 delete-object --bucket "$b" --key "lk04-b" --version-id "$w1" >/dev/null

  cat <<EOF > "$CURRENT_CASE_DIR/variants.tsv"
dm	lk04-a	$d1	PNF	NF
v1	lk04-a	$v1	P	D
gone	lk04-b	$w1	FA	NF
w2	lk04-b	$w2	P	D
EOF
  lk_run_variants "$b" "$bid"
}

case_LK05() {
  bucket_new enabled b bid
  local v1
  v1="$(echo "content-v1" | s3 put-object --bucket "$b" --key "lk05-a" --body /dev/stdin --query VersionId --output text)"
  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Suspended >/dev/null
  echo "content-null" | s3 put-object --bucket "$b" --key "lk05-a" --body /dev/stdin >/dev/null

  cat <<EOF > "$CURRENT_CASE_DIR/variants.tsv"
null	lk05-a	""	P	D
v1	lk05-a	$v1	P	D
EOF
  lk_run_variants "$b" "$bid"
  assert_eq "is_current_null" "$(jq -r .is_current "$CURRENT_CASE_DIR/responses/point-null.json")" "true"
}

case_LK06() {
  bucket_new suspended b bid
  echo "content-a" | s3 put-object --bucket "$b" --key "lk06-a" --body /dev/stdin >/dev/null
  s3 delete-object --bucket "$b" --key "lk06-a" >/dev/null

  cat <<'EOF' > "$CURRENT_CASE_DIR/variants.tsv"
nulldm	lk06-a	""	PNF	NF
EOF
  lk_run_variants "$b" "$bid"
}

case_LK07() {
  bucket_new none b bid
  echo "content-a" | s3 put-object --bucket "$b" --key "lk07-a" --body /dev/stdin >/dev/null
  echo "content-b" | s3 put-object --bucket "$b" --key "lk07-b" --body /dev/stdin >/dev/null
  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  local u2
  u2="$(echo "content-a-u2" | s3 put-object --bucket "$b" --key "lk07-a" --body /dev/stdin --query VersionId --output text)"

  cat <<EOF > "$CURRENT_CASE_DIR/variants.tsv"
anull	lk07-a	""	P	-
au2	lk07-a	$u2	P	D
bnull	lk07-b	""	P	D
EOF
  lk_run_variants "$b" "$bid"
  assert_eq "is_current_anull" "$(jq -r .is_current "$CURRENT_CASE_DIR/responses/point-anull.json")" "false"
  assert_eq "is_current_bnull" "$(jq -r .is_current "$CURRENT_CASE_DIR/responses/point-bnull.json")" "true"
}

case_LK08() {
  bucket_new none b bid
  for i in $(seq -w 0 19); do
    echo "content-$i" | s3 put-object --bucket "$b" --key "lk08-$i" --body /dev/stdin >/dev/null
  done

  radmin bucket stats --bucket "$b" > "$CURRENT_CASE_DIR/stats-before.json"
  local cur_shards
  cur_shards="$(jq -r '.num_shards // 7' "$CURRENT_CASE_DIR/stats-before.json")"
  local n_new=13
  if [ "$cur_shards" -eq 13 ]; then
    n_new=7
  fi

  radmin bucket reshard --bucket "$b" --num-shards "$n_new" --yes-i-really-mean-it >/dev/null
  radmin bucket stats --bucket "$b" > "$CURRENT_CASE_DIR/stats-after.json"
  radmin bucket layout --bucket "$b" > "$CURRENT_CASE_DIR/layout-after.json" 2> "$CURRENT_CASE_DIR/layout-after.err" || true

  assert_eq "num_shards_changed" "$(jq -r '.num_shards // 0' "$CURRENT_CASE_DIR/stats-after.json")" "$n_new"
  if [ -s "$CURRENT_CASE_DIR/layout-after.json" ]; then
    local gen
    gen="$(jq -r '.layout.current_index.gen // 0' "$CURRENT_CASE_DIR/layout-after.json")"
    if [ "$gen" -ge 1 ]; then
      assert_eq "layout_gen_ge_1" "true" "true"
    else
      assert_eq "layout_gen_ge_1" "false" "true"
    fi
  fi

  > "$CURRENT_CASE_DIR/variants.tsv"
  for i in $(seq -w 0 19); do
    echo -e "o$i\tlk08-$i\t\"\"\tP\tD" >> "$CURRENT_CASE_DIR/variants.tsv"
  done
  lk_run_variants "$b" "$bid"
}

case_LK09() {
  local pending_tool="${PENDING_TOOL_BIN:-$(dirname "$DAEMON_BIN")/rgw-tier-index-pending-tool}"
  if [ ! -x "$pending_tool" ]; then
    case_error "pending_tool_missing"
    return 1
  fi
  bucket_new none b bid
  echo "content-a" | s3 put-object --bucket "$b" --key "lk09-a" --body /dev/stdin >/dev/null

  local cfg_point="$CURRENT_CASE_DIR/cfg-point.json"
  local cfg_list="$CURRENT_CASE_DIR/cfg-list.json"
  local cfg_tool="$CURRENT_CASE_DIR/cfg-tool.json"
  it_config "$cfg_point" log_discover=true
  it_config "$cfg_list" index_lookup=list log_discover=true
  jq --arg asok "$CURRENT_CASE_DIR/tool.asok" '.admin_socket_path = $asok' "$cfg_point" > "$cfg_tool"

  cat <<'EOF' > "$CURRENT_CASE_DIR/variants.tsv"
a	lk09-a	""	FP	D
EOF

  local tag="lk09-$RANDOM"
  mkdir -p "$CURRENT_CASE_DIR/tool"

  daemon_start "$DAEMON_BIN" "$cfg_point"
  local tool_rc=0
  "$pending_tool" --config "$cfg_tool" --bucket "$b" --bucket-id "$bid" --object "lk09-a" --tag "$tag" prepare > "$CURRENT_CASE_DIR/tool/prepare.out" 2> "$CURRENT_CASE_DIR/tool/prepare.err" || tool_rc=$?
  echo "$tool_rc" > "$CURRENT_CASE_DIR/tool/prepare.rc"
  assert_eq "pending_prepare_rc" "$tool_rc" "0"

  cli_discover "$b" "$bid" "lk09-a" "" "point-a" || true
  daemon_stop

  "$pending_tool" --config "$cfg_tool" --bucket "$b" --bucket-id "$bid" --object "lk09-a" --tag "$tag" cancel > "$CURRENT_CASE_DIR/tool/cancel.out" 2> "$CURRENT_CASE_DIR/tool/cancel.err" || true

  daemon_start "$DAEMON_BIN" "$cfg_list"
  cli_discover "$b" "$bid" "lk09-a" "" "list-a" || true
  daemon_stop

  python3 "$SCRIPT_DIR/lookup_compare.py" "$CURRENT_CASE_DIR" > "$CURRENT_CASE_DIR/compare_output.tsv"
  while IFS=$'\t' read -r name equal point_path list_path || [ -n "$name" ]; do
    [ -z "$name" ] && continue
    assert_eq "equal_${name}" "$equal" "true"
    assert_eq "path_point_${name}" "$point_path" "fallback_pending"
    assert_eq "path_list_${name}" "$list_path" "list"
    assert_eq "outcome_${name}" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/point-${name}.json")" "DISCOVERED"
  done < "$CURRENT_CASE_DIR/compare_output.tsv"
}

case_LK10() {
  local pending_tool="${PENDING_TOOL_BIN:-$(dirname "$DAEMON_BIN")/rgw-tier-index-pending-tool}"
  if [ ! -x "$pending_tool" ]; then
    case_error "pending_tool_missing"
    return 1
  fi
  bucket_new none b bid

  local cfg_point="$CURRENT_CASE_DIR/cfg-point.json"
  local cfg_list="$CURRENT_CASE_DIR/cfg-list.json"
  local cfg_tool="$CURRENT_CASE_DIR/cfg-tool.json"
  it_config "$cfg_point" log_discover=true
  it_config "$cfg_list" index_lookup=list log_discover=true
  jq --arg asok "$CURRENT_CASE_DIR/tool.asok" '.admin_socket_path = $asok' "$cfg_point" > "$cfg_tool"

  cat <<'EOF' > "$CURRENT_CASE_DIR/variants.tsv"
new	lk10-new	""	FP	NF
EOF

  local tag="lk10-$RANDOM"
  mkdir -p "$CURRENT_CASE_DIR/tool"

  daemon_start "$DAEMON_BIN" "$cfg_point"
  local tool_rc=0
  "$pending_tool" --config "$cfg_tool" --bucket "$b" --bucket-id "$bid" --object "lk10-new" --tag "$tag" prepare > "$CURRENT_CASE_DIR/tool/prepare.out" 2> "$CURRENT_CASE_DIR/tool/prepare.err" || tool_rc=$?
  echo "$tool_rc" > "$CURRENT_CASE_DIR/tool/prepare.rc"
  assert_eq "pending_prepare_rc" "$tool_rc" "0"

  cli_discover "$b" "$bid" "lk10-new" "" "point-new" || true
  daemon_stop

  "$pending_tool" --config "$cfg_tool" --bucket "$b" --bucket-id "$bid" --object "lk10-new" --tag "$tag" cancel > "$CURRENT_CASE_DIR/tool/cancel.out" 2> "$CURRENT_CASE_DIR/tool/cancel.err" || true

  daemon_start "$DAEMON_BIN" "$cfg_list"
  cli_discover "$b" "$bid" "lk10-new" "" "list-new" || true
  daemon_stop

  python3 "$SCRIPT_DIR/lookup_compare.py" "$CURRENT_CASE_DIR" > "$CURRENT_CASE_DIR/compare_output.tsv"
  while IFS=$'\t' read -r name equal point_path list_path || [ -n "$name" ]; do
    [ -z "$name" ] && continue
    assert_eq "equal_${name}" "$equal" "true"
    assert_eq "path_point_${name}" "$point_path" "fallback_pending"
    assert_eq "path_list_${name}" "$list_path" "list"
    assert_eq "outcome_${name}" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/point-${name}.json")" "NOT_FOUND"
  done < "$CURRENT_CASE_DIR/compare_output.tsv"
}

case_LK11() {
  bucket_new none b bid
  local up_id
  up_id="$(s3 create-multipart-upload --bucket "$b" --key "lk11-a" --query UploadId --output text)"
  local p1_file="$CURRENT_CASE_DIR/part1.bin"
  local p2_file="$CURRENT_CASE_DIR/part2.bin"
  dd if=/dev/zero of="$p1_file" bs=1M count=5 2>/dev/null
  dd if=/dev/zero of="$p2_file" bs=1M count=5 2>/dev/null

  local e1 e2
  e1="$(s3 upload-part --bucket "$b" --key "lk11-a" --upload-id "$up_id" --part-number 1 --body "$p1_file" --query ETag --output text)"
  e2="$(s3 upload-part --bucket "$b" --key "lk11-a" --upload-id "$up_id" --part-number 2 --body "$p2_file" --query ETag --output text)"
  s3 complete-multipart-upload --bucket "$b" --key "lk11-a" --upload-id "$up_id" --multipart-upload "{\"Parts\":[{\"PartNumber\":1,\"ETag\":$e1},{\"PartNumber\":2,\"ETag\":$e2}]}" >/dev/null

  local up_id2
  up_id2="$(s3 create-multipart-upload --bucket "$b" --key "lk11-a" --query UploadId --output text)"
  defer "s3 abort-multipart-upload --bucket \"$b\" --key \"lk11-a\" --upload-id \"$up_id2\" >/dev/null 2>&1 || true"

  cat <<'EOF' > "$CURRENT_CASE_DIR/variants.tsv"
a	lk11-a	""	P	D
EOF
  lk_run_variants "$b" "$bid"
  assert_eq "size_a" "$(jq -r .size "$CURRENT_CASE_DIR/responses/point-a.json")" "10485760"
}

case_LK12() {
  bucket_new enabled bp bpid
  bucket_new enabled bl blid

  local v_a_p v_a_l
  v_a_p="$(echo "content-a-p" | s3 put-object --bucket "$bp" --key "lk12-a" --body /dev/stdin --query VersionId --output text)"
  v_a_l="$(echo "content-a-l" | s3 put-object --bucket "$bl" --key "lk12-a" --body /dev/stdin --query VersionId --output text)"

  local x1_p x2_p x1_l x2_l
  x1_p="$(echo "content-v1-p" | s3 put-object --bucket "$bp" --key "lk12-v" --body /dev/stdin --query VersionId --output text)"
  x2_p="$(echo "content-v2-p" | s3 put-object --bucket "$bp" --key "lk12-v" --body /dev/stdin --query VersionId --output text)"

  x1_l="$(echo "content-v1-l" | s3 put-object --bucket "$bl" --key "lk12-v" --body /dev/stdin --query VersionId --output text)"
  x2_l="$(echo "content-v2-l" | s3 put-object --bucket "$bl" --key "lk12-v" --body /dev/stdin --query VersionId --output text)"

  local cfg_p="$CURRENT_CASE_DIR/cfg-point.json"
  local cfg_l="$CURRENT_CASE_DIR/cfg-list.json"
  it_config "$cfg_p" log_discover=true
  it_config "$cfg_l" index_lookup=list log_discover=true

  # Invocations
  daemon_start "$DAEMON_BIN" "$cfg_p"
  cli_transition "$bp" "$bpid" "lk12-a" "$COLD_CLASS" "$v_a_p" "" "point-t1" || true
  cli_transition "$bp" "$bpid" "lk12-a" "$COLD_CLASS" "$v_a_p" "" "point-t2" || true
  cli_transition "$bp" "$bpid" "lk12-v" "$COLD_CLASS" "$x1_p" "" "point-t3" || true
  cli_discover "$bp" "$bpid" "lk12-v" "$x2_p" "point-t4d" || true
  local mtime_p
  mtime_p="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/point-t4d.json")"
  local bad_mtime_p=$((mtime_p + 1))
  cli_transition "$bp" "$bpid" "lk12-v" "$COLD_CLASS" "$x2_p" "$bad_mtime_p" "point-t4" || true
  cli_transition "$bp" "$bpid" "lk12-none" "$COLD_CLASS" "" "" "point-t5" || true
  daemon_stop

  daemon_start "$DAEMON_BIN" "$cfg_l"
  cli_transition "$bl" "$blid" "lk12-a" "$COLD_CLASS" "$v_a_l" "" "list-t1" || true
  cli_transition "$bl" "$blid" "lk12-a" "$COLD_CLASS" "$v_a_l" "" "list-t2" || true
  cli_transition "$bl" "$blid" "lk12-v" "$COLD_CLASS" "$x1_l" "" "list-t3" || true
  cli_discover "$bl" "$blid" "lk12-v" "$x2_l" "list-t4d" || true
  local mtime_l
  mtime_l="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/list-t4d.json")"
  local bad_mtime_l=$((mtime_l + 1))
  cli_transition "$bl" "$blid" "lk12-v" "$COLD_CLASS" "$x2_l" "$bad_mtime_l" "list-t4" || true
  cli_transition "$bl" "$blid" "lk12-none" "$COLD_CLASS" "" "" "list-t5" || true
  daemon_stop

  # Assertions
  assert_eq "outcome_point_t1" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/point-t1.json")" "COMPLETED"
  assert_eq "outcome_list_t1" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/list-t1.json")" "COMPLETED"
  assert_eq "outcome_point_t2" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/point-t2.json")" "ALREADY_IN_TARGET"
  assert_eq "outcome_list_t2" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/list-t2.json")" "ALREADY_IN_TARGET"
  assert_eq "outcome_point_t3" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/point-t3.json")" "COMPLETED"
  assert_eq "outcome_list_t3" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/list-t3.json")" "COMPLETED"
  assert_eq "outcome_point_t4" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/point-t4.json")" "STALE"
  assert_eq "outcome_list_t4" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/list-t4.json")" "STALE"
  assert_eq "outcome_point_t5" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/point-t5.json")" "NOT_FOUND"
  assert_eq "outcome_list_t5" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/list-t5.json")" "NOT_FOUND"

  for step in t1 t2 t3 t4 t5; do
    local jp jl dp dl lkp lkl
    jp="$(jq -r .job_id "$CURRENT_CASE_DIR/responses/point-${step}.json")"
    jl="$(jq -r .job_id "$CURRENT_CASE_DIR/responses/list-${step}.json")"
    dp="$(lk_get_transition_field "$jp" "decision")"
    dl="$(lk_get_transition_field "$jl" "decision")"
    assert_eq "decision_equal_${step}" "$dp" "$dl"

    lkp="$(lk_get_transition_field "$jp" "lookup")"
    lkl="$(lk_get_transition_field "$jl" "lookup")"
    if [ "$step" = "t5" ]; then
      assert_eq "lookup_point_${step}" "$lkp" "fallback_absent"
    else
      assert_eq "lookup_point_${step}" "$lkp" "point"
    fi
    assert_eq "lookup_list_${step}" "$lkl" "list"
  done

  local j_p_t1 j_l_t1
  j_p_t1="$(jq -r .job_id "$CURRENT_CASE_DIR/responses/point-t1.json")"
  j_l_t1="$(jq -r .job_id "$CURRENT_CASE_DIR/responses/list-t1.json")"
  local pre_p copy_p post_p pre_l copy_l post_l
  pre_p="$(lk_get_transition_field "$j_p_t1" "precheck_us")"
  copy_p="$(lk_get_transition_field "$j_p_t1" "copy_us")"
  post_p="$(lk_get_transition_field "$j_p_t1" "postcheck_us")"
  pre_l="$(lk_get_transition_field "$j_l_t1" "precheck_us")"
  copy_l="$(lk_get_transition_field "$j_l_t1" "copy_us")"
  post_l="$(lk_get_transition_field "$j_l_t1" "postcheck_us")"

  local ph_p_ok="false"
  [ "${pre_p:-0}" -gt 0 ] && [ "${copy_p:-0}" -gt 0 ] && [ "${post_p:-0}" -gt 0 ] && ph_p_ok="true"
  assert_eq "phases_completed_point_t1" "$ph_p_ok" "true"

  local ph_l_ok="false"
  [ "${pre_l:-0}" -gt 0 ] && [ "${copy_l:-0}" -gt 0 ] && [ "${post_l:-0}" -gt 0 ] && ph_l_ok="true"
  assert_eq "phases_completed_list_t1" "$ph_l_ok" "true"

  local j_p_t4 j_l_t4
  j_p_t4="$(jq -r .job_id "$CURRENT_CASE_DIR/responses/point-t4.json")"
  j_l_t4="$(jq -r .job_id "$CURRENT_CASE_DIR/responses/list-t4.json")"
  local c_p_t4 po_p_t4 c_l_t4 po_l_t4
  c_p_t4="$(lk_get_transition_field "$j_p_t4" "copy_us")"
  po_p_t4="$(lk_get_transition_field "$j_p_t4" "postcheck_us")"
  c_l_t4="$(lk_get_transition_field "$j_l_t4" "copy_us")"
  po_l_t4="$(lk_get_transition_field "$j_l_t4" "postcheck_us")"

  local st_p_ok="false"
  [ "${c_p_t4:-0}" -eq 0 ] && [ "${po_p_t4:-0}" -eq 0 ] && st_p_ok="true"
  assert_eq "phases_stale_point_t4" "$st_p_ok" "true"

  local st_l_ok="false"
  [ "${c_l_t4:-0}" -eq 0 ] && [ "${po_l_t4:-0}" -eq 0 ] && st_l_ok="true"
  assert_eq "phases_stale_list_t4" "$st_l_ok" "true"

  assert_s3_object "$bp" "lk12-a" version="$v_a_p" class="$COLD_CLASS"
  assert_s3_object "$bl" "lk12-a" version="$v_a_l" class="$COLD_CLASS"
  assert_eq "s3_class_point" "$(s3 head-object --bucket "$bp" --key "lk12-a" --version-id "$v_a_p" | jq -r '.StorageClass // "STANDARD"')" "$COLD_CLASS"
  assert_eq "s3_class_list" "$(s3 head-object --bucket "$bl" --key "lk12-a" --version-id "$v_a_l" | jq -r '.StorageClass // "STANDARD"')" "$COLD_CLASS"
}

case_LK13() {
  mkdir -p "$CURRENT_CASE_DIR/bogus"
  local cfg_bogus="$CURRENT_CASE_DIR/bogus/cfg.json"
  it_config "$cfg_bogus"
  jq '.index_lookup = "bogus"' "$cfg_bogus" > "$cfg_bogus.tmp" && mv "$cfg_bogus.tmp" "$cfg_bogus"
  local bogus_rc=0
  timeout 60 "$DAEMON_BIN" --config "$cfg_bogus" > "$CURRENT_CASE_DIR/bogus/stdout" 2> "$CURRENT_CASE_DIR/bogus/stderr" || bogus_rc=$?
  echo "$bogus_rc" > "$CURRENT_CASE_DIR/bogus/rc"

  local is_nonzero="false"
  [ "$bogus_rc" -ne 0 ] && is_nonzero="true"
  assert_eq "bogus_rc_nonzero" "$is_nonzero" "true"

  local has_msg="false"
  grep -q 'invalid index_lookup: must be "point" or "list"' "$CURRENT_CASE_DIR/bogus/stderr" && has_msg="true"
  assert_eq "bogus_stderr_message" "$has_msg" "true"

  local cfg_def="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg_def"
  bucket_new none b bid
  echo "content-13" | s3 put-object --bucket "$b" --key "lk13-a" --body /dev/stdin >/dev/null
  daemon_start "$DAEMON_BIN" "$cfg_def"
  cli_discover "$b" "$bid" "lk13-a" "" "d1"
  cli_discover "$b" "$bid" "lk13-a" "" "d2"
  daemon_stop

  local has_disc="false"
  grep -q '"event":"discover"' "$CURRENT_CASE_DIR/daemon.stdout" 2>/dev/null && has_disc="true"
  assert_eq "no_discover_log" "$has_disc" "false"

  local last_m
  last_m="$(grep '"event":"metrics"' "$CURRENT_CASE_DIR/daemon.stdout" | tail -n1 || echo "")"
  local p_count l_count
  p_count="$(echo "$last_m" | jq -r '.lookup_point // 0')"
  l_count="$(echo "$last_m" | jq -r '.lookup_list // 0')"
  local m_ok="false"
  [ "$p_count" -eq 2 ] && [ "$l_count" -eq 0 ] && m_ok="true"
  assert_eq "metrics_lookup_point" "$m_ok" "true"
}

case_LK14() {
  bucket_new none rp rpid
  bucket_new none rl rlid

  for i in $(seq -w 0 199); do
    dd if=/dev/zero bs=4096 count=1 2>/dev/null | s3 put-object --bucket "$rp" --key "lk14-$i" --body /dev/stdin >/dev/null
    dd if=/dev/zero bs=4096 count=1 2>/dev/null | s3 put-object --bucket "$rl" --key "lk14-$i" --body /dev/stdin >/dev/null
  done

  radmin bucket stats --bucket "$rp" > "$CURRENT_CASE_DIR/stats-rp.json"
  radmin bucket stats --bucket "$rl" > "$CURRENT_CASE_DIR/stats-rl.json"

  mkdir -p "$CURRENT_CASE_DIR/ramp"
  local jsonl_p="$CURRENT_CASE_DIR/ramp/rp.jsonl"
  local jsonl_l="$CURRENT_CASE_DIR/ramp/rl.jsonl"
  > "$jsonl_p"
  > "$jsonl_l"
  for i in $(seq -w 0 199); do
    echo "{\"tenant\":\"\",\"bucket\":\"$rp\",\"bucket_id\":\"$rpid\",\"object\":\"lk14-$i\",\"version_id\":\"\",\"target\":\"$COLD_CLASS\"}" >> "$jsonl_p"
    echo "{\"tenant\":\"\",\"bucket\":\"$rl\",\"bucket_id\":\"$rlid\",\"object\":\"lk14-$i\",\"version_id\":\"\",\"target\":\"$COLD_CLASS\"}" >> "$jsonl_l"
  done

  local cfg_p="$CURRENT_CASE_DIR/cfg-point.json"
  local cfg_l="$CURRENT_CASE_DIR/cfg-list.json"
  it_config "$cfg_p" metrics_interval_ms=1000
  it_config "$cfg_l" index_lookup=list metrics_interval_ms=1000

  local sock="$(case_run_dir)/transition.sock"

  # Invocation point
  daemon_start --label point "$DAEMON_BIN" "$cfg_p"
  local ramp_rc_point=0
  "$RAMP_BIN" --socket "$sock" --input "$jsonl_p" --concurrency 2 --discover-first --summary-json "$CURRENT_CASE_DIR/ramp/point.summary.json" > "$CURRENT_CASE_DIR/ramp/point.out" 2> "$CURRENT_CASE_DIR/ramp/point.err" || ramp_rc_point=$?
  daemon_stop

  # Invocation list
  daemon_start --label list "$DAEMON_BIN" "$cfg_l"
  local ramp_rc_list=0
  "$RAMP_BIN" --socket "$sock" --input "$jsonl_l" --concurrency 2 --discover-first --summary-json "$CURRENT_CASE_DIR/ramp/list.summary.json" > "$CURRENT_CASE_DIR/ramp/list.out" 2> "$CURRENT_CASE_DIR/ramp/list.err" || ramp_rc_list=$?
  daemon_stop

  assert_eq "ramp_rc_point" "$ramp_rc_point" "0"
  assert_eq "ramp_rc_list" "$ramp_rc_list" "0"

  local completed_p completed_l
  completed_p="$(jq -r '.items_by_final.COMPLETED // 0' "$CURRENT_CASE_DIR/ramp/point.summary.json")"
  completed_l="$(jq -r '.items_by_final.COMPLETED // 0' "$CURRENT_CASE_DIR/ramp/list.summary.json")"
  assert_eq "all_completed_point" "$completed_p" "200"
  assert_eq "all_completed_list" "$completed_l" "200"

  local p_out
  p_out="$(cat "$CURRENT_CASE_DIR/daemon/"*-point/stdout 2>/dev/null || true)"
  local last_m_p
  last_m_p="$(grep '"event":"metrics"' <<< "$p_out" | tail -n1 || echo "")"
  local p_disc_att p_trans_att p_lk_point p_fb_abs p_fb_pend p_fb_mis p_fb_err
  p_disc_att="$(jq -r '.discover_attempts // 0' "$CURRENT_CASE_DIR/ramp/point.summary.json")"
  p_trans_att="$(jq -r '.transition_attempts // 0' "$CURRENT_CASE_DIR/ramp/point.summary.json")"
  local p_total_att=$((p_disc_att + p_trans_att))
  p_lk_point="$(echo "$last_m_p" | jq -r '.lookup_point // 0')"
  p_fb_abs="$(echo "$last_m_p" | jq -r '.lookup_fallback_absent // 0')"
  p_fb_pend="$(echo "$last_m_p" | jq -r '.lookup_fallback_pending // 0')"
  p_fb_mis="$(echo "$last_m_p" | jq -r '.lookup_fallback_mismatch // 0')"
  p_fb_err="$(echo "$last_m_p" | jq -r '.lookup_fallback_error // 0')"

  local p_metrics_ok="false"
  if [ "$p_lk_point" -eq "$p_total_att" ] && [ "$p_fb_abs" -eq 0 ] && [ "$p_fb_pend" -eq 0 ] && [ "$p_fb_mis" -eq 0 ] && [ "$p_fb_err" -eq 0 ]; then
    p_metrics_ok="true"
  fi
  assert_eq "metrics_paths_point" "$p_metrics_ok" "true"

  local l_out
  l_out="$(cat "$CURRENT_CASE_DIR/daemon/"*-list/stdout 2>/dev/null || true)"
  local last_m_l
  last_m_l="$(grep '"event":"metrics"' <<< "$l_out" | tail -n1 || echo "")"
  local l_disc_att l_trans_att l_lk_list l_lk_point
  l_disc_att="$(jq -r '.discover_attempts // 0' "$CURRENT_CASE_DIR/ramp/list.summary.json")"
  l_trans_att="$(jq -r '.transition_attempts // 0' "$CURRENT_CASE_DIR/ramp/list.summary.json")"
  local l_total_att=$((l_disc_att + l_trans_att))
  l_lk_list="$(echo "$last_m_l" | jq -r '.lookup_list // 0')"
  l_lk_point="$(echo "$last_m_l" | jq -r '.lookup_point // 0')"

  local l_metrics_ok="false"
  if [ "$l_lk_list" -eq "$l_total_att" ] && [ "$l_lk_point" -eq 0 ]; then
    l_metrics_ok="true"
  fi
  assert_eq "metrics_paths_list" "$l_metrics_ok" "true"
}
