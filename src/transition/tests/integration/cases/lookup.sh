#!/usr/bin/env bash
# lookup.sh — Index point lookup cases LK01–LK14 per transition-lookup PLAN_v1 §8.
#
# Responsibility: Compares point and list index lookup on the same fixtures and checks lookup paths.
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify lib.sh or other cases; writes bucket index only via the pending tool (LK09, LK10).
# Spec: docs/PLANS/transition-lookup/PLAN_v1.md §8, FIX_v1.md §3.2-§3.3

LK_CLEANUP=()

lk_cleanup_push() {
  if [ ${#LK_CLEANUP[@]} -eq 0 ]; then
    trap lk_cleanup_run EXIT
  fi
  local cmd_str=""
  for arg in "$@"; do
    if [ -n "$cmd_str" ]; then
      cmd_str="$cmd_str $(printf '%q' "$arg")"
    else
      cmd_str="$(printf '%q' "$arg")"
    fi
  done
  LK_CLEANUP+=("$cmd_str")
}

lk_cleanup_run() {
  local rc=$?
  set +e
  trap - ERR
  local log_file="$CURRENT_CASE_DIR/lk_cleanup.log"
  local i
  for (( i=${#LK_CLEANUP[@]}-1; i>=0; i-- )); do
    local cmd="${LK_CLEANUP[i]}"
    local cmd_rc=0
    eval "$cmd" >> "$log_file" 2>&1 || cmd_rc=$?
    echo "rc=$cmd_rc cmd=$cmd" >> "$log_file"
  done
  exit "$rc"
}

lk_pending_cancel() {
  local tool="$1" cfg="$2" b="$3" bid="$4" key="$5" tag="$6"
  mkdir -p "$CURRENT_CASE_DIR/tool"
  local rc=0
  "$tool" --config "$cfg" --bucket "$b" --bucket-id "$bid" --object "$key" --tag "$tag" cancel \
    > "$CURRENT_CASE_DIR/tool/cancel.out" 2> "$CURRENT_CASE_DIR/tool/cancel.err" || rc=$?
  echo "$rc" > "$CURRENT_CASE_DIR/tool/cancel.rc"
}

lk_abort_upload() {
  local b="$1" key="$2" up_id="$3"
  local rc=0
  s3 abort-multipart-upload --bucket "$b" --key "$key" --upload-id "$up_id" \
    > "$CURRENT_CASE_DIR/lk11-abort.out" 2> "$CURRENT_CASE_DIR/lk11-abort.err" || rc=$?
  echo "$rc" > "$CURRENT_CASE_DIR/lk11-abort.rc"
}

lk_resp_field() {
  local resp_name="$1"
  local field="$2"
  local fpath="$CURRENT_CASE_DIR/responses/${resp_name}.json"
  if [ ! -f "$fpath" ]; then
    echo "not_evidenced"
    return 0
  fi
  local val
  val="$(jq -r --arg f "$field" 'if type == "object" and has($f) and .[$f] != null then .[$f] | tostring else "not_evidenced" end' "$fpath" 2>/dev/null || echo "not_evidenced")"
  echo "${val:-not_evidenced}"
  return 0
}

lk_log_field() {
  local resp_name="$1"
  local event="$2"
  local field="$3"
  local resp_file="$CURRENT_CASE_DIR/responses/${resp_name}.json"
  local meta_file="$CURRENT_CASE_DIR/responses/${resp_name}.meta.json"
  if [ ! -f "$resp_file" ] || [ ! -f "$meta_file" ]; then
    echo "not_evidenced"
    return 0
  fi
  local job
  job="$(jq -r 'if type=="object" and (.job_id | type=="string") and .job_id != "" then .job_id else empty end' "$resp_file" 2>/dev/null || true)"
  if [ -z "$job" ]; then
    echo "not_evidenced"
    return 0
  fi
  local inv
  inv="$(jq -r --arg j "$job" 'if type=="object" and .job_id == $j and (.invocation_id | type=="string") and .invocation_id != "" then .invocation_id else empty end' "$meta_file" 2>/dev/null || true)"
  if [ -z "$inv" ]; then
    echo "not_evidenced"
    return 0
  fi
  local stdout_file="$CURRENT_CASE_DIR/daemon/${inv}/stdout"
  if [ ! -f "$stdout_file" ]; then
    echo "not_evidenced"
    return 0
  fi
  local records=()
  while IFS= read -r line; do
    [ -n "$line" ] && records+=("$line")
  done < <(jq -cR --arg j "$job" --arg e "$event" 'fromjson? | select(type=="object" and .event==$e and .job_id==$j)' "$stdout_file" 2>/dev/null || true)
  if [ ${#records[@]} -ne 1 ]; then
    echo "not_evidenced"
    return 0
  fi
  local val
  val="$(jq -r --arg f "$field" 'if has($f) and .[$f] != null then .[$f] | tostring else "not_evidenced" end' <<< "${records[0]}" 2>/dev/null || echo "not_evidenced")"
  echo "${val:-not_evidenced}"
  return 0
}

lk_metrics_field() {
  local label="$1"
  local field="$2"
  local dirs=()
  for d in "$CURRENT_CASE_DIR/daemon/"*"-${label}"; do
    [ -d "$d" ] && dirs+=("$d")
  done
  if [ ${#dirs[@]} -ne 1 ]; then
    echo "not_evidenced"
    return 0
  fi
  local stdout_file="${dirs[0]}/stdout"
  if [ ! -f "$stdout_file" ]; then
    echo "not_evidenced"
    return 0
  fi
  local last_record=""
  while IFS= read -r line; do
    [ -n "$line" ] && last_record="$line"
  done < <(jq -cR 'fromjson? | select(type=="object" and .event=="metrics")' "$stdout_file" 2>/dev/null || true)
  if [ -z "$last_record" ]; then
    echo "not_evidenced"
    return 0
  fi
  local val
  val="$(jq -r --arg f "$field" 'if has($f) and (.[$f] | type == "number") then .[$f] | tostring else "not_evidenced" end' <<< "$last_record" 2>/dev/null || echo "not_evidenced")"
  echo "${val:-not_evidenced}"
  return 0
}

lk_is_uint() {
  [[ "$1" =~ ^[0-9]+$ ]]
}

lk_dump_index() {
  local b="$1" key="$2" label="$3"
  mkdir -p "$CURRENT_CASE_DIR/bi_dump"
  local rc=0
  radmin bi list --bucket "$b" --object "$key" \
    > "$CURRENT_CASE_DIR/bi_dump/${label}.out" \
    2> "$CURRENT_CASE_DIR/bi_dump/${label}.err" || rc=$?
  echo "$rc" > "$CURRENT_CASE_DIR/bi_dump/${label}.rc"
}

# variants.tsv record rule (shared by lookup.sh and lookup_compare.py):
# - a record is one line without its trailing "\n"; nothing else is stripped;
# - skip the line when it is empty or starts with "#";
# - split on every TAB; there must be exactly 5 fields; empty fields are kept;
# - field 3 (version) equal to "" (two double quotes) or empty means no version.
lk_variant_split() {
  local line="$1"
  local fields=()
  local rest="$line"
  while [[ "$rest" == *$'\t'* ]]; do
    fields+=("${rest%%$'\t'*}")
    rest="${rest#*$'\t'}"
  done
  fields+=("$rest")

  if [ "${#fields[@]}" -ne 5 ]; then
    return 1
  fi

  LK_V_NAME="${fields[0]}"
  LK_V_KEY="${fields[1]}"
  local ver="${fields[2]}"
  if [ "$ver" = '""' ] || [ -z "$ver" ]; then
    LK_V_VER=""
  else
    LK_V_VER="$ver"
  fi
  LK_V_PATH="${fields[3]}"
  LK_V_OUTCOME="${fields[4]}"
  return 0
}

lk_invoke() {
  local mode="$1" b="$2" bid="$3" pre_fn="${4:-}"
  local cfg="$CURRENT_CASE_DIR/cfg-${mode}.json"
  if [ "$mode" = "list" ]; then
    it_config "$cfg" index_lookup=list log_discover=true
  else
    it_config "$cfg" log_discover=true
  fi
  daemon_start --label "$mode" "$DAEMON_BIN" "$cfg"
  if [ -n "$pre_fn" ]; then
    "$pre_fn"
  fi
  while IFS= read -r line || [ -n "$line" ]; do
    [ -z "$line" ] && continue
    [[ "$line" =~ ^#.* ]] && continue
    lk_variant_split "$line" || { case_error "variants_tsv_invalid"; return 1; }
    cli_discover "$b" "$bid" "$LK_V_KEY" "$LK_V_VER" "${mode}-${LK_V_NAME}" < /dev/null || true
  done < "$CURRENT_CASE_DIR/variants.tsv"
  daemon_stop
}

lk_assert_variants() {
  local b="$1"
  local cmp_rc=0
  python3 "$SCRIPT_DIR/lookup_compare.py" "$CURRENT_CASE_DIR" > "$CURRENT_CASE_DIR/compare_output.tsv" 2> "$CURRENT_CASE_DIR/compare_output.err" || cmp_rc=$?
  if [ "$cmp_rc" -ne 0 ]; then
    case_error "lookup_compare_failed"
    return 1
  fi

  local var_count=0
  while IFS= read -r line || [ -n "$line" ]; do
    [ -z "$line" ] && continue
    [[ "$line" =~ ^#.* ]] && continue
    var_count=$((var_count + 1))
  done < "$CURRENT_CASE_DIR/variants.tsv"

  local cmp_count=0
  while IFS= read -r line || [ -n "$line" ]; do
    [ -n "$line" ] && cmp_count=$((cmp_count + 1))
  done < "$CURRENT_CASE_DIR/compare_output.tsv"

  if [ "$cmp_count" -ne "$var_count" ]; then
    case_error "lookup_compare_incomplete"
    return 1
  fi

  while IFS=$'\t' read -r name equal point_path list_path || [ -n "$name" ]; do
    [ -z "$name" ] && continue
    local key exp_path exp_outcome point_outcome
    key="$(jq -r --arg n "$name" '.variants[] | select(.name == $n) | .key' "$CURRENT_CASE_DIR/lookup_compare.json")"
    exp_path="$(jq -r --arg n "$name" '.variants[] | select(.name == $n) | .expected_path' "$CURRENT_CASE_DIR/lookup_compare.json")"
    exp_outcome="$(jq -r --arg n "$name" '.variants[] | select(.name == $n) | .expected_outcome' "$CURRENT_CASE_DIR/lookup_compare.json")"
    point_outcome="$(jq -r --arg n "$name" '.variants[] | select(.name == $n) | .point_outcome' "$CURRENT_CASE_DIR/lookup_compare.json")"

    assert_eq "equal_${name}" "$equal" "true"

    if [ "$point_path" != "$exp_path" ] && [ "$point_path" != "not_evidenced" ] && [ "$equal" = "true" ]; then
      lk_dump_index "$b" "$key" "path_point_${name}"
    fi

    assert_eq "path_point_${name}" "$point_path" "$exp_path"
    assert_eq "path_list_${name}" "$list_path" "list"
    if [ "$exp_outcome" != "-" ]; then
      assert_eq "outcome_${name}" "$point_outcome" "$exp_outcome"
    fi
  done < "$CURRENT_CASE_DIR/compare_output.tsv"
}

lk_run_variants() {
  local b="$1" bid="$2" pre_fn="${3:-}"
  lk_invoke point "$b" "$bid" "$pre_fn"
  lk_invoke list "$b" "$bid"
  lk_assert_variants "$b"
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
  assert_eq "is_current_v3" "$(lk_resp_field point-v3 is_current)" "true"
  assert_eq "is_current_v1" "$(lk_resp_field point-v1 is_current)" "false"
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
  assert_eq "is_current_null" "$(lk_resp_field point-null is_current)" "true"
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
  assert_eq "is_current_anull" "$(lk_resp_field point-anull is_current)" "false"
  assert_eq "is_current_bnull" "$(lk_resp_field point-bnull is_current)" "true"
}

case_LK08() {
  bucket_new none b bid
  for i in $(seq -w 0 19); do
    echo "content-$i" | s3 put-object --bucket "$b" --key "lk08-$i" --body /dev/stdin >/dev/null
  done

  radmin bucket stats --bucket "$b" > "$CURRENT_CASE_DIR/stats-before.json"
  local before
  before="$(jq -r '.num_shards' "$CURRENT_CASE_DIR/stats-before.json")"
  if ! lk_is_uint "$before"; then
    case_error "lk08_stats_invalid"
    return 1
  fi

  local n_new=7
  if [ "$before" -eq 7 ]; then
    n_new=13
  fi

  radmin bucket reshard --bucket "$b" --num-shards "$n_new" --yes-i-really-mean-it >/dev/null
  radmin bucket stats --bucket "$b" > "$CURRENT_CASE_DIR/stats-after.json"
  radmin bucket layout --bucket "$b" > "$CURRENT_CASE_DIR/layout-after.json" 2> "$CURRENT_CASE_DIR/layout-after.err" || true

  local after
  after="$(jq -r '.num_shards' "$CURRENT_CASE_DIR/stats-after.json")"
  assert_eq "num_shards_changed" "before=$before after=$after" "before=$before after=$n_new"

  if [ -s "$CURRENT_CASE_DIR/layout-after.json" ]; then
    local gen
    gen="$(jq -r '.layout.current_index.gen' "$CURRENT_CASE_DIR/layout-after.json")"
    if lk_is_uint "$gen" && [ "$gen" -ge 1 ]; then
      assert_eq "layout_gen_ge_1" "true" "true"
    else
      assert_eq "layout_gen_ge_1" "$gen" "true"
    fi
  fi

  > "$CURRENT_CASE_DIR/variants.tsv"
  for i in $(seq -w 0 19); do
    printf 'o%s\tlk08-%s\t""\tP\tD\n' "$i" "$i" >> "$CURRENT_CASE_DIR/variants.tsv"
  done
  lk_run_variants "$b" "$bid"
}

lk_pending_prepare() {
  mkdir -p "$CURRENT_CASE_DIR/tool"
  lk_cleanup_push lk_pending_cancel "$LK_PENDING_TOOL" "$LK_PENDING_CFG" "$LK_PENDING_B" "$LK_PENDING_BID" "$LK_PENDING_KEY" "$LK_PENDING_TAG"
  local rc=0
  "$LK_PENDING_TOOL" --config "$LK_PENDING_CFG" --bucket "$LK_PENDING_B" --bucket-id "$LK_PENDING_BID" --object "$LK_PENDING_KEY" --tag "$LK_PENDING_TAG" prepare \
    > "$CURRENT_CASE_DIR/tool/prepare.out" 2> "$CURRENT_CASE_DIR/tool/prepare.err" || rc=$?
  echo "$rc" > "$CURRENT_CASE_DIR/tool/prepare.rc"
  assert_eq "pending_prepare_rc" "$rc" "0"
}

case_LK09() {
  if [ -z "${PENDING_TOOL_BIN:-}" ] || [ ! -x "$PENDING_TOOL_BIN" ]; then
    case_error "pending_tool_missing"
    return 1
  fi
  bucket_new none b bid
  echo "content-a" | s3 put-object --bucket "$b" --key "lk09-a" --body /dev/stdin >/dev/null

  local cfg_tool="$CURRENT_CASE_DIR/cfg-tool.json"
  it_config "$cfg_tool" admin_socket_path="$CURRENT_CASE_DIR/tool.asok"

  cat <<'EOF' > "$CURRENT_CASE_DIR/variants.tsv"
a	lk09-a	""	FP	D
EOF

  LK_PENDING_TOOL="$PENDING_TOOL_BIN"
  LK_PENDING_CFG="$cfg_tool"
  LK_PENDING_B="$b"
  LK_PENDING_BID="$bid"
  LK_PENDING_KEY="lk09-a"
  LK_PENDING_TAG="lk09-$RANDOM"

  lk_run_variants "$b" "$bid" lk_pending_prepare
}

case_LK10() {
  if [ -z "${PENDING_TOOL_BIN:-}" ] || [ ! -x "$PENDING_TOOL_BIN" ]; then
    case_error "pending_tool_missing"
    return 1
  fi
  bucket_new none b bid

  local cfg_tool="$CURRENT_CASE_DIR/cfg-tool.json"
  it_config "$cfg_tool" admin_socket_path="$CURRENT_CASE_DIR/tool.asok"

  cat <<'EOF' > "$CURRENT_CASE_DIR/variants.tsv"
new	lk10-new	""	FP	NF
EOF

  LK_PENDING_TOOL="$PENDING_TOOL_BIN"
  LK_PENDING_CFG="$cfg_tool"
  LK_PENDING_B="$b"
  LK_PENDING_BID="$bid"
  LK_PENDING_KEY="lk10-new"
  LK_PENDING_TAG="lk10-$RANDOM"

  lk_run_variants "$b" "$bid" lk_pending_prepare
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
  if [ -z "$up_id2" ]; then
    case_error "lk11_upload_id_missing"
    return 1
  fi
  lk_cleanup_push lk_abort_upload "$b" lk11-a "$up_id2"

  cat <<'EOF' > "$CURRENT_CASE_DIR/variants.tsv"
a	lk11-a	""	P	D
EOF
  lk_run_variants "$b" "$bid"
  assert_eq "size_a" "$(lk_resp_field point-a size)" "10485760"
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

  # Invocations point
  daemon_start --label point "$DAEMON_BIN" "$cfg_p"
  cli_transition "$bp" "$bpid" "lk12-a" "$COLD_CLASS" "$v_a_p" "" "point-t1" || true
  cli_transition "$bp" "$bpid" "lk12-a" "$COLD_CLASS" "$v_a_p" "" "point-t2" || true
  cli_transition "$bp" "$bpid" "lk12-v" "$COLD_CLASS" "$x1_p" "" "point-t3" || true
  cli_discover "$bp" "$bpid" "lk12-v" "$x2_p" "point-t4d" || true
  assert_eq "outcome_point_t4d" "$(lk_resp_field point-t4d outcome)" "DISCOVERED"
  local m_p
  m_p="$(lk_resp_field point-t4d mtime_ns)"
  if [[ "$m_p" =~ ^[1-9][0-9]*$ ]]; then
    local bad_m_p=$((m_p + 1))
    cli_transition "$bp" "$bpid" "lk12-v" "$COLD_CLASS" "$x2_p" "$bad_m_p" "point-t4" || true
  fi
  cli_transition "$bp" "$bpid" "lk12-none" "$COLD_CLASS" "" "" "point-t5" || true
  daemon_stop

  # Invocations list
  daemon_start --label list "$DAEMON_BIN" "$cfg_l"
  cli_transition "$bl" "$blid" "lk12-a" "$COLD_CLASS" "$v_a_l" "" "list-t1" || true
  cli_transition "$bl" "$blid" "lk12-a" "$COLD_CLASS" "$v_a_l" "" "list-t2" || true
  cli_transition "$bl" "$blid" "lk12-v" "$COLD_CLASS" "$x1_l" "" "list-t3" || true
  cli_discover "$bl" "$blid" "lk12-v" "$x2_l" "list-t4d" || true
  assert_eq "outcome_list_t4d" "$(lk_resp_field list-t4d outcome)" "DISCOVERED"
  local m_l
  m_l="$(lk_resp_field list-t4d mtime_ns)"
  if [[ "$m_l" =~ ^[1-9][0-9]*$ ]]; then
    local bad_m_l=$((m_l + 1))
    cli_transition "$bl" "$blid" "lk12-v" "$COLD_CLASS" "$x2_l" "$bad_m_l" "list-t4" || true
  fi
  cli_transition "$bl" "$blid" "lk12-none" "$COLD_CLASS" "" "" "list-t5" || true
  daemon_stop

  # Assertions
  assert_eq "outcome_point_t1" "$(lk_resp_field point-t1 outcome)" "COMPLETED"
  assert_eq "outcome_list_t1" "$(lk_resp_field list-t1 outcome)" "COMPLETED"
  assert_eq "outcome_point_t2" "$(lk_resp_field point-t2 outcome)" "ALREADY_IN_TARGET"
  assert_eq "outcome_list_t2" "$(lk_resp_field list-t2 outcome)" "ALREADY_IN_TARGET"
  assert_eq "outcome_point_t3" "$(lk_resp_field point-t3 outcome)" "COMPLETED"
  assert_eq "outcome_list_t3" "$(lk_resp_field list-t3 outcome)" "COMPLETED"
  assert_eq "outcome_point_t4" "$(lk_resp_field point-t4 outcome)" "STALE"
  assert_eq "outcome_list_t4" "$(lk_resp_field list-t4 outcome)" "STALE"
  assert_eq "outcome_point_t5" "$(lk_resp_field point-t5 outcome)" "NOT_FOUND"
  assert_eq "outcome_list_t5" "$(lk_resp_field list-t5 outcome)" "NOT_FOUND"

  for step in t1 t2 t3 t4 t5; do
    local dp dl
    dp="$(lk_log_field point-${step} transition decision)"
    dl="$(lk_log_field list-${step} transition decision)"
    if [ "$dp" != "not_evidenced" ] && [ "$dl" != "not_evidenced" ]; then
      assert_eq "decision_equal_${step}" "$dp" "$dl"
    else
      assert_eq "decision_equal_${step}" "point=$dp list=$dl" "both_evidenced"
    fi

    local lkp lkl
    lkp="$(lk_log_field point-${step} transition lookup)"
    lkl="$(lk_log_field list-${step} transition lookup)"
    local exp_lkp="point"
    [ "$step" = "t5" ] && exp_lkp="fallback_absent"

    if [ "$lkp" != "$exp_lkp" ] && [ "$lkp" != "not_evidenced" ] && [ "$dp" = "$dl" ] && [ "$dp" != "not_evidenced" ]; then
      local key_dump="lk12-a"
      if [ "$step" = "t3" ] || [ "$step" = "t4" ]; then
        key_dump="lk12-v"
      elif [ "$step" = "t5" ]; then
        key_dump="lk12-none"
      fi
      lk_dump_index "$bp" "$key_dump" "lookup_point_${step}"
    fi

    assert_eq "lookup_point_${step}" "$lkp" "$exp_lkp"
    assert_eq "lookup_list_${step}" "$lkl" "list"
  done

  for m in point list; do
    local pre copy post ok="false"
    pre="$(lk_log_field ${m}-t1 transition precheck_us)"
    copy="$(lk_log_field ${m}-t1 transition copy_us)"
    post="$(lk_log_field ${m}-t1 transition postcheck_us)"
    if lk_is_uint "$pre" && [ "$pre" -gt 0 ] && \
       lk_is_uint "$copy" && [ "$copy" -gt 0 ] && \
       lk_is_uint "$post" && [ "$post" -gt 0 ]; then
      ok="true"
    fi
    assert_eq "phases_completed_${m}_t1" "$ok" "true" "precheck=$pre copy=$copy postcheck=$post"

    local c_st po_st ok_st="false"
    c_st="$(lk_log_field ${m}-t4 transition copy_us)"
    po_st="$(lk_log_field ${m}-t4 transition postcheck_us)"
    if lk_is_uint "$c_st" && [ "$c_st" -eq 0 ] && \
       lk_is_uint "$po_st" && [ "$po_st" -eq 0 ]; then
      ok_st="true"
    fi
    assert_eq "phases_stale_${m}_t4" "$ok_st" "true" "copy=$c_st postcheck=$po_st"
  done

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
  daemon_start --label main "$DAEMON_BIN" "$cfg_def"
  cli_discover "$b" "$bid" "lk13-a" "" "d1" < /dev/null
  cli_discover "$b" "$bid" "lk13-a" "" "d2" < /dev/null
  daemon_stop

  local main_dirs=()
  for d in "$CURRENT_CASE_DIR/daemon/"*"-main"; do
    [ -d "$d" ] && main_dirs+=("$d")
  done
  local disc_status="not_evidenced"
  if [ ${#main_dirs[@]} -eq 1 ] && [ -f "${main_dirs[0]}/stdout" ]; then
    if grep -q '"event":"discover"' "${main_dirs[0]}/stdout" 2>/dev/null; then
      disc_status="has_discover"
    else
      disc_status="no_discover"
    fi
  fi
  assert_eq "no_discover_log" "$disc_status" "no_discover"

  local p l
  p="$(lk_metrics_field main lookup_point)"
  l="$(lk_metrics_field main lookup_list)"
  assert_eq "metrics_lookup_point" "lookup_point=$p lookup_list=$l" "lookup_point=2 lookup_list=0"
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

  local p_disc_att p_trans_att p_lk_point p_fb_abs p_fb_pend p_fb_mis p_fb_err
  p_disc_att="$(jq -r '.discover_attempts' "$CURRENT_CASE_DIR/ramp/point.summary.json")"
  p_trans_att="$(jq -r '.transition_attempts' "$CURRENT_CASE_DIR/ramp/point.summary.json")"
  p_lk_point="$(lk_metrics_field point lookup_point)"
  p_fb_abs="$(lk_metrics_field point lookup_fallback_absent)"
  p_fb_pend="$(lk_metrics_field point lookup_fallback_pending)"
  p_fb_mis="$(lk_metrics_field point lookup_fallback_mismatch)"
  p_fb_err="$(lk_metrics_field point lookup_fallback_error)"

  local p_metrics_ok="false"
  if lk_is_uint "$p_disc_att" && lk_is_uint "$p_trans_att" && lk_is_uint "$p_lk_point" && \
     lk_is_uint "$p_fb_abs" && lk_is_uint "$p_fb_pend" && lk_is_uint "$p_fb_mis" && lk_is_uint "$p_fb_err"; then
    local p_total=$((p_disc_att + p_trans_att))
    if [ "$p_lk_point" -eq "$p_total" ] && [ "$p_fb_abs" -eq 0 ] && [ "$p_fb_pend" -eq 0 ] && [ "$p_fb_mis" -eq 0 ] && [ "$p_fb_err" -eq 0 ]; then
      p_metrics_ok="true"
    fi
  fi
  assert_eq "metrics_paths_point" "$p_metrics_ok" "true" "disc=$p_disc_att trans=$p_trans_att lookup_point=$p_lk_point fb_abs=$p_fb_abs fb_pend=$p_fb_pend fb_mis=$p_fb_mis fb_err=$p_fb_err"

  local l_disc_att l_trans_att l_lk_list l_lk_point
  l_disc_att="$(jq -r '.discover_attempts' "$CURRENT_CASE_DIR/ramp/list.summary.json")"
  l_trans_att="$(jq -r '.transition_attempts' "$CURRENT_CASE_DIR/ramp/list.summary.json")"
  l_lk_list="$(lk_metrics_field list lookup_list)"
  l_lk_point="$(lk_metrics_field list lookup_point)"

  local l_metrics_ok="false"
  if lk_is_uint "$l_disc_att" && lk_is_uint "$l_trans_att" && lk_is_uint "$l_lk_list" && lk_is_uint "$l_lk_point"; then
    local l_total=$((l_disc_att + l_trans_att))
    if [ "$l_lk_list" -eq "$l_total" ] && [ "$l_lk_point" -eq 0 ]; then
      l_metrics_ok="true"
    fi
  fi
  assert_eq "metrics_paths_list" "$l_metrics_ok" "true" "disc=$l_disc_att trans=$l_trans_att lookup_list=$l_lk_list lookup_point=$l_lk_point"
}
