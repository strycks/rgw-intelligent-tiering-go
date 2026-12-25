#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# report.sh — Generates markdown test execution report from harness evidence.
#
# Responsibility: Reads manifest.json and per-case evidence files to produce
# a comprehensive markdown report covering case outcomes, regression checks,
# hypotheses, spike probes, and binary/harness SHA256 hashes per FIX_v5 §8, docs/PLANS/transition-nopostcheck/FIX_v2.md §3.2.
# Inputs/Outputs: <evidence_run_dir> -> stdout Markdown.
# Ownership: Integration harness report generator.
# What it does NOT do: Does not run test cases or mutate evidence.

set -euo pipefail
export LC_ALL=C

if [ $# -lt 1 ]; then
  echo "Usage: $0 <evidence_run_dir>" >&2
  exit 2
fi

EV_DIR="$1"
MANIFEST="$EV_DIR/manifest.json"

if [ ! -f "$MANIFEST" ]; then
  echo "ERROR: manifest file '$MANIFEST' not found" >&2
  exit 1
fi

RUN_ID="$(jq -r '.run_id // "unknown"' "$MANIFEST")"
STARTED_AT="$(jq -r '.started_at // "unknown"' "$MANIFEST")"
ENDED_AT="$(jq -r '.ended_at // "unknown"' "$MANIFEST")"
SOURCE_REV="$(jq -r '.source_revision // "unknown"' "$MANIFEST")"
CEPH_VER="$(jq -r '.ceph_version // "unknown"' "$MANIFEST")"
OBJECTSTORE="$(jq -r '.objectstore // "unknown"' "$MANIFEST")"
SCRATCH_DEV="$(jq -r '.scratch_device // "none"' "$MANIFEST")"
RUNNER_EXIT="$(jq -r '.runner_exit_code // "unknown"' "$MANIFEST")"

# Helper to extract decision from daemon log using exact string match on job_id with strict JSON parsing
get_decision_from_log() {
  local stdout_f="$1"
  local jid="$2"
  if [ -z "$stdout_f" ] || [ ! -f "$stdout_f" ] || [ -z "$jid" ]; then
    echo ""
    return 0
  fi
  python3 -c '
import json, sys
jid = sys.argv[1]
found = ""
try:
    with open(sys.argv[2]) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            if isinstance(obj, dict) and obj.get("event") == "transition" and obj.get("job_id") == jid:
                found = obj.get("decision", "")
except Exception:
    pass
if found:
    print(found)
' "$jid" "$stdout_f" 2>/dev/null || true
}

# Helper to find S3 class and MD5 tied to key and version
get_s3_info() {
  local c_dir="$1"
  local target_bucket="$2"
  local target_key="$3"
  local target_ver="$4"
  local jsonl_f="$c_dir/s3_assertions.jsonl"

  if [ -z "$target_key" ] || [ ! -f "$jsonl_f" ]; then
    echo "missing"
    return 0
  fi

  local match_ver="$target_ver"
  [ -z "$match_ver" ] && match_ver="-"

  local matched_actual
  matched_actual="$(jq -R -r \
    --arg b "$target_bucket" \
    --arg k "$target_key" \
    --arg v "$match_ver" '
    fromjson? |
    select(
      type == "object" and
      .key == $k and
      .version == $v and
      (if $b != "" and has("bucket") and .bucket != "" then .bucket == $b else true end)
    )
  ' "$jsonl_f" 2>/dev/null | jq -s -r '
    if length == 0 then
      "missing"
    else
      (sort_by(.seq) | last).actual // "missing"
    end
  ')"

  if [ -z "$matched_actual" ] || [ "$matched_actual" = "missing" ]; then
    echo "missing"
    return 0
  fi

  if [ "$match_ver" != "-" ]; then
    echo "${target_key}(${match_ver}): ${matched_actual}"
  else
    echo "${target_key}: ${matched_actual}"
  fi
}

cat <<EOF
# Integration Test Execution Report — Run $RUN_ID

- **Started (UTC):** $STARTED_AT
- **Ended (UTC):** $ENDED_AT
- **Source Revision:** \`$SOURCE_REV\`
- **Ceph Version:** \`$CEPH_VER\`
- **Objectstore:** \`$OBJECTSTORE\`
- **Scratch Device:** \`$SCRATCH_DEV\`
- **Runner Exit Code:** \`$RUNNER_EXIT\`

## Summary

| Metric | Count |
|---|---|
| Total Selected | $(jq -r '.summary.total // 0' "$MANIFEST") |
| PASS | $(jq -r '.summary.passed // 0' "$MANIFEST") |
| FAIL | $(jq -r '.summary.failed // 0' "$MANIFEST") |
| ERROR | $(jq -r '.summary.error // 0' "$MANIFEST") |
| INCONCLUSIVE | $(jq -r '.summary.inconclusive // 0' "$MANIFEST") |
| NOT_RUN | $(jq -r '.summary.not_run // 0' "$MANIFEST") |

## Case Execution Matrix

| ID | Status | Error Reason | Outcome | Error Code | Decision | Flags (p/id/cur) | mtime_ns | S3 class/md5 | Evidence |
|---|---|---|---|---|---|---|---|---|---|
EOF

TOTAL_RESULTS="$(jq -r '.results | length' "$MANIFEST")"
for ((i=0; i<TOTAL_RESULTS; i++)); do
  case_obj="$(jq -r ".results[$i]" "$MANIFEST")"
  cid="$(echo "$case_obj" | jq -r '.id')"
  cstatus="$(echo "$case_obj" | jq -r '.status')"
  cerr="$(echo "$case_obj" | jq -r '.error_reason // empty')"
  [ -z "$cerr" ] && cerr="-"

  c_dir="$EV_DIR/$cid"
  ev_rel="${RUN_ID}/${cid}"

  # Collect all response files using glob into an array (safe against early close pipefail)
  shopt -s nullglob
  all_resp_files=()
  for rf in "$c_dir/responses/"*.json; do
    [ -f "$rf" ] || continue
    [[ "$rf" == *.meta.json ]] && continue
    all_resp_files+=("$rf")
  done
  shopt -u nullglob

  main_resp_file="$c_dir/responses/main.json"
  has_main=0
  if [ -f "$main_resp_file" ]; then
    has_main=1
  fi

  # 1. Main response row
  if [ $has_main -eq 1 ]; then
    main_meta="$c_dir/responses/main.meta.json"
    jid=""
    inv_id=""
    m_bucket=""
    m_key=""
    m_ver=""
    m_cli_rc=""
    if [ -f "$main_meta" ]; then
      jid="$(jq -r '.job_id // empty' "$main_meta" 2>/dev/null || true)"
      inv_id="$(jq -r '.invocation_id // empty' "$main_meta" 2>/dev/null || true)"
      m_bucket="$(jq -r '.bucket // empty' "$main_meta" 2>/dev/null || true)"
      m_key="$(jq -r '.key // empty' "$main_meta" 2>/dev/null || true)"
      m_ver="$(jq -r '.version // empty' "$main_meta" 2>/dev/null || true)"
      m_cli_rc="$(jq -r '.cli_rc // empty' "$main_meta" 2>/dev/null || true)"
    fi

    if [ ! -s "$main_resp_file" ] || ! jq -e . "$main_resp_file" >/dev/null 2>&1; then
      if [ -n "$m_cli_rc" ] && [ "$m_cli_rc" != "0" ]; then
        outcome="no_response(rc=$m_cli_rc)"
      else
        outcome="response_invalid"
      fi
      err_code="-"
      flags="-/-/-"
      mtime_str="-"
    else
      outcome="$(jq -r '.outcome // "-"' "$main_resp_file")"
      err_code="$(jq -r '.error_code // .error.code // "-"' "$main_resp_file")"
      p_val="$(jq -r 'if .snapshot_present == true then 1 elif .snapshot_present == false then 0 else "-" end' "$main_resp_file")"
      id_val="$(jq -r 'if .id_tag_real == true then 1 elif .id_tag_real == false then 0 else "-" end' "$main_resp_file")"
      cur_val="$(jq -r 'if .is_current == true then 1 elif .is_current == false then 0 else "-" end' "$main_resp_file")"
      flags="$p_val/$id_val/$cur_val"
      mtime_str="$(jq -r '.mtime_ns // "-"' "$main_resp_file")"
      [ -z "$jid" ] && jid="$(jq -r '.job_id // empty' "$main_resp_file" 2>/dev/null || true)"
    fi

    # Look up decision from log: join by invocation_id + job_id
    decision=""
    if [ -z "$inv_id" ]; then
      decision="missing_invocation"
    else
      out_stdout="$c_dir/daemon/$inv_id/stdout"
      if [ ! -f "$out_stdout" ]; then
        if [ "$outcome" = "COMPLETED" ]; then
          decision="missing_decision"
        else
          decision="missing"
        fi
      else
        decision="$(get_decision_from_log "$out_stdout" "$jid")"
        if [ "$outcome" = "COMPLETED" ] && [ -z "$decision" ]; then
          decision="missing_decision"
        fi
        if [ -z "$decision" ]; then
          decision="missing"
        fi
      fi
    fi

    # Look up S3 info
    s3_info="$(get_s3_info "$c_dir" "$m_bucket" "$m_key" "$m_ver")"

    printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | [%s](%s) |\n" \
      "$cid" "$cstatus" "$cerr" "$outcome" "$err_code" "$decision" "$flags" "$mtime_str" "$s3_info" "$cid" "$ev_rel"
  else
    # main.json is missing
    if [ ${#all_resp_files[@]} -gt 0 ]; then
      # Case produced responses, but main.json is missing
      printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | [%s](%s) |\n" \
        "$cid" "$cstatus" "$cerr" "missing_main" "-" "-" "-" "-" "-" "$cid" "$ev_rel"
    else
      # Case produced no responses at all (e.g. C2, X03, X04)
      printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | [%s](%s) |\n" \
        "$cid" "$cstatus" "$cerr" "-" "-" "-" "-" "-" "-" "$cid" "$ev_rel"
    fi
  fi

  # 2. Secondary response rows (listed via glob array, sorted by name)
  for rf in "${all_resp_files[@]}"; do
    r_base="$(basename "$rf" .json)"
    [ "$r_base" = "main" ] && continue

    # Meta for secondary response
    s_meta="$c_dir/responses/${r_base}.meta.json"
    s_jid=""
    s_inv_id=""
    s_bucket=""
    s_key=""
    s_ver=""
    s_cli_rc=""
    if [ -f "$s_meta" ]; then
      s_jid="$(jq -r '.job_id // empty' "$s_meta" 2>/dev/null || true)"
      s_inv_id="$(jq -r '.invocation_id // empty' "$s_meta" 2>/dev/null || true)"
      s_bucket="$(jq -r '.bucket // empty' "$s_meta" 2>/dev/null || true)"
      s_key="$(jq -r '.key // empty' "$s_meta" 2>/dev/null || true)"
      s_ver="$(jq -r '.version // empty' "$s_meta" 2>/dev/null || true)"
      s_cli_rc="$(jq -r '.cli_rc // empty' "$s_meta" 2>/dev/null || true)"
    fi

    if [ ! -s "$rf" ] || ! jq -e . "$rf" >/dev/null 2>&1; then
      if [ -n "$s_cli_rc" ] && [ "$s_cli_rc" != "0" ]; then
        s_out="no_response(rc=$s_cli_rc)"
      else
        s_out="response_invalid"
      fi
      s_err="-"
      s_flags="-/-/-"
      s_mtime="-"
    else
      s_out="$(jq -r '.outcome // "-"' "$rf")"
      s_err="$(jq -r '.error_code // .error.code // "-"' "$rf")"
      s_p="$(jq -r 'if .snapshot_present == true then 1 elif .snapshot_present == false then 0 else "-" end' "$rf")"
      s_id="$(jq -r 'if .id_tag_real == true then 1 elif .id_tag_real == false then 0 else "-" end' "$rf")"
      s_cur="$(jq -r 'if .is_current == true then 1 elif .is_current == false then 0 else "-" end' "$rf")"
      s_flags="$s_p/$s_id/$s_cur"
      s_mtime="$(jq -r '.mtime_ns // "-"' "$rf")"
      [ -z "$s_jid" ] && s_jid="$(jq -r '.job_id // empty' "$rf" 2>/dev/null || true)"
    fi

    s_dec=""
    if [ -z "$s_inv_id" ]; then
      s_dec="missing_invocation"
    else
      s_stdout="$c_dir/daemon/$s_inv_id/stdout"
      if [ ! -f "$s_stdout" ]; then
        if [ "$s_out" = "COMPLETED" ]; then
          s_dec="missing_decision"
        else
          s_dec="missing"
        fi
      else
        s_dec="$(get_decision_from_log "$s_stdout" "$s_jid")"
        if [ "$s_out" = "COMPLETED" ] && [ -z "$s_dec" ]; then
          s_dec="missing_decision"
        fi
        if [ -z "$s_dec" ]; then
          s_dec="missing"
        fi
      fi
    fi

    s_s3="$(get_s3_info "$c_dir" "$s_bucket" "$s_key" "$s_ver")"

    printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | [%s](%s) |\n" \
      "$cid ($r_base)" "$cstatus" "-" "$s_out" "$s_err" "$s_dec" "$s_flags" "$s_mtime" "$s_s3" "$cid" "$ev_rel"
  done
done

# Not executed
NOT_EXEC_CNT="$(jq -r '.not_executed | length' "$MANIFEST")"
if [ "$NOT_EXEC_CNT" -gt 0 ]; then
  cat <<EOF

## Cases Not Executed

EOF
  for ((i=0; i<NOT_EXEC_CNT; i++)); do
    echo "- $(jq -r ".not_executed[$i]" "$MANIFEST")"
  done
fi

cat <<EOF

## Overall Regression Checks (§7)

EOF

regression_violations=0
missing_decision_count=0

# Helper to scan all responses and decisions in a case
# 1. Responses and meta validation
for ((i=0; i<TOTAL_RESULTS; i++)); do
  cid="$(jq -r ".results[$i].id" "$MANIFEST")"
  c_dir="$EV_DIR/$cid"

  shopt -s nullglob
  c_resp_files=()
  for rf in "$c_dir/responses/"*.json; do
    [ -f "$rf" ] || continue
    [[ "$rf" == *.meta.json ]] && continue
    c_resp_files+=("$rf")
  done
  shopt -u nullglob

  for rf in "${c_resp_files[@]}"; do
    rf_base="$(basename "$rf" .json)"
    meta_f="$c_dir/responses/${rf_base}.meta.json"
    cli_rc=""
    if [ ! -f "$meta_f" ]; then
      echo "- **VIOLATION:** Case \`$cid\` response \`$rf_base\` missing meta file"
      regression_violations=$((regression_violations + 1))
    else
      cli_rc="$(jq -r '.cli_rc // empty' "$meta_f" 2>/dev/null || true)"
    fi

    if [ ! -s "$rf" ] || ! jq -e . "$rf" >/dev/null 2>&1; then
      if [ -z "$cli_rc" ] || [ "$cli_rc" = "0" ]; then
        echo "- **VIOLATION:** Case \`$cid\` response \`$rf_base\` is empty or unparseable with cli_rc=0 (response_invalid)"
        regression_violations=$((regression_violations + 1))
      fi
    else
      out="$(jq -r '.outcome // empty' "$rf" 2>/dev/null || true)"
      case "$out" in
        DISCOVERED|COMPLETED|ALREADY_IN_TARGET|BUSY|STALE|UNSUPPORTED|NOT_FOUND|INVALID_REQUEST|OVERLOADED|BACKPRESSURE|SOURCE_MUTATED|DEST_MUTATED|UNKNOWN)
          ;;
        *)
          echo "- **VIOLATION:** Case \`$cid\` response \`$rf_base\` has disallowed outcome \`$out\`"
          regression_violations=$((regression_violations + 1))
          ;;
      esac
    fi
  done
done

# 2. Every COMPLETED response must have decision row5
for ((i=0; i<TOTAL_RESULTS; i++)); do
  cid="$(jq -r ".results[$i].id" "$MANIFEST")"
  c_dir="$EV_DIR/$cid"

  shopt -s nullglob
  c_resp_files=()
  for rf in "$c_dir/responses/"*.json; do
    [ -f "$rf" ] || continue
    [[ "$rf" == *.meta.json ]] && continue
    c_resp_files+=("$rf")
  done
  shopt -u nullglob

  for rf in "${c_resp_files[@]}"; do
    if [ -s "$rf" ] && jq -e . "$rf" >/dev/null 2>&1; then
      out="$(jq -r '.outcome // empty' "$rf" 2>/dev/null || true)"
      if [ "$out" = "COMPLETED" ]; then
        rf_base="$(basename "$rf" .json)"
        meta_f="$c_dir/responses/${rf_base}.meta.json"
        jid=""
        inv_id=""
        if [ -f "$meta_f" ]; then
          jid="$(jq -r '.job_id // empty' "$meta_f" 2>/dev/null || true)"
          inv_id="$(jq -r '.invocation_id // empty' "$meta_f" 2>/dev/null || true)"
        fi
        [ -z "$jid" ] && jid="$(jq -r '.job_id // empty' "$rf" 2>/dev/null || true)"

        if [ -z "$inv_id" ]; then
          echo "- **VIOLATION:** Case \`$cid\` response \`$rf_base\` is COMPLETED but missing invocation_id"
          regression_violations=$((regression_violations + 1))
        else
          out_stdout="$c_dir/daemon/$inv_id/stdout"
          dec="$(get_decision_from_log "$out_stdout" "$jid")"

          if [ -z "$dec" ]; then
            echo "- **VIOLATION:** Case \`$cid\` response \`$rf_base\` is COMPLETED but has missing decision in log (expected rc_ok)"
            missing_decision_count=$((missing_decision_count + 1))
            regression_violations=$((regression_violations + 1))
          elif [ "$dec" != "rc_ok" ]; then
            echo "- **VIOLATION:** Case \`$cid\` response \`$rf_base\` is COMPLETED but decision is \`$dec\` (expected rc_ok)"
            regression_violations=$((regression_violations + 1))
          fi
        fi
      fi
    fi
  done
done

# 3. No case other than H8a/H8b/X05 has decision rc_enoent (across all responses, logs and assertions)
for ((i=0; i<TOTAL_RESULTS; i++)); do
  cid="$(jq -r ".results[$i].id" "$MANIFEST")"
  if [ "$cid" != "H8a" ] && [ "$cid" != "H8b" ] && [ "$cid" != "X05" ]; then
    c_dir="$EV_DIR/$cid"

    # Scan all responses
    shopt -s nullglob
    c_resp_files=()
    for rf in "$c_dir/responses/"*.json; do
      [ -f "$rf" ] || continue
      [[ "$rf" == *.meta.json ]] && continue
      c_resp_files+=("$rf")
    done
    shopt -u nullglob

    for rf in "${c_resp_files[@]}"; do
      rf_base="$(basename "$rf" .json)"
      meta_f="$c_dir/responses/${rf_base}.meta.json"
      jid=""
      inv_id=""
      if [ -f "$meta_f" ]; then
        jid="$(jq -r '.job_id // empty' "$meta_f" 2>/dev/null || true)"
        inv_id="$(jq -r '.invocation_id // empty' "$meta_f" 2>/dev/null || true)"
      fi
      [ -z "$jid" ] && jid="$(jq -r '.job_id // empty' "$rf" 2>/dev/null || true)"

      if [ -n "$inv_id" ]; then
        out_stdout="$c_dir/daemon/$inv_id/stdout"
        dec="$(get_decision_from_log "$out_stdout" "$jid")"
        if [ "$dec" = "rc_enoent" ]; then
          echo "- **VIOLATION:** Non-H8/X05 case \`$cid\` response \`$rf_base\` produced decision \`rc_enoent\`"
          regression_violations=$((regression_violations + 1))
        fi
      fi
    done

    # Scan all daemon stdout logs directly
    shopt -s nullglob
    c_stdouts=("$c_dir/daemon/"*/stdout)
    shopt -u nullglob
    for sf in "${c_stdouts[@]}"; do
      if grep -q '"decision"[[:space:]]*:[[:space:]]*"rc_enoent"' "$sf" 2>/dev/null; then
        echo "- **VIOLATION:** Non-H8/X05 case \`$cid\` produced decision \`rc_enoent\` in log \`$(basename "$(dirname "$sf")")/stdout\`"
        regression_violations=$((regression_violations + 1))
      fi
    done

    # Check assertions.txt
    if [ -f "$c_dir/assertions.txt" ]; then
      if grep -q ' decision actual=<rc_enoent>' "$c_dir/assertions.txt" 2>/dev/null; then
        echo "- **VIOLATION:** Non-H8/X05 case \`$cid\` produced decision \`rc_enoent\` in assertion log"
        regression_violations=$((regression_violations + 1))
      fi
    fi
  fi
done

# 4. Legacy row* decisions are prohibited everywhere; non-race cases must not have rc_ok_unfenced, pre_head_missing, pre_index_head_class_mismatch
non_race_prohibited=(rc_ok_unfenced pre_head_missing pre_index_head_class_mismatch)
for ((i=0; i<TOTAL_RESULTS; i++)); do
  cid="$(jq -r ".results[$i].id" "$MANIFEST")"
  c_dir="$EV_DIR/$cid"

  # Scan for any row* decision in all cases (strict regression against legacy classification)
  shopt -s nullglob
  c_stdouts=("$c_dir/daemon/"*/stdout)
  shopt -u nullglob
  for sf in "${c_stdouts[@]}"; do
    if grep -qE '"decision"[[:space:]]*:[[:space:]]*"row[0-9]' "$sf" 2>/dev/null; then
      echo "- **VIOLATION:** Case \`$cid\` produced legacy row* decision in log \`$(basename "$(dirname "$sf")")/stdout\`"
      regression_violations=$((regression_violations + 1))
    fi
  done

  is_race=false
  case "$cid" in
    R*|H8b|N2|N3|N4|A1|X05|X06) is_race=true ;;
  esac

  if [ "$is_race" = false ]; then
    shopt -s nullglob
    c_resp_files=()
    for rf in "$c_dir/responses/"*.json; do
      [ -f "$rf" ] || continue
      [[ "$rf" == *.meta.json ]] && continue
      c_resp_files+=("$rf")
    done
    shopt -u nullglob

    for rf in "${c_resp_files[@]}"; do
      rf_base="$(basename "$rf" .json)"
      meta_f="$c_dir/responses/${rf_base}.meta.json"
      jid=""
      inv_id=""
      if [ -f "$meta_f" ]; then
        jid="$(jq -r '.job_id // empty' "$meta_f" 2>/dev/null || true)"
        inv_id="$(jq -r '.invocation_id // empty' "$meta_f" 2>/dev/null || true)"
      fi
      [ -z "$jid" ] && jid="$(jq -r '.job_id // empty' "$rf" 2>/dev/null || true)"

      if [ -n "$inv_id" ]; then
        out_stdout="$c_dir/daemon/$inv_id/stdout"
        dec="$(get_decision_from_log "$out_stdout" "$jid")"
        for p in "${non_race_prohibited[@]}"; do
          if [ "$dec" = "$p" ]; then
            echo "- **VIOLATION:** Non-race case \`$cid\` response \`$rf_base\` produced prohibited decision \`$p\`"
            regression_violations=$((regression_violations + 1))
          fi
        done
      fi
    done

    # Scan all daemon stdout logs directly
    shopt -s nullglob
    c_stdouts=("$c_dir/daemon/"*/stdout)
    shopt -u nullglob
    for sf in "${c_stdouts[@]}"; do
      for p in "${non_race_prohibited[@]}"; do
        if grep -q "\"decision\"[[:space:]]*:[[:space:]]*\"$p\"" "$sf" 2>/dev/null; then
          echo "- **VIOLATION:** Non-race case \`$cid\` produced prohibited decision \`$p\` in log \`$(basename "$(dirname "$sf")")/stdout\`"
          regression_violations=$((regression_violations + 1))
        fi
      done
    done

    # Check assertions.txt
    if [ -f "$c_dir/assertions.txt" ]; then
      for p in "${non_race_prohibited[@]}"; do
        if grep -q " decision actual=<$p>" "$c_dir/assertions.txt" 2>/dev/null; then
          echo "- **VIOLATION:** Non-race case \`$cid\` produced prohibited decision \`$p\` in assertions"
          regression_violations=$((regression_violations + 1))
        fi
      done
    fi
  fi
done

# 5. Stat index scan: rc 1 -> stat_error
for ((i=0; i<TOTAL_RESULTS; i++)); do
  cid="$(jq -r ".results[$i].id" "$MANIFEST")"
  c_dir="$EV_DIR/$cid"
  stat_idx="$c_dir/stat/index.jsonl"
  if [ -f "$stat_idx" ]; then
    while IFS= read -r sline || [ -n "$sline" ]; do
      [ -z "$sline" ] && continue
      s_rc="$(echo "$sline" | jq -r '.rc // empty' 2>/dev/null || true)"
      if [ "$s_rc" = "1" ]; then
        s_lbl="$(echo "$sline" | jq -r '.label // empty' 2>/dev/null || true)"
        echo "- **VIOLATION:** Case \`$cid\` stat index has error row with rc=1 label=\`$s_lbl\` (stat_error)"
        regression_violations=$((regression_violations + 1))
      fi
    done < "$stat_idx"
  fi
done

# 6. Ramp summary outcome validation
allowed_ramp_outcomes=(COMPLETED ALREADY_IN_TARGET BUSY STALE UNSUPPORTED NOT_FOUND INVALID_REQUEST OVERLOADED BACKPRESSURE SOURCE_MUTATED DEST_MUTATED)
for ((i=0; i<TOTAL_RESULTS; i++)); do
  cid="$(jq -r ".results[$i].id" "$MANIFEST")"
  c_dir="$EV_DIR/$cid"

  shopt -s nullglob
  ramp_files=("$c_dir/ramp/"*.summary.json "$c_dir/"*.summary.json)
  shopt -u nullglob

  for rf in "${ramp_files[@]}"; do
    [ -f "$rf" ] || continue
    rf_base="$(basename "$rf")"
    if [ -s "$rf" ] && jq -e . "$rf" >/dev/null 2>&1; then
      disallowed_outcomes="$(python3 -c '
import json, sys
allowed = set(sys.argv[1:])
try:
    with open("'"$rf"'") as f:
        d = json.load(f)
    bad = []
    for m_name in ("items_by_final", "transition_attempts_by_outcome"):
        m = d.get(m_name, {})
        if isinstance(m, dict):
            for k, count in m.items():
                if count > 0 and k not in allowed:
                    bad.append(f"{m_name}.{k}={count}")
    if bad:
        print(", ".join(bad))
except Exception:
    pass
' "${allowed_ramp_outcomes[@]}" 2>/dev/null || true)"
      if [ -n "$disallowed_outcomes" ]; then
        echo "- **VIOLATION:** Case \`$cid\` ramp summary \`$rf_base\` has disallowed outcome: $disallowed_outcomes"
        regression_violations=$((regression_violations + 1))
      fi
    fi
  done
done

# 7. Strict log line validation: every complete line in stdout must be valid JSON
for ((i=0; i<TOTAL_RESULTS; i++)); do
  cid="$(jq -r ".results[$i].id" "$MANIFEST")"
  c_dir="$EV_DIR/$cid"

  shopt -s nullglob
  stdout_files=("$c_dir/daemon/"*/stdout)
  shopt -u nullglob

  for sf in "${stdout_files[@]}"; do
    [ -f "$sf" ] || continue
    inv_dir="$(basename "$(dirname "$sf")")"
    bad_line="$(python3 -c '
import json, sys
with open("'"$sf"'") as f:
    for idx, line in enumerate(f, 1):
        s = line.strip()
        if not s:
            continue
        try:
            json.loads(s)
        except Exception:
            print(f"line {idx}")
            sys.exit(0)
' 2>/dev/null || true)"
    if [ -n "$bad_line" ]; then
      echo "- **VIOLATION:** Case \`$cid\` invocation \`$inv_dir\` has malformed JSON log line ($bad_line): log_invalid"
      regression_violations=$((regression_violations + 1))
    fi
  done
done

if [ $regression_violations -eq 0 ] && [ $missing_decision_count -eq 0 ]; then
  echo "All regression checks passed. No unexpected rc_enoent or race decisions observed."
fi

cat <<EOF

## Hypotheses Status (§7.8)

> **Note:** Evaluated in dedicated Ceph Reef vstart $OBJECTSTORE environment (scratch: $SCRATCH_DEV). Does not represent production fault frequencies.

EOF

eval_h1a="inconclusive"
ev_h1a="${RUN_ID}/H8a"
note_h1a="Verified tail deletion on 64MiB object"
if [ -d "$EV_DIR/H8a" ]; then
  tail_stat_after="$EV_DIR/H8a/tail_stat_after.txt"
  stat_enoent=0
  if [ -f "$tail_stat_after" ] && grep -qiE "No such file or directory|error 2|enoent" "$tail_stat_after" 2>/dev/null; then
    stat_enoent=1
  fi

  tail_proof_ok=0
  if [ -f "$EV_DIR/H8a/manifest_fields_h8a.json" ]; then
    tail_proof_ok=1
  fi

  stderr_enoent=0
  h8a_inv_id="$(jq -r '.invocation_id // empty' "$EV_DIR/H8a/responses/main.meta.json" 2>/dev/null || true)"
  h8a_stderr=""
  h8a_dec=""
  if [ -n "$h8a_inv_id" ]; then
    h8a_stderr="$EV_DIR/H8a/daemon/$h8a_inv_id/stderr"
    h8a_stdout="$EV_DIR/H8a/daemon/$h8a_inv_id/stdout"
    h8a_jid="$(jq -r '.job_id // empty' "$EV_DIR/H8a/responses/main.meta.json" 2>/dev/null || true)"
    h8a_dec="$(get_decision_from_log "$h8a_stdout" "$h8a_jid")"
  fi
  if [ -f "$h8a_stderr" ] && grep -q "fail to read object data, ret = -2" "$h8a_stderr" 2>/dev/null; then
    stderr_enoent=1
  fi

  main_resp="$EV_DIR/H8a/responses/main.json"
  h8a_out=""
  _h8a_err=""
  if [ -f "$main_resp" ]; then
    h8a_out="$(jq -r '.outcome // empty' "$main_resp" 2>/dev/null || true)"
    _h8a_err="$(jq -r '.error_code // empty' "$main_resp" 2>/dev/null || true)"
  fi

  h8a_status="$(jq -r '.results[] | select(.id == "H8a") | .status' "$MANIFEST" 2>/dev/null || echo "NOT_RUN")"

  if [ $stat_enoent -eq 1 ] && [ $tail_proof_ok -eq 1 ]; then
    if [ "$h8a_status" = "PASS" ] && [ "$h8a_out" = "UNKNOWN" ] && [ "$h8a_dec" = "rc_enoent" ] && [ $stderr_enoent -eq 1 ]; then
      eval_h1a="confirmed"
    elif [ "$h8a_out" != "UNKNOWN" ] || [ "$h8a_dec" != "rc_enoent" ]; then
      eval_h1a="refuted"
    else
      eval_h1a="inconclusive"
    fi
  else
    eval_h1a="inconclusive"
    note_h1a="Prerequisites not met (tail proof or tail deletion ENOENT not evidenced)"
  fi
fi

eval_h0="inconclusive"
eval_h1b="inconclusive"
ev_h8b="${RUN_ID}/H8b"
note_h0="Concurrent helper rewrite + GC race"
note_h1b="Concurrent GC tail deletion + retry recovery"

obs_file="$EV_DIR/H8b/observations.json"
if [ -f "$obs_file" ]; then
  t_old_count="$(jq -r '.t_old_count // 0' "$obs_file" 2>/dev/null || echo 0)"
  helper_pub="$(jq -r '.helper_published // false' "$obs_file" 2>/dev/null || echo false)"
  t_new_disjoint="$(jq -r '.t_new_disjoint // false' "$obs_file" 2>/dev/null || echo false)"
  gc_purged="$(jq -r '.gc_purged_all // false' "$obs_file" 2>/dev/null || echo false)"
  m_out="$(jq -r '.main_outcome // empty' "$obs_file" 2>/dev/null || true)"
  m_dec="$(jq -r '.main_decision // empty' "$obs_file" 2>/dev/null || true)"
  enoent_seen="$(jq -r '.enoent_stderr_seen // false' "$obs_file" 2>/dev/null || echo false)"
  r_out="$(jq -r '.retry_outcome // empty' "$obs_file" 2>/dev/null || true)"
  r_dec="$(jq -r '.retry_decision // empty' "$obs_file" 2>/dev/null || true)"

  prereqs_ok=false
  if [ "$helper_pub" = "true" ] && [ "$t_new_disjoint" = "true" ] && [ "$gc_purged" = "true" ] && [ "$t_old_count" -gt 0 ]; then
    prereqs_ok=true
  fi

  has_concrete_values=false
  if [ -n "$m_dec" ] && [ "$m_dec" != "null" ] && [ -n "$r_out" ] && [ "$r_out" != "null" ] && [ -n "$r_dec" ] && [ "$r_dec" != "null" ]; then
    has_concrete_values=true
  fi

  if [ "$prereqs_ok" = "true" ] && [ "$has_concrete_values" = "true" ]; then
    # H0
    if [ "$m_out" = "UNKNOWN" ] && [ "$m_dec" = "rc_enoent" ] && [ "$enoent_seen" = "true" ]; then
      eval_h0="confirmed"
    elif [ "$m_out" = "COMPLETED" ] || [ "$m_out" = "ALREADY_IN_TARGET" ] || [ "$m_dec" = "rc_ok" ]; then
      eval_h0="refuted"
    else
      eval_h0="inconclusive"
      note_h0="Observation did not match confirmed or refuted criteria"
    fi

    # H1b
    if [ "$m_out" = "UNKNOWN" ] && [ "$m_dec" = "rc_enoent" ] && [ "$r_out" = "COMPLETED" ] && [ "$r_dec" = "rc_ok" ]; then
      eval_h1b="confirmed"
    elif [ "$enoent_seen" = "false" ] && [ "$m_dec" != "rc_enoent" ]; then
      eval_h1b="refuted"
    else
      eval_h1b="inconclusive"
      note_h1b="Observation did not match confirmed or refuted criteria"
    fi
  else
    eval_h0="inconclusive"
    eval_h1b="inconclusive"
    if [ "$prereqs_ok" != "true" ]; then
      note_h0="Prerequisites not met (helper publication or GC purge not evidenced)"
      note_h1b="Prerequisites not met (helper publication or GC purge not evidenced)"
    else
      note_h0="Inconclusive: missing concrete main_decision or retry observations"
      note_h1b="Inconclusive: missing concrete main_decision or retry observations"
    fi
  fi
else
  eval_h0="inconclusive"
  eval_h1b="inconclusive"
  note_h0="Missing observations.json"
  note_h1b="Missing observations.json"
fi

cat <<EOF
| Hypothesis | Status | Evidence Path | Note |
|---|---|---|---|
| **H1a** (RADOS ENOENT -> rc_enoent UNKNOWN) | \`$eval_h1a\` | [$ev_h1a]($ev_h1a) | $note_h1a |
| **H0** (Transition prepare caches state) | \`$eval_h0\` | [$ev_h8b]($ev_h8b) | $note_h0 |
| **H1b** (Concurrent GC tail removal yields ENOENT) | \`$eval_h1b\` | [$ev_h8b]($ev_h8b) | $note_h1b |

## Large Object Measurements

| Case | Invocation ID | Size (MiB) | Duration (ns) | CLI RC | Outcome | Decision | Job ID | Selected MiB | Valid | Reason |
|---|---|---|---|---|---|---|---|---|---|---|
EOF

python3 -c '
import json, sys, glob, os

ev_dir = sys.argv[1]
pattern = os.path.join(ev_dir, "*", "large_object.json")
lo_files = sorted(glob.glob(pattern))
root_lo = os.path.join(ev_dir, "large_object.json")
if os.path.isfile(root_lo) and root_lo not in lo_files:
    lo_files.append(root_lo)

for lof in lo_files:
    c_name = os.path.basename(os.path.dirname(lof))
    if lof == root_lo:
        c_name = "run"
    try:
        with open(lof) as f:
            d = json.load(f)
    except Exception:
        continue

    inv_id = d.get("invocation_id") or "-"
    selected_mib = d.get("selected_mib") if d.get("selected_mib") is not None else "-"
    valid = d.get("valid") if d.get("valid") is not None else "-"
    reason = d.get("reason") or "-"
    samples = d.get("samples") or []

    if not samples:
        print(f"| {c_name} | {inv_id} | - | - | - | - | - | - | {selected_mib} | {valid} | {reason} |")
    else:
        for s in samples:
            smib = s.get("size_mib", "-")
            dur = s.get("duration_ns", "-")
            rc = s.get("cli_rc", "-")
            out = s.get("outcome", "-")
            dec = s.get("decision", "-")
            job = s.get("job_id", "-")
            print(f"| {c_name} | {inv_id} | {smib} | {dur} | {rc} | {out} | {dec} | {job} | {selected_mib} | {valid} | {reason} |")
' "$EV_DIR"

cat <<EOF

## Spike D7 Probes (SP1–SP4)

| Case | Probes Collected | Target Findings | Evidence |
|---|---|---|---|
EOF

for sp in SP1 SP2 SP3 SP4; do
  sp_file="$EV_DIR/$sp/probe.jsonl"
  sp_ev="${RUN_ID}/$sp"
  cnt=0
  findings="inconclusive (no probe records)"
  if [ -f "$sp_file" ]; then
    cnt="$(wc -l < "$sp_file" 2>/dev/null || echo 0)"
    if [ "$cnt" -gt 0 ]; then
      py_eval="$(python3 -c '
import json, sys
all_feasible = True
has_missing = False
mismatches = []
try:
    with open("'"$sp_file"'") as f:
        lines = [l.strip() for l in f if l.strip()]
    if not lines:
        print("inconclusive (empty probe file)")
        sys.exit(0)
    for l in lines:
        try:
            d = json.loads(l)
        except Exception:
            print("inconclusive (invalid json in probe)")
            sys.exit(0)
        req_fields = ["r", "exists", "is_olh", "head_mtime_ns", "index_mtime_ns", "head_size", "index_size", "head_class", "index_class"]
        for rf in req_fields:
            if rf not in d or d[rf] is None:
                has_missing = True
                break
        if has_missing:
            break
        try:
            r = int(d.get("r"))
            ex = int(d.get("exists"))
            hs = int(d.get("head_size"))
            is_sz = int(d.get("index_size"))
        except (ValueError, TypeError):
            has_missing = True
            break
        hm = str(d.get("head_mtime_ns"))
        im = str(d.get("index_mtime_ns"))
        hc = str(d.get("head_class"))
        ic = str(d.get("index_class"))
        step = str(d.get("step", ""))
        if r != 0 or ex != 1 or hm != im or hs != is_sz or hc != ic:
            all_feasible = False
            mismatches.append(f"{step}(r={r},ex={ex},mtime={hm==im},sz={hs==is_sz},cls={hc==ic})")
    if has_missing:
        print("inconclusive (missing probe fields)")
    elif all_feasible:
        print("feasible (r=0 exists=1 mtime/size/class match)")
    else:
        print("not feasible: " + ", ".join(mismatches[:3]))
except Exception as e:
    print(f"inconclusive ({e})")
' 2>/dev/null || echo "inconclusive (eval error)")"
      findings="$py_eval"
    fi
  fi
  printf "| %s | %d probe records | %s | [%s](%s) |\n" "$sp" "$cnt" "$findings" "$sp" "$sp_ev"
done

cat <<EOF

## Binary and Harness Checksums

### Binaries
\`\`\`json
$(jq '.binaries // {}' "$MANIFEST")
\`\`\`

### Harness
\`\`\`json
$(jq '.harness // {}' "$MANIFEST")
\`\`\`
EOF
