#!/usr/bin/env bash
# report.sh — Generates markdown test execution report from harness evidence.
#
# Responsibility: Reads manifest.json and per-case evidence files to produce
# a comprehensive markdown report covering case outcomes, regression checks,
# hypotheses, spike probes, and binary/harness SHA256 hashes per FIX_v5 §8.
# Inputs/Outputs: <evidence_run_dir> -> stdout Markdown.
# Ownership: Integration harness report generator.
# What it does NOT do: Does not run test cases or mutate evidence.

set -euo pipefail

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

# Helper to find invocation stdout file without brittle grep/pipeline
find_invocation_stdout() {
  local c_dir="$1"
  local inv="$2"
  local cand
  for cand in "$c_dir/daemon/"*"-$inv"/stdout "$c_dir/daemon/$inv"/stdout "$c_dir/daemon.stdout"; do
    if [ -f "$cand" ]; then
      echo "$cand"
      return 0
    fi
  done
  echo ""
}

# Helper to extract decision from daemon log using exact string match on job_id
get_decision_from_log() {
  local stdout_f="$1"
  local jid="$2"
  if [ -z "$stdout_f" ] || [ ! -f "$stdout_f" ] || [ -z "$jid" ]; then
    echo ""
    return 0
  fi
  jq -R -r --arg jid "$jid" \
    'fromjson? | select(type == "object" and .event == "transition" and .job_id == $jid) | .decision // empty' \
    "$stdout_f" 2>/dev/null | tail -n1 || true
}

# Helper to find S3 class and MD5 tied to key and version
get_s3_info() {
  local c_dir="$1"
  local target_key="$2"
  local target_ver="$3"
  local assertions_f="$c_dir/assertions.txt"

  if [ ! -f "$assertions_f" ]; then
    echo "-"
    return 0
  fi

  local sc_val=""
  local md5_val=""

  if [ -n "$target_key" ]; then
    if [ -n "$target_ver" ] && [ "$target_ver" != "-" ] && [ "$target_ver" != "null" ]; then
      sc_val="$(grep ' s3_class ' "$assertions_f" 2>/dev/null | grep "key=$target_key" | grep "version=$target_ver" | tail -n1 | sed -n 's/.*actual=<\([^>]*\)>.*/\1/p' || true)"
      md5_val="$(grep ' s3_md5 ' "$assertions_f" 2>/dev/null | grep "key=$target_key" | grep "version=$target_ver" | tail -n1 | sed -n 's/.*actual=<\([^>]*\)>.*/\1/p' || true)"
    else
      sc_val="$(grep ' s3_class ' "$assertions_f" 2>/dev/null | grep "key=$target_key" | tail -n1 | sed -n 's/.*actual=<\([^>]*\)>.*/\1/p' || true)"
      md5_val="$(grep ' s3_md5 ' "$assertions_f" 2>/dev/null | grep "key=$target_key" | tail -n1 | sed -n 's/.*actual=<\([^>]*\)>.*/\1/p' || true)"
    fi
  fi

  # Fallback for assertions without key= tags (e.g. legacy or minimal test assertions)
  if [ -z "$sc_val" ] && [ -z "$md5_val" ]; then
    sc_val="$(grep -E ' (s3_class|s3_class_recorded) actual=<' "$assertions_f" 2>/dev/null | head -n1 | sed -n 's/.*actual=<\([^>]*\)>.*/\1/p' || true)"
    md5_val="$(grep ' s3_md5 actual=<' "$assertions_f" 2>/dev/null | head -n1 | sed -n 's/.*actual=<\([^>]*\)>.*/\1/p' || true)"
  fi

  if [ -z "$sc_val" ] && [ -z "$md5_val" ]; then
    if [ -f "$c_dir/md5.txt" ]; then
      md5_val="$(head -n1 "$c_dir/md5.txt" 2>/dev/null | awk '{print $2}' || true)"
    fi
  fi

  if [ -n "$sc_val" ] || [ -n "$md5_val" ]; then
    local pair="${sc_val:-"-"}/${md5_val:-"-"}"
    if [ -n "$target_key" ]; then
      if [ -n "$target_ver" ] && [ "$target_ver" != "-" ] && [ "$target_ver" != "null" ]; then
        echo "${target_key}(${target_ver}): ${pair}"
      else
        echo "${target_key}: ${pair}"
      fi
    else
      echo "$pair"
    fi
  else
    echo "-"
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
    outcome="$(jq -r '.outcome // "-"' "$main_resp_file")"
    err_code="$(jq -r '.error_code // .error.code // "-"' "$main_resp_file")"
    p_val="$(jq -r 'if .snapshot_present == true then 1 elif .snapshot_present == false then 0 else "-" end' "$main_resp_file")"
    id_val="$(jq -r 'if .id_tag_real == true then 1 elif .id_tag_real == false then 0 else "-" end' "$main_resp_file")"
    cur_val="$(jq -r 'if .is_current == true then 1 elif .is_current == false then 0 else "-" end' "$main_resp_file")"
    flags="$p_val/$id_val/$cur_val"
    mtime_str="$(jq -r '.mtime_ns // "-"' "$main_resp_file")"

    # Find job_id, invocation, key, version from main.meta.json
    main_meta="$c_dir/responses/main.meta.json"
    jid=""
    inv="main"
    m_key=""
    m_ver=""
    if [ -f "$main_meta" ]; then
      jid="$(jq -r '.job_id // empty' "$main_meta" 2>/dev/null || true)"
      inv="$(jq -r '.invocation // "main"' "$main_meta" 2>/dev/null || true)"
      m_key="$(jq -r '.key // empty' "$main_meta" 2>/dev/null || true)"
      m_ver="$(jq -r '.version // empty' "$main_meta" 2>/dev/null || true)"
    fi
    [ -z "$jid" ] && jid="$(jq -r '.job_id // empty' "$main_resp_file" 2>/dev/null || true)"

    # Look up decision from log
    out_stdout="$(find_invocation_stdout "$c_dir" "$inv")"
    decision="$(get_decision_from_log "$out_stdout" "$jid")"
    if [ "$outcome" = "COMPLETED" ] && [ -z "$decision" ]; then
      decision="missing_decision"
    fi
    [ -z "$decision" ] && decision="-"

    # Look up S3 info
    s3_info="$(get_s3_info "$c_dir" "$m_key" "$m_ver")"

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

    s_out="$(jq -r '.outcome // "-"' "$rf")"
    s_err="$(jq -r '.error_code // .error.code // "-"' "$rf")"
    s_p="$(jq -r 'if .snapshot_present == true then 1 elif .snapshot_present == false then 0 else "-" end' "$rf")"
    s_id="$(jq -r 'if .id_tag_real == true then 1 elif .id_tag_real == false then 0 else "-" end' "$rf")"
    s_cur="$(jq -r 'if .is_current == true then 1 elif .is_current == false then 0 else "-" end' "$rf")"
    s_flags="$s_p/$s_id/$s_cur"
    s_mtime="$(jq -r '.mtime_ns // "-"' "$rf")"

    # Meta for secondary response
    s_meta="$c_dir/responses/${r_base}.meta.json"
    s_jid=""
    s_inv="main"
    s_key=""
    s_ver=""
    if [ -f "$s_meta" ]; then
      s_jid="$(jq -r '.job_id // empty' "$s_meta" 2>/dev/null || true)"
      s_inv="$(jq -r '.invocation // "main"' "$s_meta" 2>/dev/null || true)"
      s_key="$(jq -r '.key // empty' "$s_meta" 2>/dev/null || true)"
      s_ver="$(jq -r '.version // empty' "$s_meta" 2>/dev/null || true)"
    fi
    [ -z "$s_jid" ] && s_jid="$(jq -r '.job_id // empty' "$rf" 2>/dev/null || true)"

    s_stdout="$(find_invocation_stdout "$c_dir" "$s_inv")"
    s_dec="$(get_decision_from_log "$s_stdout" "$s_jid")"
    if [ "$s_out" = "COMPLETED" ] && [ -z "$s_dec" ]; then
      s_dec="missing_decision"
    fi
    [ -z "$s_dec" ] && s_dec="-"

    s_s3="$(get_s3_info "$c_dir" "$s_key" "$s_ver")"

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
# 1. Every COMPLETED response must have decision row5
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
    out="$(jq -r '.outcome // empty' "$rf" 2>/dev/null || true)"
    if [ "$out" = "COMPLETED" ]; then
      rf_base="$(basename "$rf" .json)"
      meta_f="$c_dir/responses/${rf_base}.meta.json"
      jid=""
      inv="main"
      if [ -f "$meta_f" ]; then
        jid="$(jq -r '.job_id // empty' "$meta_f" 2>/dev/null || true)"
        inv="$(jq -r '.invocation // "main"' "$meta_f" 2>/dev/null || true)"
      fi
      [ -z "$jid" ] && jid="$(jq -r '.job_id // empty' "$rf" 2>/dev/null || true)"

      out_stdout="$(find_invocation_stdout "$c_dir" "$inv")"
      dec="$(get_decision_from_log "$out_stdout" "$jid")"

      if [ -z "$dec" ]; then
        echo "- **VIOLATION:** Case \`$cid\` response \`$rf_base\` is COMPLETED but has missing decision in log (expected row5)"
        missing_decision_count=$((missing_decision_count + 1))
        regression_violations=$((regression_violations + 1))
      elif [ "$dec" != "row5" ]; then
        echo "- **VIOLATION:** Case \`$cid\` response \`$rf_base\` is COMPLETED but decision is \`$dec\` (expected row5)"
        regression_violations=$((regression_violations + 1))
      fi
    fi
  done
done

# 2. No case other than H8a/H8b has decision row8 (across all responses and assertions)
for ((i=0; i<TOTAL_RESULTS; i++)); do
  cid="$(jq -r ".results[$i].id" "$MANIFEST")"
  if [ "$cid" != "H8a" ] && [ "$cid" != "H8b" ]; then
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
      inv="main"
      if [ -f "$meta_f" ]; then
        jid="$(jq -r '.job_id // empty' "$meta_f" 2>/dev/null || true)"
        inv="$(jq -r '.invocation // "main"' "$meta_f" 2>/dev/null || true)"
      fi
      [ -z "$jid" ] && jid="$(jq -r '.job_id // empty' "$rf" 2>/dev/null || true)"

      out_stdout="$(find_invocation_stdout "$c_dir" "$inv")"
      dec="$(get_decision_from_log "$out_stdout" "$jid")"
      if [ "$dec" = "row8" ]; then
        echo "- **VIOLATION:** Non-H8 case \`$cid\` response \`$rf_base\` produced decision \`row8\`"
        regression_violations=$((regression_violations + 1))
      fi
    done

    # Check assertions.txt
    if [ -f "$c_dir/assertions.txt" ]; then
      if grep -q ' decision actual=<row8>' "$c_dir/assertions.txt" 2>/dev/null; then
        echo "- **VIOLATION:** Non-H8 case \`$cid\` produced decision \`row8\` in assertion log"
        regression_violations=$((regression_violations + 1))
      fi
    fi
  fi
done

# 3. Non-race cases must not have row3b, row3c, row4b, pre_head_missing, pre_index_head_class_mismatch
non_race_prohibited=(row3b row3c row4b pre_head_missing pre_index_head_class_mismatch)
for ((i=0; i<TOTAL_RESULTS; i++)); do
  cid="$(jq -r ".results[$i].id" "$MANIFEST")"
  is_race=false
  case "$cid" in
    R*|H8b|N2|N3|N4|A1|X05|X06) is_race=true ;;
  esac

  if [ "$is_race" = false ]; then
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
      inv="main"
      if [ -f "$meta_f" ]; then
        jid="$(jq -r '.job_id // empty' "$meta_f" 2>/dev/null || true)"
        inv="$(jq -r '.invocation // "main"' "$meta_f" 2>/dev/null || true)"
      fi
      [ -z "$jid" ] && jid="$(jq -r '.job_id // empty' "$rf" 2>/dev/null || true)"

      out_stdout="$(find_invocation_stdout "$c_dir" "$inv")"
      dec="$(get_decision_from_log "$out_stdout" "$jid")"
      for p in "${non_race_prohibited[@]}"; do
        if [ "$dec" = "$p" ]; then
          echo "- **VIOLATION:** Non-race case \`$cid\` response \`$rf_base\` produced prohibited decision \`$p\`"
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

if [ $regression_violations -eq 0 ] && [ $missing_decision_count -eq 0 ]; then
  echo "All regression checks passed. No unexpected row8 or race decisions observed."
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

  stderr_enoent=0
  h8a_stderr="$(find_invocation_stdout "$EV_DIR/H8a" "main")"
  h8a_stderr="${h8a_stderr%stdout}stderr"
  if [ -f "$h8a_stderr" ] && grep -q "fail to read object data, ret = -2" "$h8a_stderr" 2>/dev/null; then
    stderr_enoent=1
  fi

  main_resp="$EV_DIR/H8a/responses/main.json"
  h8a_out=""
  h8a_err=""
  if [ -f "$main_resp" ]; then
    h8a_out="$(jq -r '.outcome // empty' "$main_resp" 2>/dev/null || true)"
    h8a_err="$(jq -r '.error_code // empty' "$main_resp" 2>/dev/null || true)"
  fi

  h8a_dec=""
  if [ -f "$EV_DIR/H8a/responses/main.meta.json" ]; then
    h8a_jid="$(jq -r '.job_id // empty' "$EV_DIR/H8a/responses/main.meta.json" 2>/dev/null || true)"
    h8a_inv="$(jq -r '.invocation // "main"' "$EV_DIR/H8a/responses/main.meta.json" 2>/dev/null || true)"
    h8a_stdout="$(find_invocation_stdout "$EV_DIR/H8a" "$h8a_inv")"
    h8a_dec="$(get_decision_from_log "$h8a_stdout" "$h8a_jid")"
  fi

  h8a_status="$(jq -r '.results[] | select(.id == "H8a") | .status' "$MANIFEST" 2>/dev/null || echo "NOT_RUN")"

  if [ $stat_enoent -eq 1 ]; then
    if [ "$h8a_status" = "PASS" ] && [ "$h8a_out" = "UNKNOWN" ] && [ "$h8a_dec" = "row8" ] && [ $stderr_enoent -eq 1 ]; then
      eval_h1a="confirmed"
    elif [ "$h8a_out" != "UNKNOWN" ] || [ "$h8a_dec" != "row8" ]; then
      eval_h1a="refuted"
    else
      eval_h1a="inconclusive"
    fi
  else
    eval_h1a="inconclusive"
    note_h1a="Prerequisites not met (tail deletion ENOENT not evidenced)"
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

  if [ "$helper_pub" = "true" ] && [ "$t_new_disjoint" = "true" ] && [ "$gc_purged" = "true" ] && [ "$t_old_count" -gt 0 ]; then
    # H0
    if [ "$m_out" = "UNKNOWN" ] && [ "$m_dec" = "row8" ] && [ "$enoent_seen" = "true" ]; then
      eval_h0="confirmed"
    elif [ "$m_out" = "COMPLETED" ] || [ "$m_out" = "ALREADY_IN_TARGET" ] || [ "$m_dec" = "row5" ]; then
      eval_h0="refuted"
    else
      eval_h0="inconclusive"
    fi

    # H1b
    if [ "$m_out" = "UNKNOWN" ] && [ "$m_dec" = "row8" ] && [ "$r_out" = "COMPLETED" ] && [ "$r_dec" = "row5" ]; then
      eval_h1b="confirmed"
    elif [ "$enoent_seen" = "false" ] && [ "$m_dec" != "row8" ]; then
      eval_h1b="refuted"
    else
      eval_h1b="inconclusive"
    fi
  else
    eval_h0="inconclusive"
    eval_h1b="inconclusive"
    note_h0="Prerequisites not met (helper publication or GC purge not evidenced)"
    note_h1b="Prerequisites not met (helper publication or GC purge not evidenced)"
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
| **H1a** (RADOS ENOENT -> row8 UNKNOWN) | \`$eval_h1a\` | [$ev_h1a]($ev_h1a) | $note_h1a |
| **H0** (Transition prepare caches state) | \`$eval_h0\` | [$ev_h8b]($ev_h8b) | $note_h0 |
| **H1b** (Concurrent GC tail removal yields ENOENT) | \`$eval_h1b\` | [$ev_h8b]($ev_h8b) | $note_h1b |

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
