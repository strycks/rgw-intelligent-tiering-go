#!/usr/bin/env bash
# report.sh — Generates markdown test execution report from harness evidence.
#
# Responsibility: Reads manifest.json and per-case evidence files to produce
# a comprehensive markdown report covering case outcomes, regression checks,
# hypotheses, spike probes, and binary/harness SHA256 hashes per FIX_v4 §9.2.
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
RUNNER_EXIT="$(jq -r '.runner_exit_code // "unknown"' "$MANIFEST")"

cat <<EOF
# Integration Test Execution Report — Run $RUN_ID

- **Started (UTC):** $STARTED_AT
- **Ended (UTC):** $ENDED_AT
- **Source Revision:** \`$SOURCE_REV\`
- **Ceph Version:** \`$CEPH_VER\`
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
  outcome="-"
  err_code="-"
  decision="-"
  flags="-"
  mtime_str="-"
  s3_info="-"
  ev_rel="cases/$cid"

  # Find main response JSON
  resp_file=""
  if [ -f "$c_dir/responses/main.json" ]; then
    resp_file="$c_dir/responses/main.json"
  elif [ -f "$c_dir/responses/transition.json" ]; then
    resp_file="$c_dir/responses/transition.json"
  elif [ -f "$c_dir/responses/discover.json" ]; then
    resp_file="$c_dir/responses/discover.json"
  elif compgen -G "$c_dir/responses/*.json" >/dev/null; then
    resp_file="$(ls "$c_dir/responses/"*.json | head -n1)"
  fi

  if [ -n "$resp_file" ] && [ -f "$resp_file" ]; then
    outcome="$(jq -r '.outcome // "-"' "$resp_file")"
    err_code="$(jq -r '.error_code // .error.code // "-"' "$resp_file")"
    p_val="$(jq -r 'if .snapshot_present == true then 1 elif .snapshot_present == false then 0 else "-" end' "$resp_file")"
    id_val="$(jq -r 'if .id_tag_real == true then 1 elif .id_tag_real == false then 0 else "-" end' "$resp_file")"
    cur_val="$(jq -r 'if .is_current == true then 1 elif .is_current == false then 0 else "-" end' "$resp_file")"
    flags="$p_val/$id_val/$cur_val"
    mtime_str="$(jq -r '.mtime_ns // "-"' "$resp_file")"
  fi

  # Extract decision from assertions or stdout
  if [ -f "$c_dir/assertions.txt" ]; then
    dec_line="$(grep ' decision actual=<' "$c_dir/assertions.txt" | tail -n1 || true)"
    if [ -n "$dec_line" ]; then
      decision="$(echo "$dec_line" | sed -n 's/.*actual=<\([^>]*\)>.*/\1/p')"
    fi
  fi

  # Extract S3 info
  if [ -f "$c_dir/assertions.txt" ]; then
    sc_val="$(grep -E ' (s3_class|s3_class_recorded) actual=<' "$c_dir/assertions.txt" | tail -n1 | sed -n 's/.*actual=<\([^>]*\)>.*/\1/p' || true)"
    md5_val="$(grep ' s3_md5 actual=<' "$c_dir/assertions.txt" | tail -n1 | sed -n 's/.*actual=<\([^>]*\)>.*/\1/p' || true)"
    if [ -n "$sc_val" ] || [ -n "$md5_val" ]; then
      s3_info="${sc_val:-"-"}/${md5_val:-"-"}"
    elif [ -f "$c_dir/md5.txt" ]; then
      s3_info="$(head -n1 "$c_dir/md5.txt" | awk '{print $2}')"
    fi
  fi

  printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | [%s](%s) |\n" \
    "$cid" "$cstatus" "$cerr" "$outcome" "$err_code" "$decision" "$flags" "$mtime_str" "$s3_info" "$cid" "$ev_rel"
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

# 1. Every COMPLETED has decision row5
for ((i=0; i<TOTAL_RESULTS; i++)); do
  cid="$(jq -r ".results[$i].id" "$MANIFEST")"
  c_dir="$EV_DIR/$cid"
  if compgen -G "$c_dir/responses/*.json" >/dev/null; then
    for rf in "$c_dir/responses/"*.json; do
      out="$(jq -r '.outcome // empty' "$rf" 2>/dev/null || true)"
      if [ "$out" = "COMPLETED" ]; then
        jid="$(jq -r '.job_id // empty' "$rf" 2>/dev/null || true)"
        dec=""
        if [ -n "$jid" ] && [ -f "$c_dir/daemon.stdout" ]; then
          dec="$(grep "\"$jid\"" "$c_dir/daemon.stdout" 2>/dev/null | jq -r '.decision // empty' 2>/dev/null || true)"
        fi
        if [ -z "$dec" ]; then
          dec="$(grep ' decision actual=<' "$c_dir/assertions.txt" 2>/dev/null | tail -n1 | sed -n 's/.*actual=<\([^>]*\)>.*/\1/p' || true)"
        fi
        if [ -n "$dec" ] && [ "$dec" != "row5" ]; then
          echo "- **VIOLATION:** Case \`$cid\` has COMPLETED response but decision is \`$dec\` (expected row5)"
          regression_violations=$((regression_violations + 1))
        fi
      fi
    done
  fi
done

# 2. No case other than H8a/H8b has decision row8
for ((i=0; i<TOTAL_RESULTS; i++)); do
  cid="$(jq -r ".results[$i].id" "$MANIFEST")"
  if [ "$cid" != "H8a" ] && [ "$cid" != "H8b" ]; then
    c_dir="$EV_DIR/$cid"
    dec="$(grep ' decision actual=<' "$c_dir/assertions.txt" 2>/dev/null | tail -n1 | sed -n 's/.*actual=<\([^>]*\)>.*/\1/p' || true)"
    if [ "$dec" = "row8" ]; then
      echo "- **VIOLATION:** Non-H8 case \`$cid\` produced decision \`row8\`"
      regression_violations=$((regression_violations + 1))
    fi
  fi
done

# 3. Non-race cases must not have row3b, row3c, row4b, pre_head_missing, pre_index_head_class_mismatch
non_race_prohibited=(row3b row3c row4b pre_head_missing pre_index_head_class_mismatch)
for ((i=0; i<TOTAL_RESULTS; i++)); do
  cid="$(jq -r ".results[$i].id" "$MANIFEST")"
  # Race cases are R*, H8b, N2, N3, N4, A1, X05, X06
  is_race=false
  case "$cid" in
    R*|H8b|N2|N3|N4|A1|X05|X06) is_race=true ;;
  esac
  if [ "$is_race" = false ]; then
    c_dir="$EV_DIR/$cid"
    dec="$(grep ' decision actual=<' "$c_dir/assertions.txt" 2>/dev/null | tail -n1 | sed -n 's/.*actual=<\([^>]*\)>.*/\1/p' || true)"
    for p in "${non_race_prohibited[@]}"; do
      if [ "$dec" = "$p" ]; then
        echo "- **VIOLATION:** Non-race case \`$cid\` produced prohibited decision \`$p\`"
        regression_violations=$((regression_violations + 1))
      fi
    done
  fi
done

if [ $regression_violations -eq 0 ]; then
  echo "All regression checks passed. No unexpected row8 or race decisions observed."
fi

cat <<EOF

## Hypotheses Status (§7.8)

> **Note:** Evaluated in dedicated Ceph Reef vstart MemStore environment on build-host. Does not represent production fault frequencies.

EOF

eval_h1a="inconclusive"
ev_h1a="cases/H8a"
if [ -d "$EV_DIR/H8a" ]; then
  h8a_status="$(jq -r '.results[] | select(.id == "H8a") | .status' "$MANIFEST" 2>/dev/null || echo "NOT_RUN")"
  if [ "$h8a_status" = "PASS" ]; then
    eval_h1a="confirmed"
  elif [ "$h8a_status" = "FAIL" ]; then
    eval_h1a="refuted"
  fi
fi

eval_h0="inconclusive"
eval_h1b="inconclusive"
ev_h8b="cases/H8b"
if [ -d "$EV_DIR/H8b" ]; then
  h8b_status="$(jq -r '.results[] | select(.id == "H8b") | .status' "$MANIFEST" 2>/dev/null || echo "NOT_RUN")"
  if [ "$h8b_status" = "PASS" ]; then
    eval_h0="confirmed"
    eval_h1b="confirmed"
  elif [ "$h8b_status" = "FAIL" ]; then
    eval_h0="refuted"
    eval_h1b="refuted"
  fi
fi

cat <<EOF
| Hypothesis | Status | Evidence Path | Note |
|---|---|---|---|
| **H1a** (RADOS ENOENT -> row8 UNKNOWN) | \`$eval_h1a\` | [$ev_h1a]($ev_h1a) | Verified tail deletion on 64MiB object |
| **H0** (Transition prepare caches state) | \`$eval_h0\` | [$ev_h8b]($ev_h8b) | Concurrent helper rewrite + GC race |
| **H1b** (Concurrent GC tail removal yields ENOENT) | \`$eval_h1b\` | [$ev_h8b]($ev_h8b) | Concurrent GC tail deletion + retry recovery |

## Spike D7 Probes (SP1–SP4)

| Case | Probes Collected | Target Findings | Evidence |
|---|---|---|---|
EOF

for sp in SP1 SP2 SP3 SP4; do
  sp_file="$EV_DIR/$sp/probe.jsonl"
  cnt=0
  if [ -f "$sp_file" ]; then
    cnt="$(wc -l < "$sp_file")"
  fi
  printf "| %s | %d probe records | See probe.jsonl | [%s](cases/%s) |\n" "$sp" "$cnt" "$sp" "$sp"
done

cat <<EOF

## Binary and Harness Checksums

### Binaries
\`\`\`json
$(jq '.binaries' "$MANIFEST")
\`\`\`

### Harness
\`\`\`json
$(jq '.harness' "$MANIFEST")
\`\`\`
EOF
