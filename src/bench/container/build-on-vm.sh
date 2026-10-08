#!/usr/bin/env bash
set -euo pipefail

BASELINE="79058fd"
REMOTE_HOST="build-host"
REMOTE_ROOT="/scratch/bench"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --baseline)
      BASELINE="$2"
      shift 2
      ;;
    --host)
      REMOTE_HOST="$2"
      shift 2
      ;;
    --remote-root)
      REMOTE_ROOT="$2"
      shift 2
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 2
      ;;
  esac
done

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd "${SCRIPT_DIR}/../../.." && pwd)

# 1. Check §5.1 (components clean, component_diff empty)
STATUS_COMPONENTS=$(git -C "$REPO_ROOT" status --porcelain -- src/agent src/ingress src/transition)
if [[ -n "$STATUS_COMPONENTS" ]]; then
  echo "ERROR: Uncommitted changes found in baseline components:" >&2
  echo "$STATUS_COMPONENTS" >&2
  exit 1
fi

REVISION=$(git -C "$REPO_ROOT" rev-parse HEAD)
COMPONENT_DIFF=$(git -C "$REPO_ROOT" diff --stat "$BASELINE" "$REVISION" -- src/agent src/ingress src/transition)
if [[ -n "$COMPONENT_DIFF" ]]; then
  echo "ERROR: Component diff against baseline $BASELINE is not empty:" >&2
  echo "$COMPONENT_DIFF" >&2
  exit 1
fi

BENCH_STATUS=$(git -C "$REPO_ROOT" status --porcelain -- src/bench)
BENCH_UNCOMMITTED=false
if [[ -n "$BENCH_STATUS" ]]; then
  BENCH_UNCOMMITTED=true
fi

TAG="${REVISION:0:7}"
REMOTE_SRC="${REMOTE_ROOT}/src/${TAG}"
REMOTE_OUT="${REMOTE_ROOT}/out/${TAG}"

echo "Syncing source trees to ${REMOTE_HOST}:${REMOTE_SRC}..."
ssh "$REMOTE_HOST" "mkdir -p '${REMOTE_SRC}/src'"

rsync -a --delete \
  --exclude '.git' \
  --exclude 'build*/' \
  --exclude '__pycache__' \
  "${REPO_ROOT}/src/agent" \
  "${REPO_ROOT}/src/ingress" \
  "${REPO_ROOT}/src/transition" \
  "${REPO_ROOT}/src/bench" \
  "${REMOTE_HOST}:${REMOTE_SRC}/src/"

echo "Running build-images.sh on ${REMOTE_HOST}..."
ssh "$REMOTE_HOST" "if [[ '${REMOTE_OUT}' == '${REMOTE_ROOT}'/* ]]; then rm -rf '${REMOTE_OUT}'; fi"
ssh "$REMOTE_HOST" "bash -euo pipefail '${REMOTE_SRC}/src/bench/container/build-images.sh' \
  --src '${REMOTE_SRC}' \
  --revision '${REVISION}' \
  --tag '${TAG}' \
  --baseline '${BASELINE}' \
  --component-diff-empty \
  --bench-uncommitted '${BENCH_UNCOMMITTED}' \
  --out '${REMOTE_OUT}'"

echo "Build complete. Artifacts located at: ${REMOTE_HOST}:${REMOTE_OUT}"
