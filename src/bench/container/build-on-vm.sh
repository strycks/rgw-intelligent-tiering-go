#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
set -euo pipefail

BASELINE="79058fd"
REMOTE_HOST="build-host"
REMOTE_ROOT="/scratch/bench"
RGW_MODULE_PATH=""
RGW_SOCKET_PATH=""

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
    --rgw-module-path)
      RGW_MODULE_PATH="$2"
      shift 2
      ;;
    --rgw-socket-path)
      RGW_SOCKET_PATH="$2"
      shift 2
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 2
      ;;
  esac
done

# Validate --remote-root is absolute
if [[ "$REMOTE_ROOT" != /* ]]; then
  echo "ERROR: --remote-root must be an absolute path: $REMOTE_ROOT" >&2
  exit 2
fi

# Canonical check on remote host via realpath -m
CANONICAL_ROOT=$(ssh "$REMOTE_HOST" "realpath -m '$REMOTE_ROOT'")
if [[ "$CANONICAL_ROOT" != "/scratch/bench" && "$CANONICAL_ROOT" != "/scratch/bench/"* && "$CANONICAL_ROOT" != "/scratch/bench-lifecycle" && "$CANONICAL_ROOT" != "/scratch/bench-lifecycle/"* ]]; then
  echo "ERROR: Canonical remote root must be /scratch/bench, /scratch/bench-lifecycle or under them, got: $CANONICAL_ROOT" >&2
  exit 2
fi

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

# Check if REMOTE_OUT exists and is non-empty (refuse to overwrite)
OUT_EXISTS=$(ssh "$REMOTE_HOST" "if [ -d '${REMOTE_OUT}' ] && [ -n \"\$(ls -A '${REMOTE_OUT}' 2>/dev/null)\" ]; then echo 'nonempty'; fi")
if [[ "$OUT_EXISTS" == "nonempty" ]]; then
  echo "ERROR: Output directory on remote host exists and is not empty: ${REMOTE_OUT}" >&2
  exit 1
fi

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

EXTRA_ARGS=""
if [[ -n "$RGW_MODULE_PATH" ]]; then
  EXTRA_ARGS="${EXTRA_ARGS} --rgw-module-path '${RGW_MODULE_PATH}'"
fi
if [[ -n "$RGW_SOCKET_PATH" ]]; then
  EXTRA_ARGS="${EXTRA_ARGS} --rgw-socket-path '${RGW_SOCKET_PATH}'"
fi

echo "Running build-images.sh on ${REMOTE_HOST}..."
ssh "$REMOTE_HOST" "bash -euo pipefail '${REMOTE_SRC}/src/bench/container/build-images.sh' \
  --src '${REMOTE_SRC}' \
  --revision '${REVISION}' \
  --tag '${TAG}' \
  --baseline '${BASELINE}' \
  --component-diff-empty \
  --bench-uncommitted '${BENCH_UNCOMMITTED}' \
  --out '${REMOTE_OUT}' \
  ${EXTRA_ARGS}"

echo "Build complete. Artifacts located at: ${REMOTE_HOST}:${REMOTE_OUT}"
