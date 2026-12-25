#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Synchronize agent source files into algo agentsnap directory
# Spec reference: docs/PLANS/algo/PLAN_v1.md §5.2
# Key Invariant: Exact byte-identical copies of agent snapshot files with deterministic SNAPSHOT.json
# Boundary: Internal sync script for development and drift verification

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ALGO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# Find repo root by locating src/agent/go.mod
ROOT_DIR="$ALGO_DIR"
while [[ "$ROOT_DIR" != "/" ]]; do
    if [[ -f "$ROOT_DIR/src/agent/go.mod" ]]; then
        break
    fi
    ROOT_DIR="$(dirname "$ROOT_DIR")"
done

if [[ ! -f "$ROOT_DIR/src/agent/go.mod" ]]; then
    echo "Error: Could not locate repo root containing src/agent/go.mod" >&2
    exit 1
fi

AGENT_COMMIT="$(git -C "$ROOT_DIR" rev-parse HEAD)"

SNAP_DIR="$ALGO_DIR/internal/agentsnap"
mkdir -p "$SNAP_DIR/ewma" "$SNAP_DIR/policy"

FILES=(
    "src/agent/internal/ewma/ewma.go:internal/agentsnap/ewma/ewma.go"
    "src/agent/internal/ewma/ewma_test.go:internal/agentsnap/ewma/ewma_test.go"
    "src/agent/internal/policy/policy.go:internal/agentsnap/policy/policy.go"
    "src/agent/internal/policy/policy_test.go:internal/agentsnap/policy/policy_test.go"
)

ENTRIES=()

for item in "${FILES[@]}"; do
    SRC_REL="${item%%:*}"
    DST_REL="${item##*:}"
    SRC_PATH="$ROOT_DIR/$SRC_REL"
    DST_PATH="$ALGO_DIR/$DST_REL"

    if [[ ! -f "$SRC_PATH" ]]; then
        echo "Error: Source file does not exist: $SRC_PATH" >&2
        exit 1
    fi

    if [[ -f "$DST_PATH" ]]; then
        if ! cmp -s "$SRC_PATH" "$DST_PATH"; then
            echo "Diff detected for $DST_REL:"
            diff -u "$DST_PATH" "$SRC_PATH" || true
        fi
    fi

    cp "$SRC_PATH" "$DST_PATH"
    SHA="$(sha256sum "$DST_PATH" | awk '{print $1}')"

    ENTRIES+=("    {\"src\": \"$SRC_REL\", \"dst\": \"$DST_REL\", \"sha256\": \"$SHA\"}")
done

JSON_PATH="$SNAP_DIR/SNAPSHOT.json"
{
  echo "{"
  echo '  "schema": "rgw-tiering-algo/agentsnap/v1",'
  echo "  \"agent_commit\": \"$AGENT_COMMIT\","
  echo '  "files": ['
  for i in "${!ENTRIES[@]}"; do
    if [[ $i -eq $((${#ENTRIES[@]} - 1)) ]]; then
      echo "${ENTRIES[$i]}"
    else
      echo "${ENTRIES[$i]},"
    fi
  done
  echo '  ]'
  echo "}"
} > "$JSON_PATH"

echo "Synchronized SNAPSHOT.json successfully at $AGENT_COMMIT"
