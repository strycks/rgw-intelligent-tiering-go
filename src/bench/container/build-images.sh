#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
set -euo pipefail

SRC_DIR=""
REVISION=""
OUT_DIR=""
CEPH_BUILD="/work/rgw-tier-helper/ceph-build"
CEPH_SOURCE="/work/rgw-tier-helper/source/ceph-v18.2.5"
SKIP_SENDER=false
TAG=""
BASELINE="79058fd"
COMPONENT_DIFF_EMPTY=true
BENCH_UNCOMMITTED=false
RGW_SOCKET_PATH="/run/rgw-tiering-ingress/access.sock"
RGW_MODULE_PATH="/opt/rgw-tiering/sender/rgw_tiering_sender.so"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --src)
      SRC_DIR="$2"
      shift 2
      ;;
    --revision)
      REVISION="$2"
      shift 2
      ;;
    --out)
      OUT_DIR="$2"
      shift 2
      ;;
    --ceph-build)
      CEPH_BUILD="$2"
      shift 2
      ;;
    --ceph-source)
      CEPH_SOURCE="$2"
      shift 2
      ;;
    --skip-sender)
      SKIP_SENDER=true
      shift 1
      ;;
    --tag)
      TAG="$2"
      shift 2
      ;;
    --baseline)
      BASELINE="$2"
      shift 2
      ;;
    --component-diff-empty)
      COMPONENT_DIFF_EMPTY=true
      shift 1
      ;;
    --bench-uncommitted)
      BENCH_UNCOMMITTED="$2"
      shift 2
      ;;
    --rgw-socket-path)
      RGW_SOCKET_PATH="$2"
      shift 2
      ;;
    --rgw-module-path)
      RGW_MODULE_PATH="$2"
      shift 2
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "$SRC_DIR" || -z "$REVISION" || -z "$OUT_DIR" ]]; then
  echo "Usage: $0 --src <dir> --revision <40 hex> --out <dir> [options]" >&2
  exit 2
fi

if [[ ! "$REVISION" =~ ^[0-9a-fA-F]{40}$ ]]; then
  echo "Error: --revision must be a 40-character hex string: $REVISION" >&2
  exit 2
fi

nl=$'\n'
cr=$'\r'
validate_path() {
  local name="$1"
  local val="$2"
  if [[ -n "$val" ]]; then
    if [[ "$val" != /* || "$val" == *'"'* || "$val" == *'\'* || "$val" == *"$nl"* || "$val" == *"$cr"* ]]; then
      echo "Error: $name must be an absolute path and must not contain quotes, backslashes, or newlines: $val" >&2
      exit 2
    fi
  fi
}
validate_path "--rgw-module-path" "$RGW_MODULE_PATH"
validate_path "--rgw-socket-path" "$RGW_SOCKET_PATH"

# 1. Check --out before any build or tool dependencies
if [[ -d "$OUT_DIR" ]]; then
  if [[ -n "$(ls -A "$OUT_DIR")" ]]; then
    echo "Output directory $OUT_DIR exists and is not empty" >&2
    exit 1
  fi
else
  mkdir -p "$OUT_DIR"
fi

if [[ -z "$TAG" ]]; then
  TAG="${REVISION:0:7}"
fi

SRC_DIR=$(cd "$SRC_DIR" && pwd)
OUT_DIR=$(cd "$OUT_DIR" && pwd)
CEPH_BUILD=$(cd "$CEPH_BUILD" && pwd)
CEPH_SOURCE=$(cd "$CEPH_SOURCE" && pwd)

CTX_DIR="${OUT_DIR}/ctx"
IMAGES_DIR="${OUT_DIR}/images"
SENDER_DIR="${OUT_DIR}/sender"
BIN_DIR="${OUT_DIR}/bin"
LOGS_DIR="${OUT_DIR}/logs"
mkdir -p "$CTX_DIR" "$IMAGES_DIR" "$BIN_DIR" "$LOGS_DIR"

PROVENANCE_FILE="${OUT_DIR}/provenance.json"
PROVENANCE_TMP="${OUT_DIR}/provenance.json.tmp"
rm -f "$PROVENANCE_FILE" "$PROVENANCE_TMP"

cleanup_provenance_tmp() {
  rm -f "$PROVENANCE_TMP"
}
trap cleanup_provenance_tmp EXIT

# Track file hashes and sizes before/after strip
declare -A SIZE_BEFORE
declare -A SHA_BEFORE
declare -A SIZE_AFTER
declare -A SHA_AFTER

record_before() {
  local id="$1"
  local f="$2"
  SIZE_BEFORE["$id"]=$(stat -c%s "$f")
  SHA_BEFORE["$id"]=$(sha256sum "$f" | awk '{print $1}')
}

record_after() {
  local id="$1"
  local f="$2"
  SIZE_AFTER["$id"]=$(stat -c%s "$f")
  SHA_AFTER["$id"]=$(sha256sum "$f" | awk '{print $1}')
}

# 2. Build rgw-tiering-bench binary
echo "Building rgw-tiering-bench..."
BENCH_BIN="${BIN_DIR}/rgw-tiering-bench"
(
  cd "${SRC_DIR}/src/bench"
  CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' -buildvcs=false -o "$BENCH_BIN" .
)
strip --strip-unneeded "$BENCH_BIN" 2>/dev/null || true
BENCH_BIN_SIZE=$(stat -c%s "$BENCH_BIN")
BENCH_BIN_SHA=$(sha256sum "$BENCH_BIN" | awk '{print $1}')

# Run binary without args: exit code must be 2, save stderr to logs/bench-usage.txt
set +e
"$BENCH_BIN" >/dev/null 2>"${LOGS_DIR}/bench-usage.txt"
BENCH_EXIT_CODE=$?
set -e
if [[ $BENCH_EXIT_CODE -ne 2 ]]; then
  echo "Expected exit code 2 from rgw-tiering-bench without args, got $BENCH_EXIT_CODE" >&2
  exit 1
fi

# 3. Build agent and ingress binaries
export CGO_CFLAGS="-I${CEPH_SOURCE}/src/include"
export CGO_LDFLAGS="-L${CEPH_BUILD}/lib"

AGENT_CTX="${CTX_DIR}/agent"
mkdir -p "${AGENT_CTX}/artifact"
cp "${SRC_DIR}/src/bench/container/agent/Dockerfile" "${AGENT_CTX}/Dockerfile"

echo "Building rgw-tiering-agent..."
(
  cd "${SRC_DIR}/src/agent"
  go build -tags librados -trimpath -ldflags '-s -w' -buildvcs=false \
    -o "${AGENT_CTX}/artifact/rgw-tiering-agent" ./cmd/rgw-tiering-agent
)

INGRESS_CTX="${CTX_DIR}/ingress"
mkdir -p "${INGRESS_CTX}/artifact"
cp "${SRC_DIR}/src/bench/container/ingress/Dockerfile" "${INGRESS_CTX}/Dockerfile"

echo "Building rgw-tiering-ingress..."
(
  cd "${SRC_DIR}/src/ingress/service"
  go build -tags librados -trimpath -ldflags '-s -w' -buildvcs=false \
    -o "${INGRESS_CTX}/artifact/rgw-tiering-ingress" ./cmd/rgw-tiering-ingress
)

# 4. Build transitiond via Ninja with logging
echo "Building rgw-tier-transitiond via ninja..."
ninja -C "$CEPH_BUILD" rgw-tier-transitiond 2>&1 | tee "${LOGS_DIR}/ninja-transitiond.log"

TRANS_DAEMON=""
if [[ -f "${CEPH_BUILD}/rgw-tier-transitiond/rgw-tier-transitiond" ]]; then
  TRANS_DAEMON="${CEPH_BUILD}/rgw-tier-transitiond/rgw-tier-transitiond"
elif [[ -f "${CEPH_BUILD}/bin/rgw-tier-transitiond" ]]; then
  TRANS_DAEMON="${CEPH_BUILD}/bin/rgw-tier-transitiond"
else
  echo "Cannot find rgw-tier-transitiond in $CEPH_BUILD" >&2
  exit 1
fi

if grep -aq 'RGW_TIER_TRANSITIOND_TEST_HOOKS_BUILD' -- "$TRANS_DAEMON"; then
  echo "Refusing to package transitiond with test hooks build" >&2
  exit 1
fi

TRANS_CTX="${CTX_DIR}/transitiond"
mkdir -p "${TRANS_CTX}/artifact"
cp "${SRC_DIR}/src/transition/container/Dockerfile" "${TRANS_CTX}/Dockerfile"
install -m 0755 "$TRANS_DAEMON" "${TRANS_CTX}/artifact/rgw-tier-transitiond"

# Shared libraries
LIBRADOS_ORIG="${CEPH_BUILD}/lib/librados.so.2"
LIBCOMMON_ORIG="${CEPH_BUILD}/lib/libceph-common.so.2"
LIBRADOS_REAL=$(readlink -f "$LIBRADOS_ORIG")
LIBCOMMON_REAL=$(readlink -f "$LIBCOMMON_ORIG")

for comp_ctx in "$AGENT_CTX" "$INGRESS_CTX" "$TRANS_CTX"; do
  install -m 0755 -T "$LIBRADOS_REAL" "${comp_ctx}/artifact/librados.so.2"
  install -m 0755 -T "$LIBCOMMON_REAL" "${comp_ctx}/artifact/libceph-common.so.2"
done

# Record before strip
record_before "agent_binary" "${AGENT_CTX}/artifact/rgw-tiering-agent"
record_before "ingress_binary" "${INGRESS_CTX}/artifact/rgw-tiering-ingress"
record_before "transitiond_binary" "${TRANS_CTX}/artifact/rgw-tier-transitiond"
record_before "librados" "${AGENT_CTX}/artifact/librados.so.2"
record_before "libceph_common" "${AGENT_CTX}/artifact/libceph-common.so.2"

# Strip all packaging copies
for comp_ctx in "$AGENT_CTX" "$INGRESS_CTX" "$TRANS_CTX"; do
  strip --strip-unneeded "${comp_ctx}/artifact"/*
done

# Record after strip
record_after "agent_binary" "${AGENT_CTX}/artifact/rgw-tiering-agent"
record_after "ingress_binary" "${INGRESS_CTX}/artifact/rgw-tiering-ingress"
record_after "transitiond_binary" "${TRANS_CTX}/artifact/rgw-tier-transitiond"
record_after "librados" "${AGENT_CTX}/artifact/librados.so.2"
record_after "libceph_common" "${AGENT_CTX}/artifact/libceph-common.so.2"

# 5. Build docker images
echo "Building Docker images with tag ${TAG}..."
docker build \
  --build-arg REVISION="$REVISION" \
  --label "org.opencontainers.image.revision=${REVISION}" \
  -t "rgw-tiering-agent:${TAG}" \
  "${AGENT_CTX}"

docker build \
  --build-arg REVISION="$REVISION" \
  --label "org.opencontainers.image.revision=${REVISION}" \
  -t "rgw-tiering-ingress:${TAG}" \
  "${INGRESS_CTX}"

docker build \
  --build-arg REVISION="$REVISION" \
  --label "org.opencontainers.image.revision=${REVISION}" \
  -t "rgw-tiering-transitiond:${TAG}" \
  "${TRANS_CTX}"

# 6. Verify ldd in images
echo "Verifying ldd inside container images..."
docker run --rm --entrypoint ldd "rgw-tiering-agent:${TAG}" /opt/rgw-tiering/bin/rgw-tiering-agent > "${IMAGES_DIR}/agent.ldd.txt"
docker run --rm --entrypoint ldd "rgw-tiering-ingress:${TAG}" /opt/rgw-tiering/bin/rgw-tiering-ingress > "${IMAGES_DIR}/ingress.ldd.txt"
docker run --rm --entrypoint ldd "rgw-tiering-transitiond:${TAG}" /opt/rgw-tier-transitiond/bin/rgw-tier-transitiond > "${IMAGES_DIR}/transitiond.ldd.txt"

for f in "${IMAGES_DIR}"/*.ldd.txt; do
  if grep -qi 'not found' "$f"; then
    echo "ERROR: Missing shared library detected in $f" >&2
    cat "$f" >&2
    exit 1
  fi
done

# 7. docker save -> images/<image>-<tag>.tar.gz
declare -A IMAGE_IDS
declare -A IMAGE_SIZES
declare -A TAR_SHAS
declare -A TAR_SIZES

for comp in "agent" "ingress" "transitiond"; do
  img="rgw-tiering-${comp}:${TAG}"
  tar_file="${IMAGES_DIR}/rgw-tiering-${comp}-${TAG}.tar.gz"
  echo "Saving ${img} -> ${tar_file}..."
  docker save "$img" | gzip > "$tar_file"

  IMAGE_IDS["$comp"]=$(docker inspect --format='{{.Id}}' "$img")
  IMAGE_SIZES["$comp"]=$(docker inspect --format='{{.Size}}' "$img")
  TAR_SHAS["$comp"]=$(sha256sum "$tar_file" | awk '{print $1}')
  TAR_SIZES["$comp"]=$(stat -c%s "$tar_file")
done

# 8. Sender build
SENDER_SHA=""
SENDER_SIZE=0
if [[ "$SKIP_SENDER" != "true" ]]; then
  echo "Building Lua sender..."
  "${SRC_DIR}/src/bench/container/build-sender.sh" \
    --src "$SRC_DIR" \
    --out "$SENDER_DIR" \
    --rgw-socket-path "$RGW_SOCKET_PATH" \
    --rgw-module-path "$RGW_MODULE_PATH"
  if [[ -f "${SENDER_DIR}/rgw_tiering_sender.so" ]]; then
    SENDER_SHA=$(sha256sum "${SENDER_DIR}/rgw_tiering_sender.so" | awk '{print $1}')
    SENDER_SIZE=$(stat -c%s "${SENDER_DIR}/rgw_tiering_sender.so")
  fi
fi

# 9. Compute and write SHA256SUMS before publishing provenance
echo "Generating SHA256SUMS..."
CHECKSUM_DIRS=("images" "bin")
if [[ "$SKIP_SENDER" != "true" ]]; then
  CHECKSUM_DIRS+=("sender")
fi

for d in "${CHECKSUM_DIRS[@]}"; do
  if [[ ! -d "${OUT_DIR}/${d}" ]]; then
    echo "ERROR: required output directory missing for checksum: ${OUT_DIR}/${d}" >&2
    exit 1
  fi
done

(
  cd "$OUT_DIR"
  find "${CHECKSUM_DIRS[@]}" -type f ! -name "*.ldd.txt" -exec sha256sum {} + | sort > SHA256SUMS
)

# 10. Generate provenance.json atomically
export PROV_REVISION="$REVISION"
export PROV_TAG="$TAG"
export PROV_BASELINE="$BASELINE"
export PROV_COMPONENT_DIFF_EMPTY="$COMPONENT_DIFF_EMPTY"
export PROV_BENCH_UNCOMMITTED="$BENCH_UNCOMMITTED"
export PROV_GO_VER="$(go version)"
export PROV_DOCKER_VER="$(docker --version)"
export PROV_CEPH_BUILD="$CEPH_BUILD"

export PROV_AGENT_SIZE_BEFORE="${SIZE_BEFORE[agent_binary]}"
export PROV_AGENT_SHA_BEFORE="${SHA_BEFORE[agent_binary]}"
export PROV_AGENT_SIZE_AFTER="${SIZE_AFTER[agent_binary]}"
export PROV_AGENT_SHA_AFTER="${SHA_AFTER[agent_binary]}"

export PROV_INGRESS_SIZE_BEFORE="${SIZE_BEFORE[ingress_binary]}"
export PROV_INGRESS_SHA_BEFORE="${SHA_BEFORE[ingress_binary]}"
export PROV_INGRESS_SIZE_AFTER="${SIZE_AFTER[ingress_binary]}"
export PROV_INGRESS_SHA_AFTER="${SHA_AFTER[ingress_binary]}"

export PROV_TRANS_SIZE_BEFORE="${SIZE_BEFORE[transitiond_binary]}"
export PROV_TRANS_SHA_BEFORE="${SHA_BEFORE[transitiond_binary]}"
export PROV_TRANS_SIZE_AFTER="${SIZE_AFTER[transitiond_binary]}"
export PROV_TRANS_SHA_AFTER="${SHA_AFTER[transitiond_binary]}"

export PROV_LIBRADOS_SIZE_BEFORE="${SIZE_BEFORE[librados]}"
export PROV_LIBRADOS_SHA_BEFORE="${SHA_BEFORE[librados]}"
export PROV_LIBRADOS_SIZE_AFTER="${SIZE_AFTER[librados]}"
export PROV_LIBRADOS_SHA_AFTER="${SHA_AFTER[librados]}"

export PROV_LIBCOMMON_SIZE_BEFORE="${SIZE_BEFORE[libceph_common]}"
export PROV_LIBCOMMON_SHA_BEFORE="${SHA_BEFORE[libceph_common]}"
export PROV_LIBCOMMON_SIZE_AFTER="${SIZE_AFTER[libceph_common]}"
export PROV_LIBCOMMON_SHA_AFTER="${SHA_AFTER[libceph_common]}"

export PROV_BENCH_SIZE="$BENCH_BIN_SIZE"
export PROV_BENCH_SHA="$BENCH_BIN_SHA"

export PROV_AGENT_IMG_ID="${IMAGE_IDS[agent]}"
export PROV_AGENT_IMG_SIZE="${IMAGE_SIZES[agent]}"
export PROV_AGENT_TAR_SHA="${TAR_SHAS[agent]}"
export PROV_AGENT_TAR_SIZE="${TAR_SIZES[agent]}"

export PROV_INGRESS_IMG_ID="${IMAGE_IDS[ingress]}"
export PROV_INGRESS_IMG_SIZE="${IMAGE_SIZES[ingress]}"
export PROV_INGRESS_TAR_SHA="${TAR_SHAS[ingress]}"
export PROV_INGRESS_TAR_SIZE="${TAR_SIZES[ingress]}"

export PROV_TRANS_IMG_ID="${IMAGE_IDS[transitiond]}"
export PROV_TRANS_IMG_SIZE="${IMAGE_SIZES[transitiond]}"
export PROV_TRANS_TAR_SHA="${TAR_SHAS[transitiond]}"
export PROV_TRANS_TAR_SIZE="${TAR_SIZES[transitiond]}"

export PROV_SENDER_SHA="$SENDER_SHA"
export PROV_SENDER_SIZE="$SENDER_SIZE"
export PROV_STRIP_FILE="${SENDER_DIR}/strip.json"
export PROV_SKIP_SENDER="$SKIP_SENDER"

python3 - <<'EOF' > "$PROVENANCE_TMP"
import os
import sys
import json

skip_sender = os.environ.get("PROV_SKIP_SENDER", "false").lower() == "true"
if skip_sender:
    sender_obj = None
else:
    strip_file = os.environ.get("PROV_STRIP_FILE", "")
    with open(strip_file, "r", encoding="utf-8") as f:
        strip_data = json.load(f)
    if not isinstance(strip_data, dict):
        sys.exit(1)
    for k in ("size_before", "sha256_before", "size_after", "sha256_after"):
        if k not in strip_data:
            sys.exit(1)
    sender_obj = {
        "sha256": os.environ["PROV_SENDER_SHA"],
        "size": int(os.environ["PROV_SENDER_SIZE"]),
        "strip": strip_data
    }

provenance = {
    "revision": os.environ["PROV_REVISION"],
    "tag": os.environ["PROV_TAG"],
    "baseline": os.environ["PROV_BASELINE"],
    "component_diff_empty": os.environ["PROV_COMPONENT_DIFF_EMPTY"].lower() == "true",
    "bench_tree_uncommitted": os.environ["PROV_BENCH_UNCOMMITTED"].lower() == "true",
    "go_version": os.environ["PROV_GO_VER"],
    "docker_version": os.environ["PROV_DOCKER_VER"],
    "ceph_build_path": os.environ["PROV_CEPH_BUILD"],
    "sender_skipped": skip_sender,
    "artifacts": {
        "rgw-tiering-agent": {
            "size_before": int(os.environ["PROV_AGENT_SIZE_BEFORE"]),
            "sha256_before": os.environ["PROV_AGENT_SHA_BEFORE"],
            "size_after": int(os.environ["PROV_AGENT_SIZE_AFTER"]),
            "sha256_after": os.environ["PROV_AGENT_SHA_AFTER"]
        },
        "rgw-tiering-ingress": {
            "size_before": int(os.environ["PROV_INGRESS_SIZE_BEFORE"]),
            "sha256_before": os.environ["PROV_INGRESS_SHA_BEFORE"],
            "size_after": int(os.environ["PROV_INGRESS_SIZE_AFTER"]),
            "sha256_after": os.environ["PROV_INGRESS_SHA_AFTER"]
        },
        "rgw-tier-transitiond": {
            "size_before": int(os.environ["PROV_TRANS_SIZE_BEFORE"]),
            "sha256_before": os.environ["PROV_TRANS_SHA_BEFORE"],
            "size_after": int(os.environ["PROV_TRANS_SIZE_AFTER"]),
            "sha256_after": os.environ["PROV_TRANS_SHA_AFTER"]
        },
        "librados.so.2": {
            "size_before": int(os.environ["PROV_LIBRADOS_SIZE_BEFORE"]),
            "sha256_before": os.environ["PROV_LIBRADOS_SHA_BEFORE"],
            "size_after": int(os.environ["PROV_LIBRADOS_SIZE_AFTER"]),
            "sha256_after": os.environ["PROV_LIBRADOS_SHA_AFTER"]
        },
        "libceph-common.so.2": {
            "size_before": int(os.environ["PROV_LIBCOMMON_SIZE_BEFORE"]),
            "sha256_before": os.environ["PROV_LIBCOMMON_SHA_BEFORE"],
            "size_after": int(os.environ["PROV_LIBCOMMON_SIZE_AFTER"]),
            "sha256_after": os.environ["PROV_LIBCOMMON_SHA_AFTER"]
        }
    },
    "bench_binary": {
        "size": int(os.environ["PROV_BENCH_SIZE"]),
        "sha256": os.environ["PROV_BENCH_SHA"]
    },
    "images": {
        "agent": {
            "image_id": os.environ["PROV_AGENT_IMG_ID"],
            "image_size": int(os.environ["PROV_AGENT_IMG_SIZE"]),
            "tar_sha256": os.environ["PROV_AGENT_TAR_SHA"],
            "tar_size": int(os.environ["PROV_AGENT_TAR_SIZE"])
        },
        "ingress": {
            "image_id": os.environ["PROV_INGRESS_IMG_ID"],
            "image_size": int(os.environ["PROV_INGRESS_IMG_SIZE"]),
            "tar_sha256": os.environ["PROV_INGRESS_TAR_SHA"],
            "tar_size": int(os.environ["PROV_INGRESS_TAR_SIZE"])
        },
        "transitiond": {
            "image_id": os.environ["PROV_TRANS_IMG_ID"],
            "image_size": int(os.environ["PROV_TRANS_IMG_SIZE"]),
            "tar_sha256": os.environ["PROV_TRANS_TAR_SHA"],
            "tar_size": int(os.environ["PROV_TRANS_TAR_SIZE"])
        }
    },
    "sender": sender_obj
}

print(json.dumps(provenance, indent=2))
EOF

# Validate provenance JSON before publishing
python3 -m json.tool "$PROVENANCE_TMP" >/dev/null

# Final step: atomic publish
mv "$PROVENANCE_TMP" "$PROVENANCE_FILE"

echo "Build completed successfully. Provenance recorded in: $PROVENANCE_FILE"
