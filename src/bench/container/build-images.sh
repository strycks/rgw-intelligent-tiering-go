#!/usr/bin/env bash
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

if [[ -z "$TAG" ]]; then
  TAG="${REVISION:0:7}"
fi

# 1. --out must not exist or be empty
if [[ -d "$OUT_DIR" ]]; then
  if [[ -n "$(ls -A "$OUT_DIR")" ]]; then
    echo "Output directory $OUT_DIR exists and is not empty" >&2
    exit 1
  fi
else
  mkdir -p "$OUT_DIR"
fi

SRC_DIR=$(cd "$SRC_DIR" && pwd)
OUT_DIR=$(cd "$OUT_DIR" && pwd)
CEPH_BUILD=$(cd "$CEPH_BUILD" && pwd)
CEPH_SOURCE=$(cd "$CEPH_SOURCE" && pwd)

CTX_DIR="${OUT_DIR}/ctx"
IMAGES_DIR="${OUT_DIR}/images"
SENDER_DIR="${OUT_DIR}/sender"
mkdir -p "$CTX_DIR" "$IMAGES_DIR" "$SENDER_DIR"

PROVENANCE_FILE="${OUT_DIR}/provenance.json"
rm -f "$PROVENANCE_FILE"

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

# 2. Build agent and ingress binaries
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

# 3. Build transitiond via Ninja
echo "Building rgw-tier-transitiond via ninja..."
ninja -C "$CEPH_BUILD" rgw-tier-transitiond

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

# 4. Copy shared libs and prepare strip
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
  "${SRC_DIR}/src/bench/container/build-sender.sh" --src "$SRC_DIR" --out "$SENDER_DIR"
  if [[ -f "${SENDER_DIR}/rgw_tiering_sender.so" ]]; then
    SENDER_SHA=$(sha256sum "${SENDER_DIR}/rgw_tiering_sender.so" | awk '{print $1}')
    SENDER_SIZE=$(stat -c%s "${SENDER_DIR}/rgw_tiering_sender.so")
  fi
fi

# 9. Write provenance.json
GO_VER=$(go version)
DOCKER_VER=$(docker --version)

python3 - <<EOF > "$PROVENANCE_FILE"
import json

provenance = {
    "revision": "${REVISION}",
    "tag": "${TAG}",
    "baseline": "${BASELINE}",
    "component_diff_empty": True if "${COMPONENT_DIFF_EMPTY}".lower() == "true" else False,
    "bench_tree_uncommitted": True if "${BENCH_UNCOMMITTED}".lower() == "true" else False,
    "go_version": "${GO_VER}",
    "docker_version": "${DOCKER_VER}",
    "ceph_build_path": "${CEPH_BUILD}",
    "artifacts": {
        "rgw-tiering-agent": {
            "size_before": ${SIZE_BEFORE[agent_binary]},
            "sha256_before": "${SHA_BEFORE[agent_binary]}",
            "size_after": ${SIZE_AFTER[agent_binary]},
            "sha256_after": "${SHA_AFTER[agent_binary]}"
        },
        "rgw-tiering-ingress": {
            "size_before": ${SIZE_BEFORE[ingress_binary]},
            "sha256_before": "${SHA_BEFORE[ingress_binary]}",
            "size_after": ${SIZE_AFTER[ingress_binary]},
            "sha256_after": "${SHA_AFTER[ingress_binary]}"
        },
        "rgw-tier-transitiond": {
            "size_before": ${SIZE_BEFORE[transitiond_binary]},
            "sha256_before": "${SHA_BEFORE[transitiond_binary]}",
            "size_after": ${SIZE_AFTER[transitiond_binary]},
            "sha256_after": "${SHA_AFTER[transitiond_binary]}"
        },
        "librados.so.2": {
            "size_before": ${SIZE_BEFORE[librados]},
            "sha256_before": "${SHA_BEFORE[librados]}",
            "size_after": ${SIZE_AFTER[librados]},
            "sha256_after": "${SHA_AFTER[librados]}"
        },
        "libceph-common.so.2": {
            "size_before": ${SIZE_BEFORE[libceph_common]},
            "sha256_before": "${SHA_BEFORE[libceph_common]}",
            "size_after": ${SIZE_AFTER[libceph_common]},
            "sha256_after": "${SHA_AFTER[libceph_common]}"
        }
    },
    "images": {
        "agent": {
            "image_id": "${IMAGE_IDS[agent]}",
            "image_size": ${IMAGE_SIZES[agent]},
            "tar_sha256": "${TAR_SHAS[agent]}",
            "tar_size": ${TAR_SIZES[agent]}
        },
        "ingress": {
            "image_id": "${IMAGE_IDS[ingress]}",
            "image_size": ${IMAGE_SIZES[ingress]},
            "tar_sha256": "${TAR_SHAS[ingress]}",
            "tar_size": ${TAR_SIZES[ingress]}
        },
        "transitiond": {
            "image_id": "${IMAGE_IDS[transitiond]}",
            "image_size": ${IMAGE_SIZES[transitiond]},
            "tar_sha256": "${TAR_SHAS[transitiond]}",
            "tar_size": ${TAR_SIZES[transitiond]}
        }
    },
    "sender": {
        "sha256": "${SENDER_SHA}",
        "size": ${SENDER_SIZE}
    }
}

print(json.dumps(provenance, indent=2))
EOF

# Write SHA256SUMS for images and sender (excluding *.ldd.txt)
(
  cd "$OUT_DIR"
  find images sender -type f ! -name "*.ldd.txt" -exec sha256sum {} + | sort > SHA256SUMS
)

echo "Build completed successfully. Provenance recorded in: $PROVENANCE_FILE"
