#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

SRC_DIR=""
OUT_DIR=""
RGW_MODULE_PATH=""
RGW_SOCKET_PATH=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --src)
      SRC_DIR="$2"
      shift 2
      ;;
    --out)
      OUT_DIR="$2"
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

if [[ -z "$SRC_DIR" || -z "$OUT_DIR" ]]; then
  echo "Usage: $0 --src <dir> --out <dir> [--rgw-module-path <path>] [--rgw-socket-path <path>]" >&2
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

if [[ -e "$OUT_DIR" ]]; then
  if [[ ! -d "$OUT_DIR" ]]; then
    echo "Error: --out path exists and is not a directory: $OUT_DIR" >&2
    exit 1
  fi
  if [[ -n "$(ls -A "$OUT_DIR")" ]]; then
    echo "Error: --out directory exists and is not empty: $OUT_DIR" >&2
    exit 1
  fi
fi

PARENT_DIR=$(cd "$(dirname "$OUT_DIR")" 2>/dev/null && pwd || true)
if [[ -z "$PARENT_DIR" ]]; then
  mkdir -p "$(dirname "$OUT_DIR")"
  PARENT_DIR=$(cd "$(dirname "$OUT_DIR")" && pwd)
fi
OUT_DIR="${PARENT_DIR}/$(basename "$OUT_DIR")"
TMP_OUT="${PARENT_DIR}/.sender.tmp.$$"

rm -rf "$TMP_OUT"
mkdir -p "$TMP_OUT"

cleanup() {
  rm -rf "$TMP_OUT"
}
trap cleanup EXIT

if [[ ! -d "$SRC_DIR" ]]; then
  echo "Error: source directory not found: $SRC_DIR" >&2
  exit 1
fi

SRC_DIR=$(cd "$SRC_DIR" && pwd)
LUA_SRC="${SRC_DIR}/src/ingress/lua"
if [[ ! -d "$LUA_SRC" ]]; then
  echo "Error: Lua source directory not found: $LUA_SRC" >&2
  exit 1
fi

USER_UID=$(id -u)
USER_GID=$(id -g)

# 1. Run build in Ceph Reef official container
docker run --rm \
  -v "${LUA_SRC}:/workspace/lua:ro" \
  -v "${TMP_OUT}:/out" \
  quay.io/ceph/ceph:v18.2.5 \
  bash -euo pipefail -c "
    dnf -y --setopt=install_weak_deps=False install gcc make cmake lua lua-devel pkgconf-pkg-config >/dev/null 2>&1
    mkdir -p /tmp/build
    cmake -S /workspace/lua/native -B /tmp/build -DCMAKE_BUILD_TYPE=Release -DLUA_VERSION=5.4
    cmake --build /tmp/build
    ctest --test-dir /tmp/build --output-on-failure
    size_before=\$(stat -c%s /tmp/build/rgw_tiering_sender.so)
    sha_before=\$(sha256sum /tmp/build/rgw_tiering_sender.so | awk '{print \$1}')
    strip --strip-unneeded /tmp/build/rgw_tiering_sender.so
    size_after=\$(stat -c%s /tmp/build/rgw_tiering_sender.so)
    sha_after=\$(sha256sum /tmp/build/rgw_tiering_sender.so | awk '{print \$1}')
    cat <<STRIP_EOF > /out/strip.json
{
  \"size_before\": \${size_before},
  \"sha256_before\": \"\${sha_before}\",
  \"size_after\": \${size_after},
  \"sha256_after\": \"\${sha_after}\"
}
STRIP_EOF
    lua /workspace/lua/tests/run.lua /tmp/build/rgw_tiering_sender.so
    cp /tmp/build/rgw_tiering_sender.so /out/rgw_tiering_sender.so

    {
      cat /etc/redhat-release
      lua -v
      rpm -q glibc
    } > /out/build-env.txt
    chown -R ${USER_UID}:${USER_GID} /out
"

# 2. Process postrequest.lua using replace_trusted_config.py
cp "${LUA_SRC}/postrequest.lua" "${TMP_OUT}/postrequest.lua"

mod_arg="${RGW_MODULE_PATH:--}"
sock_arg="${RGW_SOCKET_PATH:--}"
python3 "${SCRIPT_DIR}/replace_trusted_config.py" "${TMP_OUT}/postrequest.lua" "$mod_arg" "$sock_arg"

# Verify all 4 required files exist and strip.json is valid
for f in rgw_tiering_sender.so postrequest.lua build-env.txt strip.json; do
  if [[ ! -f "${TMP_OUT}/${f}" ]]; then
    echo "Error: missing expected artifact: ${f}" >&2
    exit 1
  fi
done

python3 -m json.tool "${TMP_OUT}/strip.json" >/dev/null

python3 -c '
import json, sys
with open(sys.argv[1], "r", encoding="utf-8") as f:
    d = json.load(f)
if not isinstance(d, dict):
    sys.exit(1)
for k in ("size_before", "sha256_before", "size_after", "sha256_after"):
    if k not in d:
        sys.exit(1)
' "${TMP_OUT}/strip.json"

# Publish output directory
if [[ -d "$OUT_DIR" ]]; then
  rmdir "$OUT_DIR"
fi
mv "$TMP_OUT" "$OUT_DIR"

trap - EXIT

echo "Sender built successfully in: ${OUT_DIR}"
