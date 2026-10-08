#!/usr/bin/env bash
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

SRC_DIR=$(cd "$SRC_DIR" && pwd)
mkdir -p "$OUT_DIR"
OUT_DIR=$(cd "$OUT_DIR" && pwd)

LUA_SRC="${SRC_DIR}/src/ingress/lua"
if [[ ! -d "$LUA_SRC" ]]; then
  echo "Lua source directory not found: $LUA_SRC" >&2
  exit 1
fi

TMP_OUT="${OUT_DIR}/.sender_tmp_$$"
rm -rf "$TMP_OUT"
mkdir -p "$TMP_OUT"

trap 'rm -rf "$TMP_OUT"' EXIT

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

# Move verified outputs into OUT_DIR atomically
cp "${TMP_OUT}/rgw_tiering_sender.so" "${OUT_DIR}/rgw_tiering_sender.so"
cp "${TMP_OUT}/postrequest.lua" "${OUT_DIR}/postrequest.lua"
cp "${TMP_OUT}/build-env.txt" "${OUT_DIR}/build-env.txt"
cp "${TMP_OUT}/strip.json" "${OUT_DIR}/strip.json"

trap - EXIT
rm -rf "$TMP_OUT"

echo "Sender built successfully in: ${OUT_DIR}"
