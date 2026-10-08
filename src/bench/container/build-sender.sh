#!/usr/bin/env bash
set -euo pipefail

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
    strip --strip-unneeded /tmp/build/rgw_tiering_sender.so
    lua /workspace/lua/tests/run.lua /tmp/build/rgw_tiering_sender.so
    cp /tmp/build/rgw_tiering_sender.so /out/rgw_tiering_sender.so

    {
      cat /etc/redhat-release
      lua -v
      rpm -q glibc
    } > /out/build-env.txt
    chown -R ${USER_UID}:${USER_GID} /out
"

# 2. Process postrequest.lua
cp "${LUA_SRC}/postrequest.lua" "${TMP_OUT}/postrequest.lua"

if [[ -n "$RGW_MODULE_PATH" || -n "$RGW_SOCKET_PATH" ]]; then
  python3 - "${TMP_OUT}/postrequest.lua" "$RGW_MODULE_PATH" "$RGW_SOCKET_PATH" <<'EOF'
import sys, re

lua_file = sys.argv[1]
mod_path = sys.argv[2]
sock_path = sys.argv[3]

with open(lua_file, 'r', encoding='utf-8') as f:
    content = f.read()

m = re.search(r'(-- BEGIN TRUSTED CONFIG)(.*?)(-- END TRUSTED CONFIG)', content, re.DOTALL)
if not m:
    print("Failed to locate TRUSTED CONFIG block", file=sys.stderr)
    sys.exit(1)

block = m.group(2)

if mod_path:
    new_block, count = re.subn(r'native_module_path\s*=\s*"[^"]*"', f'native_module_path = "{mod_path}"', block, count=1)
    if count != 1:
        print(f"Expected 1 replacement of native_module_path, got {count}", file=sys.stderr)
        sys.exit(1)
    block = new_block

if sock_path:
    new_block, count = re.subn(r'socket_path\s*=\s*"[^"]*"', f'socket_path = "{sock_path}"', block, count=1)
    if count != 1:
        print(f"Expected 1 replacement of socket_path, got {count}", file=sys.stderr)
        sys.exit(1)
    block = new_block

new_content = content[:m.start(2)] + block + content[m.end(2):]
with open(lua_file, 'w', encoding='utf-8') as f:
    f.write(new_content)
EOF
fi

# Move verified outputs into OUT_DIR
cp "${TMP_OUT}/rgw_tiering_sender.so" "${OUT_DIR}/rgw_tiering_sender.so"
cp "${TMP_OUT}/postrequest.lua" "${OUT_DIR}/postrequest.lua"
cp "${TMP_OUT}/build-env.txt" "${OUT_DIR}/build-env.txt"

trap - EXIT
rm -rf "$TMP_OUT"

echo "Sender built successfully in: ${OUT_DIR}"
