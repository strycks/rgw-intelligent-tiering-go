#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "usage: $0 /absolute/path/to/ceph-build" >&2
  exit 2
fi

build_dir=$1
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
artifact_dir=${script_dir}/artifact

daemon=""
if [[ -f "${build_dir}/rgw-tier-transitiond/rgw-tier-transitiond" ]]; then
  daemon="${build_dir}/rgw-tier-transitiond/rgw-tier-transitiond"
elif [[ -f "${build_dir}/bin/rgw-tier-transitiond" ]]; then
  daemon="${build_dir}/bin/rgw-tier-transitiond"
else
  echo "cannot find rgw-tier-transitiond binary in ${build_dir}/rgw-tier-transitiond or ${build_dir}/bin" >&2
  exit 1
fi

if grep -aq 'RGW_TIER_TRANSITIOND_TEST_HOOKS_BUILD' -- "$daemon"; then
  echo "refusing to package a test-hooks build: $daemon" >&2
  exit 1
fi

rados=${build_dir}/lib/librados.so.2
common=${build_dir}/lib/libceph-common.so.2

for input in "$daemon" "$rados" "$common"; do
  if [[ ! -f "$input" ]]; then
    echo "missing build artifact: $input" >&2
    exit 1
  fi
done

rm -rf -- "$artifact_dir"
install -d -- "$artifact_dir"
install -m 0755 -- "$daemon" "$artifact_dir/rgw-tier-transitiond"
install -m 0755 -T -- "$(readlink -f -- "$rados")" "$artifact_dir/librados.so.2"
install -m 0755 -T -- "$(readlink -f -- "$common")" "$artifact_dir/libceph-common.so.2"

# Strip only the packaging copies. The source-tree build remains untouched.
strip --strip-unneeded \
  "$artifact_dir/rgw-tier-transitiond" \
  "$artifact_dir/librados.so.2" \
  "$artifact_dir/libceph-common.so.2"

du -h "$artifact_dir"/*
