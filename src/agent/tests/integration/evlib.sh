#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Shared step recording and environment logging library for build-host and host validation.
# Spec reference: docs/PLANS/gc/FIX_v2.md §6.1; docs/PLANS/ingress/PLAN_v4.md §8.2.
# Key Invariant: Exact command transcription without eval; subshell cwd isolation; strict timestamps and rc recording.
# Boundary: Sourced by host scripts, validate_buildhost.sh, and test harnesses.

ev_step() {
  local dir="$1"
  local name="$2"
  shift 2

  local cwd=""
  local stdout_file=""
  local merge=0
  local allow_fail=0

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --cwd)
        cwd="$2"
        shift 2
        ;;
      --stdout)
        stdout_file="$2"
        shift 2
        ;;
      --merge)
        merge=1
        shift
        ;;
      --allow-fail)
        allow_fail=1
        shift
        ;;
      --)
        shift
        break
        ;;
      *)
        echo "ev_step: unknown option: $1" >&2
        return 2
        ;;
    esac
  done

  if [[ $# -eq 0 ]]; then
    echo "ev_step: missing argv after --" >&2
    return 2
  fi

  mkdir -p "$dir"

  local target_cwd
  if [[ -n "$cwd" ]]; then
    target_cwd="$(cd "$cwd" && pwd -P)"
  else
    target_cwd="$(pwd -P)"
  fi

  printf '%q ' "$@" > "${dir}/${name}.cmd"
  printf '\n' >> "${dir}/${name}.cmd"

  printf '%s\n' "$target_cwd" > "${dir}/${name}.cwd"

  local out_path="${dir}/${name}.out"
  if [[ -n "$stdout_file" ]]; then
    out_path="$stdout_file"
    mkdir -p "$(dirname "$out_path")"
  fi
  local err_path="${dir}/${name}.err"

  date -u +%Y-%m-%dT%H:%M:%SZ > "${dir}/${name}.start"

  local rc=0
  if [[ $merge -eq 1 ]]; then
    : > "$err_path"
    ( cd "$target_cwd" && "$@" ) > "$out_path" 2>&1 || rc=$?
  else
    ( cd "$target_cwd" && "$@" ) > "$out_path" 2> "$err_path" || rc=$?
  fi

  date -u +%Y-%m-%dT%H:%M:%SZ > "${dir}/${name}.end"

  printf '%s\n' "$rc" > "${dir}/${name}.rc"

  local bdir
  bdir="$(basename "$dir")"
  echo "===> ${bdir}/${name} rc=${rc}" >&2

  if [[ $rc -eq 0 || $allow_fail -eq 1 ]]; then
    return 0
  else
    return "$rc"
  fi
}

ev_env() {
  local file="$1"
  mkdir -p "$(dirname "$file")"
  local vars=(
    WS CEPH_SOURCE CEPH_BUILD RUN_ID
    LUA_VERSION GOFLAGS CGO_CFLAGS CGO_LDFLAGS LD_LIBRARY_PATH
    GOCACHE GOMODCACHE GOPATH TMPDIR PYTHONDONTWRITEBYTECODE
    PATH HOST_GIT_HEAD HOST_GIT_DIRTY HOST_GIT_DIFF_SHA256
    REPORT_TITLE REPORT_SPEC
  )
  : > "$file"
  for var in "${vars[@]}"; do
    if [ "${!var+set}" = "set" ]; then
      printf '%s=%s\n' "$var" "${!var}" >> "$file"
    else
      printf '%s=<unset>\n' "$var" >> "$file"
    fi
  done
}

# ev_pids_by_exe_name <name>: prints PIDs (one per line, ascending) whose /proc/<pid>/exe basename equals <name>
# exactly, after stripping a trailing " (deleted)". Unreadable /proc entries are skipped. Never uses comm.
ev_pids_by_exe_name() {
  [[ -r /proc/self/exe ]] || { echo "ev_pids_by_exe_name: /proc is not usable" >&2; return 1; }
  local target_name="$1"
  local pids=()
  local pdir
  for pdir in /proc/[0-9]*; do
    [[ -d "$pdir" ]] || continue
    local pid="${pdir##*/}"
    local exe=""
    exe=$(readlink "$pdir/exe" 2>/dev/null) || true
    [[ -n "$exe" ]] || continue
    exe="${exe% (deleted)}"
    local bname="${exe##*/}"
    if [[ "$bname" == "$target_name" ]]; then
      pids+=("$pid")
    fi
  done
  if [[ ${#pids[@]} -gt 0 ]]; then
    printf '%s\n' "${pids[@]}" | sort -n
  fi
}

# ev_pids_into <array-name> <exe-name>: fills the named array with ev_pids_by_exe_name output. A discovery failure is
# returned (never read as "no process"); callers must not use process substitution with ev_pids_by_exe_name.
ev_pids_into() {
  local -n __ev_pids_ref="$1"
  local __ev_out
  __ev_out=$(ev_pids_by_exe_name "$2") || return $?
  __ev_pids_ref=()
  if [[ -n "$__ev_out" ]]; then
    mapfile -t __ev_pids_ref <<<"$__ev_out"
  fi
}
