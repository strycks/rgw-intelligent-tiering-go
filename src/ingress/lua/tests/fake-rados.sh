#!/bin/sh
# Small local fixture for tests/run.lua. It is not a Ceph client and must not
# be installed with the runtime script.

set -u

root=$(printenv FAKE_RADOS_ROOT 2>/dev/null || true)
[ -n "$root" ] || root=/tmp/rgw-tiering-lua-fake-rados
mkdir -p "$root" || exit 125

log="$root/invocations.log"
printf '%s\n' BEGIN >>"$log"
for argument in "$@"; do
  printf '%s\n' "$argument" >>"$log"
done
printf '%s\n' END >>"$log"

pool=
namespace=
operation=
previous=
for argument in "$@"; do
  case "$previous" in
    -p) pool=$argument ;;
    -N) namespace=$argument ;;
  esac
  case "$argument" in
    getomapval|setomapval|create) operation=$argument ;;
  esac
  previous=$argument
done

[ -n "$operation" ] || exit 64

while [ "$#" -gt 0 ] && [ "$1" != "$operation" ]; do
  shift
done
[ "$#" -gt 0 ] || exit 64
shift

mode=missing
if [ -f "$root/mode" ]; then
  IFS= read -r mode <"$root/mode" || :
fi

if [ "$operation" = "create" ]; then
  [ "$#" -ge 1 ] || exit 64
  oid=$1
  case "$mode" in
    create-timeout)
      sleep 5
      exit 0
      ;;
    create-killed)
      kill -KILL $$
      ;;
    create-fail)
      printf 'error creating %s/%s: (13) Permission denied\n' "$pool" "$oid" >&2
      exit 2
      ;;
    create-wrong-diag)
      printf 'error creating something else: (5) Input/output error\n' >&2
      exit 1
      ;;
    create-eexist|missing-shard-eexist)
      touch "$root/shard_created_$oid"
      printf 'error creating %s/%s: (17) File exists\n' "$pool" "$oid" >&2
      exit 1
      ;;
    *)
      touch "$root/shard_created_$oid"
      exit 0
      ;;
  esac
fi

[ "$#" -ge 3 ] || exit 64
oid=$1
key=$2
third=$3

if [ "$operation" = "getomapval" ]; then
  # Assert that getomapval output_file is strictly "-"
  [ "$third" = "-" ] || exit 64
  case "$mode" in
    found)
      printf 'Writing to -\n' >&2
      if [ -f "$root/value" ]; then
        val=$(cat "$root/value")
        printf '%s' "$val"
      else
        printf '21'
      fi
      exit 0
      ;;
    found-with-newline)
      printf 'Writing to -\n' >&2
      if [ -f "$root/value" ]; then
        val=$(cat "$root/value")
        printf '%s\n' "$val"
      else
        printf '21\n'
      fi
      exit 0
      ;;
    found-empty)
      printf 'Writing to -\n' >&2
      exit 0
      ;;
    read-wrong-banner)
      printf 'Writing to file\n' >&2
      printf '%s' "21"
      exit 0
      ;;
    large-output)
      printf 'Writing to -\n' >&2
      awk 'BEGIN { for (i = 0; i < 65536; i++) printf "x" }'
      exit 0
      ;;
    read-error)
      printf 'permission denied\n' >&2
      exit 1
      ;;
    missing-shard|missing-shard-eexist|missing-shard-read-error|create-fail|create-timeout|create-killed|create-wrong-diag)
      if [ -f "$root/shard_created_$oid" ]; then
        if [ "$mode" = "missing-shard-read-error" ]; then
          printf 'permission denied\n' >&2
          exit 1
        elif [ -f "$root/value" ]; then
          printf 'Writing to -\n' >&2
          val=$(cat "$root/value")
          printf '%s' "$val"
          exit 0
        else
          printf 'No such key: %s/%s/%s\n' "$pool" "$oid" "$key"
          exit 1
        fi
      else
        printf 'error getting omap value %s/%s/%s: (2) No such file or directory\n' "$pool" "$oid" "$key" >&2
        exit 1
      fi
      ;;
    missing-shard-persistent)
      printf 'error getting omap value %s/%s/%s: (2) No such file or directory\n' "$pool" "$oid" "$key" >&2
      exit 1
      ;;
    read-timeout)
      sleep 5
      exit 0
      ;;
    *)
      printf 'No such key: %s/%s/%s\n' "$pool" "$oid" "$key"
      exit 1
      ;;
  esac
fi

value=$third
kind=counter
case "$oid" in
  day.*) kind=schedule ;;
esac

case "$mode:$kind" in
  counter-timeout:counter|schedule-timeout:schedule)
    sleep 5
    exit 0
    ;;
  counter-killed:counter)
    kill -KILL $$
    ;;
  counter-fail:counter|schedule-fail:schedule)
    printf '%s write failed\n' "$kind" >&2
    exit 2
    ;;
esac

printf '%s\t%s\t%s\t%s\t%s\n' "$kind" "$pool" "$oid" "$key" "$value" \
  >>"$root/writes.log"
exit 0
