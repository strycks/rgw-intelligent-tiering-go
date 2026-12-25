#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# package_evidence.sh — Packages test evidence into distributable tarball per FIX_v6 §13.2.
# Responsibility: Staging, file filtering, symlink validation, secret scrubbing, archive creation, verification.
# Ownership: Integration test evidence packaging.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ "$#" -lt 2 ]; then
  echo "Usage: $0 <evidence_run_dir> <out_dir>" >&2
  exit 1
fi

evidence_run_dir="$(cd "$1" && pwd)"
out_dir="$2"
mkdir -p "$out_dir"
out_dir="$(cd "$out_dir" && pwd)"

RUN_ID="$(basename "$evidence_run_dir")"

# 1. Copy to staging $(mktemp -d "$TMPDIR/pkg.XXXX")/<RUN_ID> (cp -a); do not modify the original directory.
staging_parent="$(mktemp -d "${TMPDIR:-/tmp}/pkg.XXXXXX")"
staging="$staging_parent/$RUN_ID"
mkdir -p "$staging"
cp -a "$evidence_run_dir/." "$staging/"

cleanup_temp() {
  rm -rf "$staging_parent" "${verify_dir:-}"
}
trap cleanup_temp EXIT

# 2. Add setup/, selftest.txt, runner_exit.txt, report.md, log build/symbol, log sanitizer
#    (ctest_asan.log, ctest_tsan.log if present) into staging.
search_dirs=("$evidence_run_dir" "$(dirname "$evidence_run_dir")")
if [ -n "${IT_WS:-}" ]; then
  search_dirs+=("$IT_WS")
fi
if [ -n "${WS:-}" ]; then
  search_dirs+=("$WS" "$WS/build")
fi

if [ ! -d "$staging/setup" ]; then
  for d in "${search_dirs[@]}"; do
    if [ -d "$d/setup" ]; then
      cp -a "$d/setup" "$staging/"
      break
    fi
  done
fi

for item in selftest.txt runner_exit.txt report.md ctest_asan.log ctest_tsan.log build.log symbol.log; do
  if [ ! -f "$staging/$item" ]; then
    for d in "${search_dirs[@]}"; do
      if [ -f "$d/$item" ]; then
        cp -a "$d/$item" "$staging/"
        break
      fi
    done
  fi
done

if [ ! -f "$staging/report.md" ]; then
  if [ -x "$SCRIPT_DIR/report.sh" ]; then
    "$SCRIPT_DIR/report.sh" "$staging" > "$staging/report.md" 2>/dev/null || true
  fi
fi

# 3. Reject (exit 1, with a list) if staging has a file named ceph.conf, *.keyring, keyring, vstart-test.env, *.env.
forbidden_files=()
while IFS= read -r f; do
  [ -n "$f" ] && forbidden_files+=("$f")
done < <(find "$staging" -type f \( -name "ceph.conf" -o -name "*.keyring" -o -name "keyring" -o -name "vstart-test.env" -o -name "*.env" \) 2>/dev/null || true)

if [ "${#forbidden_files[@]}" -gt 0 ]; then
  echo "ERROR: forbidden files found in staging:" >&2
  for ff in "${forbidden_files[@]}"; do
    echo "  $ff" >&2
  done
  exit 1
fi

# 4. Symlink: every symlink must be relative and resolve to a file in staging (realpath under staging); otherwise exit 1.
symlink_errors=()
while IFS= read -r l; do
  [ -z "$l" ] && continue
  target="$(readlink "$l")"
  if [[ "$target" == /* ]]; then
    symlink_errors+=("Absolute symlink: $l -> $target")
    continue
  fi
  resolved="$(realpath "$l" 2>/dev/null || true)"
  if [ -z "$resolved" ] || [ ! -e "$resolved" ]; then
    symlink_errors+=("Dangling symlink: $l -> $target")
    continue
  fi
  if [[ "$resolved" != "$staging"/* && "$resolved" != "$staging" ]]; then
    symlink_errors+=("Symlink escapes staging: $l -> $target (resolves to $resolved)")
  fi
done < <(find "$staging" -type l 2>/dev/null || true)

if [ "${#symlink_errors[@]}" -gt 0 ]; then
  echo "ERROR: invalid symlinks found in staging:" >&2
  for se in "${symlink_errors[@]}"; do
    echo "  $se" >&2
  done
  exit 1
fi

# 5. Scan the content: real values of AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY (grep -F, values are not printed),
#    regex key = [A-Za-z0-9+/=]{20,}, ^\[client\. in a keyring-like file. Any match -> exit 1.
#    Write the results (number of files scanned, matches by type, no secrets printed) to <RUN_ID>/package_scan.txt.
scanned_count=0
aws_key_id_matches=0
aws_sec_key_matches=0
key_regex_matches=0
client_keyring_matches=0

while IFS= read -r f; do
  [ -z "$f" ] && continue
  fname="$(basename "$f")"
  [ "$fname" = "package_scan.txt" ] && continue

  scanned_count=$((scanned_count + 1))

  if [ -n "${AWS_ACCESS_KEY_ID:-}" ]; then
    if grep -Fq "$AWS_ACCESS_KEY_ID" "$f" 2>/dev/null; then
      aws_key_id_matches=$((aws_key_id_matches + 1))
    fi
  fi

  if [ -n "${AWS_SECRET_ACCESS_KEY:-}" ]; then
    if grep -Fq "$AWS_SECRET_ACCESS_KEY" "$f" 2>/dev/null; then
      aws_sec_key_matches=$((aws_sec_key_matches + 1))
    fi
  fi

  if grep -Eiq 'key\s*=\s*[A-Za-z0-9+/=]{20,}' "$f" 2>/dev/null; then
    key_regex_matches=$((key_regex_matches + 1))
  fi

  if [[ "$fname" == *keyring* || "$fname" == *secret* || ("$fname" == *client* && "$fname" != *.conf) ]]; then
    if grep -Eq '^\[client\.' "$f" 2>/dev/null; then
      client_keyring_matches=$((client_keyring_matches + 1))
    fi
  fi
done < <(find "$staging" -type f 2>/dev/null || true)

cat <<EOF > "$staging/package_scan.txt"
files_scanned=$scanned_count
aws_access_key_id_matches=$aws_key_id_matches
aws_secret_access_key_matches=$aws_sec_key_matches
key_regex_matches=$key_regex_matches
client_section_keyring_matches=$client_keyring_matches
EOF

total_matches=$((aws_key_id_matches + aws_sec_key_matches + key_regex_matches + client_keyring_matches))
if [ "$total_matches" -gt 0 ]; then
  echo "ERROR: secret scan failed with $total_matches matches (see package_scan.txt)" >&2
  exit 1
fi

# 6. tar -C <staging_parent> -czf <out_dir>/evidence-<RUN_ID>.tgz <RUN_ID> and .sha256.
tgz_file="$out_dir/evidence-$RUN_ID.tgz"
tar -C "$staging_parent" -czf "$tgz_file" "$RUN_ID"
(cd "$out_dir" && sha256sum "evidence-$RUN_ID.tgz" > "evidence-$RUN_ID.tgz.sha256")

# 7. Verify: extract into a new directory, rerun steps 3–4 on the extracted copy, report.sh on the extracted copy must exit 0 and match report.md byte for byte; write package_verify.txt.
verify_dir="$(mktemp -d "${TMPDIR:-/tmp}/pkg_verify.XXXXXX")"

tar -C "$verify_dir" -xzf "$tgz_file"
extracted="$verify_dir/$RUN_ID"

v_forbidden=()
while IFS= read -r f; do
  [ -n "$f" ] && v_forbidden+=("$f")
done < <(find "$extracted" -type f \( -name "ceph.conf" -o -name "*.keyring" -o -name "keyring" -o -name "vstart-test.env" -o -name "*.env" \) 2>/dev/null || true)

if [ "${#v_forbidden[@]}" -gt 0 ]; then
  echo "ERROR: verification failed, forbidden files in extracted archive" >&2
  exit 1
fi

v_symlink_errs=()
while IFS= read -r l; do
  [ -z "$l" ] && continue
  target="$(readlink "$l")"
  if [[ "$target" == /* ]]; then
    v_symlink_errs+=("Absolute symlink in extracted: $l")
    continue
  fi
  resolved="$(realpath "$l" 2>/dev/null || true)"
  if [ -z "$resolved" ] || [ ! -e "$resolved" ]; then
    v_symlink_errs+=("Dangling symlink in extracted: $l")
    continue
  fi
  if [[ "$resolved" != "$extracted"/* && "$resolved" != "$extracted" ]]; then
    v_symlink_errs+=("Escaping symlink in extracted: $l")
  fi
done < <(find "$extracted" -type l 2>/dev/null || true)

if [ "${#v_symlink_errs[@]}" -gt 0 ]; then
  echo "ERROR: verification failed, invalid symlinks in extracted archive" >&2
  exit 1
fi

if [ ! -f "$extracted/report.md" ]; then
  echo "ERROR: verification failed, report.md missing in extracted archive" >&2
  exit 1
fi

report_rc=0
"$SCRIPT_DIR/report.sh" "$extracted" > "$verify_dir/report_check.md" 2>&1 || report_rc=$?
if [ "$report_rc" -ne 0 ]; then
  echo "ERROR: verification failed, report.sh returned $report_rc" >&2
  exit 1
fi

if ! cmp -s "$verify_dir/report_check.md" "$extracted/report.md"; then
  echo "ERROR: verification failed, report.sh output does not byte-match report.md" >&2
  exit 1
fi

cat <<EOF > "$out_dir/package_verify.txt"
verification=OK
archive=evidence-$RUN_ID.tgz
forbidden_files_check=PASS
symlink_check=PASS
report_byte_match=PASS
status=OK
EOF

cp "$out_dir/package_verify.txt" "$evidence_run_dir/package_verify.txt" 2>/dev/null || true
echo "Evidence packaged successfully: $tgz_file"
