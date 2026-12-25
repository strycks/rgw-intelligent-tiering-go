#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-2.1-or-later
import sys
import re

if len(sys.argv) < 4:
    print("Usage: replace_trusted_config.py <lua_file> <module_path|-> <socket_path|->", file=sys.stderr)
    sys.exit(2)

lua_file = sys.argv[1]
mod_path = sys.argv[2]
sock_path = sys.argv[3]

# Check invalid characters: ", \, newline
for val, name in [(mod_path, "native_module_path"), (sock_path, "socket_path")]:
    if val != "-":
        if '"' in val or '\\' in val or '\n' in val or '\r' in val:
            print(f"Error: {name} contains invalid character: {val}", file=sys.stderr)
            sys.exit(2)

try:
    with open(lua_file, 'r', encoding='utf-8') as f:
        content = f.read()
except Exception as e:
    print(f"Failed to read {lua_file}: {e}", file=sys.stderr)
    sys.exit(1)

m = re.search(r'(-- BEGIN TRUSTED CONFIG\s*\n)(.*?)(\n[ \t]*-- END TRUSTED CONFIG)', content, re.DOTALL)
if not m:
    print("Failed to locate TRUSTED CONFIG block", file=sys.stderr)
    sys.exit(1)

block = m.group(2)

def replace_key(b, key, new_val):
    matches = re.findall(rf'^[ \t]*(?:local\s+)?{key}\s*=', b, re.MULTILINE)
    if len(matches) != 1:
        print(f"Expected exactly 1 assignment of {key} in TRUSTED CONFIG block, got {len(matches)}", file=sys.stderr)
        sys.exit(1)

    pattern = rf'^([ \t]*)(?:local\s+)?{key}\s*=\s*"[^"]*"(,?)'
    def repl(match):
        indent = match.group(1)
        comma = match.group(2)
        return f'{indent}{key} = "{new_val}"{comma}'

    return re.sub(pattern, repl, b, flags=re.MULTILINE)

if mod_path != "-":
    block = replace_key(block, "native_module_path", mod_path)

if sock_path != "-":
    block = replace_key(block, "socket_path", sock_path)

new_content = content[:m.start(2)] + block + content[m.end(2):]

try:
    with open(lua_file, 'w', encoding='utf-8') as f:
        f.write(new_content)
except Exception as e:
    print(f"Failed to write {lua_file}: {e}", file=sys.stderr)
    sys.exit(1)
