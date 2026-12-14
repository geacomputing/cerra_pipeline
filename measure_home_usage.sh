#!/bin/bash
# Publish home directory usage for the dashboard.
set -euo pipefail

output=$1
usage=$(du -sx -B1 -- "$HOME")
temporary=$(mktemp "${output}.XXXXXX")
trap 'rm -f -- "$temporary"' EXIT
printf '%s\n' "${usage%%$'\t'*}" > "$temporary"
chmod 644 "$temporary"
mv -f -- "$temporary" "$output"
