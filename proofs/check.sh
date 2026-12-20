#!/bin/sh
set -eu
cd "$(dirname "$0")"
log=$(mktemp)
trap 'rm -f "$log"' EXIT
"${LEAN:-lean}" --run Recovery.lean > "$log"
grep 'depends on axioms' "$log"
if grep -Eq 'sorryAx|warning:|error:' "$log"; then exit 1; fi
grep -E '^[0-9]+,' "$log" | diff -u cases.csv -
