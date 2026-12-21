#!/bin/sh
set -eu
cd "$(dirname "$0")"
log=$(mktemp)
trap 'rm -f "$log"' EXIT
check() {
    "${LEAN:-lean}" --run "$1" > "$log" || { cat "$log"; exit 1; }
    grep 'depends on axioms' "$log"
    if grep -Eq 'sorryAx|warning:|error:' "$log"; then exit 1; fi
    grep -E '^[0-9]+,' "$log" | diff -u "$2" -
}
check Recovery.lean cases.csv
check Composition.lean composition.csv
grep '^trace,' "$log" | cut -d, -f2- | diff -u traces.csv -
