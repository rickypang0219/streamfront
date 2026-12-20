#!/usr/bin/env bash
# Trusted, pinned audit inputs only. No existing ClickHouse service is used.
set -euo pipefail
umask 077
unset PYTHONOPTIMIZE CLICKHOUSE_URL REQUIRE_CLICKHOUSE_HTTP STREAMFRONT_TEST_PEER STREAMFRONT_CAPTURE
root=$(cd "$(dirname "$0")/.." && pwd -P)
audit=$(cd "${1:?provide the V2 audit directory}" && pwd -P)
origin=$(cd "${2:?provide the aggregator repository}" && pwd -P)
py=$root/.venv/bin/python
test -x "$py"
(
  cd "$audit"
  echo '33bdc8427cb718610849ef80d7204f689aff0018d3a2d83a81a6eafb4bd8c306  SHA256SUMS' | shasum -a 256 -c -
  shasum -a 256 -c SHA256SUMS >/dev/null
)
out=$(mktemp -d "${TMPDIR:-/tmp}/streamfront.XXXXXXXX")
echo "Private results in $out"
cd "$out"
export PYTHONDONTWRITEBYTECODE=1
TMPDIR="$out" PYTHON_BIN="$py" bash "$audit/rerun.sh" "$root" >offline.log 2>&1 || test $? = 1
work=$(head -1 offline.log | cut -d' ' -f3-)
cp "$work"/{controlled-chaos,legs,python-probes,frontier-python,frontier-rust,relay-check}.json "$work/rust-audit.log" .
cp "$work/gates.json" old-offline.json
vendor=$out/vendor
git clone --quiet --no-local --no-checkout "$origin" "$vendor"
git -C "$vendor" checkout -q --detach 659bcb44d77a204db0872be540955375811bee93
git -C "$vendor" apply --unidiff-zero "$root/patches/aggregator.patch"
(cd "$vendor" && uv sync --python 3.14 --frozen --no-dev --no-install-project)
vpy=$vendor/.venv/bin/python
export PYTHONPATH="$root:$vendor:$audit"
mkdir -p ref/evidence
cp "$audit"/evidence/{aggregator.jsonl,aggregator-reference.json,live-wire.jsonl,live-reference.json,binance-aggTrades.json} ref/evidence/
for f in gate_check.py two_servers.py live_check.py ref/source_check.py; do
  cp "$audit/${f##*/}" "$f"
  patch -s "$f" < "$root/patches/${f##*/}.patch"
done
"$py" "$root/acceptance/restore.py" "$audit/evidence" ref/evidence/baseline.jsonl
"$py" ref/source_check.py
"$vpy" "$root/acceptance/pressure.py"
STREAMFRONT_CAPTURE="$audit/evidence/baseline.jsonl" "$py" -m showcase.verify >callbacks.json
"$py" -m showcase.network_lab >links.json
sh "$root/proofs/check.sh" >lean.log

start_server() {
  docker run -d -e CLICKHOUSE_SKIP_USER_SETUP=1 -p 127.0.0.1::8123 clickhouse/clickhouse-server:24.12
}
endpoint() {
  local url="http://$(docker port "$1" 8123/tcp)"
  curl -fsS --retry 30 --retry-all-errors --retry-delay 1 "$url/ping" >/dev/null
  echo "$url"
}
cleanup() {
  for id in "${a:-}" "${b:-}"; do
    if test -n "$id"; then docker stop "$id" && docker rm -v "$id"; fi
  done
}
trap cleanup EXIT
a=$(start_server)
b=$(start_server)
AUDIT_CLICKHOUSE_URL=$(endpoint "$a")
AUDIT_PEER_URL=$(endpoint "$b")
export AUDIT_CLICKHOUSE_URL AUDIT_PEER_URL
"$vpy" live_check.py >live.log 2>&1
"$py" two_servers.py
"$py" "$audit/integration.py"
"$py" -c 'from integration import run_sample
from pathlib import Path
import os,json
print(json.dumps(run_sample(Path("ref/evidence/baseline.jsonl"),os.environ["AUDIT_CLICKHOUSE_URL"])))' >backfill-db.json
"$py" "$audit/restart_check.py" write
docker restart "$a"
AUDIT_CLICKHOUSE_URL=$(endpoint "$a")
"$py" "$audit/restart_check.py" resume
(cd "$root" && CLICKHOUSE_URL="$AUDIT_CLICKHOUSE_URL" STREAMFRONT_TEST_PEER="$AUDIT_PEER_URL" \
  REQUIRE_CLICKHOUSE_HTTP=1 "$py" -m pytest -q >"$out/pytest.log")
"$py" gate_check.py . --with-recorded-integration >gates.json
"$py" "$root/acceptance/check.py"
