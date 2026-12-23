#!/usr/bin/env bash
# No production endpoints, published ports, host mounts or dotenv files.
set -euo pipefail
cd "$(dirname "$0")/.."
action=${1:-smoke}
backend=${2:-streamfront}
if [ "$#" -ge 1 ]; then shift; fi
if [ "$#" -ge 1 ]; then shift; fi
case "$action" in smoke|check|bench|footprint|all) ;; *) echo "Expected smoke, check, bench, footprint or all" >&2; exit 2;; esac
case "$backend" in streamfront|redis|nats|all) ;; *) echo "Expected streamfront, redis, nats or all" >&2; exit 2;; esac
network="sf-audit-$$-$RANDOM"
image="streamfront-replay-audit:local"
redis_image="redis:7.4-alpine@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe"
nats_image="nats:2.11-alpine@sha256:e4bf19f15fd3218814a4e3c9e0064e1334bd8aa20d5984b9f1a0afd084f8cc00"
if ! docker buildx version >/dev/null 2>&1; then export DOCKER_BUILDKIT=0; fi
tar -cf - audit/Dockerfile audit/requirements.txt audit/*.py foundation_model/*.py foundation_model/v3/*.py |
    docker build -q -t "$image" -f audit/Dockerfile - >&2

ids=()
names=()
cleanup() {
    for cid in "${ids[@]:-}"; do
        [ -z "$cid" ] || docker stop -t 2 "$cid" >/dev/null || true
    done
    docker network rm "$network" >/dev/null || true
}
docker network create --internal "$network" >/dev/null
trap cleanup EXIT
trap 'exit 130' INT TERM
start() {
    local alias=$1 cid
    shift
    cid=$(docker run --rm -d --network "$network" --network-alias "$alias" "$@")
    ids+=("$cid")
    names+=("$alias")
}
if [[ "$backend" == all || "$backend" == streamfront ]]; then
    start streamfront "$image" serve
fi
if [[ "$backend" == all || "$backend" == redis ]]; then
    start redis "$redis_image" redis-server --save "" --appendonly no --protected-mode no
fi
if [[ "$backend" == all || "$backend" == nats ]]; then
    start nats "$nats_image" -js -sd /tmp/js
fi
run_client() {
    docker run --rm --network "$network" -e AUDIT_ISOLATED=1 "$image" "$@"
}
rss_kib() {
    docker exec "$1" awk '/^VmRSS:/ {print $2}' /proc/1/status
}
if [ "$action" != footprint ]; then
    run_client "$action" "$backend" "$@"
    exit
fi
# Sample each fresh server separately, outside the timed benchmark.
sleep 1
for i in "${!ids[@]}"; do
    idle=$(rss_kib "${ids[i]}")
    run_client footprint "${names[i]}" | while IFS= read -r line; do
        echo "$line"
        if [[ "$line" == *'"test": "loaded"'* ]]; then
            started=$SECONDS
            used=$(rss_kib "${ids[i]}")
            if (( SECONDS - started >= 4 )); then echo "RSS sample timed out" >&2; exit 1; fi
            printf '{"test":"rss","backend":"%s","result":{"idle_kib":%d,"full_kib":%d}}\n' \
                "${names[i]}" "${idle:?}" "${used:?}"
        fi
    done
done
