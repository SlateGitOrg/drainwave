#!/usr/bin/env bash
# Synthesize the seed-7 cluster, then diagnose, plan, simulate and benchmark it.
set -euo pipefail

cd "$(dirname "$0")/.."
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
run() { python -m drainwave "$@"; }

run synth --seed 7 --output "$work/cluster.json"

echo "== diagnose =="
run diagnose "$work/cluster.json"

echo
echo "== plan (blocked nodes skipped) =="
run plan "$work/cluster.json" --allow-blocked skip

echo
echo "== simulate =="
run simulate "$work/cluster.json" --allow-blocked skip

echo
echo "== the naive wave: drain the zone-b trio together =="
run simulate "$work/cluster.json" --waves "worker-b1,worker-b2,worker-b3" || true

echo
echo "== bench: greedy vs branch-and-bound vs brute force =="
run bench --clusters 40
