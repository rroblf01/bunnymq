#!/bin/sh
# Chaos test of a 3-node BunnyMQ cluster: while chaos.py publishes, consumes
# and declares, this script cuts nodes off from their peers (they still
# serve their clients), freezes them, kills them and takes the majority
# away, then heals the cluster and lets chaos.py check that no confirmed
# message was lost and that the nodes agree. Everything runs in containers
# and is removed at the end. BUNNYMQ_IMAGE names an image to test instead of
# building one from this repository. KEEP=1 leaves the cluster running when
# a check fails.
set -eu
cd "$(dirname "$0")"
if [ -z "${BUNNYMQ_IMAGE:-}" ]; then
    echo "building bunnymq:chaos-test from this repository"
    docker build -q -t bunnymq:chaos-test ../.. >/dev/null
fi
P=bunnymq-chaos-test
C="docker compose -p $P"
NET=${P}_pnet
cleanup() { $C --profile driver down -v --remove-orphans >/dev/null 2>&1 || true; }
keep=
trap '[ -n "$keep" ] || cleanup' EXIT INT TERM
cleanup
rm -rf out && mkdir -p out
$C --profile driver build -q driver >/dev/null 2>&1
$C up -d --wait b1 b2 b3 >/dev/null 2>&1
$C --profile driver up -d driver >/dev/null 2>&1

step() { echo "$(date +%T) [$(date +%s)] $*"; }
isolate() { step "cutting n$1 off from its peers"; docker network disconnect "$NET" "$P-b$1-1"; }
rejoin() { step "reconnecting n$1"; docker network connect --alias "n$1" "$NET" "$P-b$1-1"; }
kill9() { step "killing n$1"; docker kill "$P-b$1-1" >/dev/null; }
start() { step "starting n$1"; docker start "$P-b$1-1" >/dev/null; }
settle() { sleep "$1"; }

# CHAOS_ROUNDS repeats the faults (about 9 minutes a round) as a soak test:
# memory is sampled every 30 seconds and, from three rounds on, the report
# fails if a node's peak in the last round is far above its peak in the second
# (the first starts cold).
ROUNDS=${CHAOS_ROUNDS:-1}
echo "round,start" > out/rounds.csv
echo "time,node,mem_mib" > out/memory.csv
sampler() {
    while :; do
        for n in 1 2 3; do
            m=$(docker stats --no-stream --format '{{.MemUsage}}' "$P-b$n-1" 2>/dev/null | cut -d/ -f1) || m=
            [ -n "$m" ] && echo "$(date +%s),n$n,$m" >> out/memory.csv
        done
        sleep 30
    done
}
sampler &
sampler_pid=$!
trap 'kill $sampler_pid 2>/dev/null || true; [ -n "$keep" ] || cleanup' EXIT INT TERM

round=0
while [ "$round" -lt "$ROUNDS" ]; do
    round=$((round + 1))
    echo "$round,$(date +%s)" >> out/rounds.csv
    step "round $round of $ROUNDS"
    settle 20
    isolate 1; settle 25; rejoin 1; settle 20
    kill9 2; settle 10; start 2; settle 25
    step "freezing n3"; docker pause "$P-b3-1" >/dev/null; settle 20
    step "thawing n3"; docker unpause "$P-b3-1" >/dev/null; settle 20
    isolate 2; settle 70; rejoin 2; settle 25
    kill9 1; kill9 2; settle 15; start 1; start 2; settle 30
    isolate 3; settle 10; kill9 1; settle 10; start 1; settle 15; rejoin 3; settle 30

done

kill $sampler_pid 2>/dev/null || true

step "healed: draining and checking"
touch out/stop
status=$(docker wait "$($C --profile driver ps -aq driver)")
$C --profile driver logs --no-log-prefix driver | tail -60
if [ "$status" != 0 ] && [ -n "${KEEP:-}" ]; then
    keep=1
    echo "kept running: docker compose -p $P --profile driver down -v"
fi
if [ "$ROUNDS" -ge 3 ]; then
    python3 memreport.py out/memory.csv out/rounds.csv out/depth.csv || status=1
fi
exit "$status"
