#!/bin/sh
# Memory test of quorum queues: a 3-node cluster whose nodes may use
# MEM_LIMIT (256m) each takes a backlog of TOTAL (100000) messages of 10 KiB,
# about 1 GiB. Halfway through n3 is killed, so it has to catch up on a large
# backlog when it comes back; before the backlog is consumed the leader is
# killed, so another node rebuilds the queue from its paged messages. Every
# message must come back with its body, and no node may run out of memory.
# BUNNYMQ_IMAGE names an image to test instead of building one from this
# repository. KEEP=1 leaves the cluster running when a check fails.
set -eu
cd "$(dirname "$0")"
if [ -z "${BUNNYMQ_IMAGE:-}" ]; then
    echo "building bunnymq:memory-test from this repository"
    docker build -q -t bunnymq:memory-test ../.. >/dev/null
fi
TOTAL=${TOTAL:-100000}
P=bunnymq-memory-test
C="docker compose -p $P"
cleanup() { $C --profile driver down -v --remove-orphans >/dev/null 2>&1 || true; }
keep=
trap '[ -n "$keep" ] || cleanup; [ -z "${sampler:-}" ] || kill "$sampler" 2>/dev/null || true' EXIT INT TERM
cleanup
$C --profile driver build -q driver >/dev/null 2>&1
$C up -d --wait b1 b2 b3 >/dev/null 2>&1

step() { echo "$(date +%T) $*"; }
driver() { $C --profile driver run --rm -T driver "$@"; }
node() { echo "$P-b$1-1"; }
peak=$(mktemp)
# The memory each node uses (without the page cache), sampled all along.
(while :; do
    docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' 2>/dev/null |
        awk -v p="$P" 'index($1, p "-b") == 1 {
            split($2, u, "/"); v = u[1]; m = 1
            if (v ~ /GiB/) m = 1073741824; else if (v ~ /MiB/) m = 1048576; else if (v ~ /KiB/) m = 1024
            sub(/[A-Za-z]+/, "", v); printf "n%s %d\n", substr($1, length(p) + 3, 1), v * m }'
done >"$peak") &
sampler=$!
fail() {
    echo "FAIL: $*"
    if [ -n "${KEEP:-}" ]; then
        keep=1
        echo "kept running: docker compose -p $P --profile driver down -v"
    fi
    exit 1
}
oom() {
    for n in 1 2 3; do
        [ "$(docker inspect -f '{{.State.OOMKilled}}' "$(node $n)")" = false ] || fail "n$n ran out of memory"
    done
}

half=$((TOTAL / 2))
step "publishing messages 0..$half"
driver publish 0 "$half"
step "killing n3"; docker kill "$(node 3)" >/dev/null
driver publish "$half" "$TOTAL"
step "starting n3"; docker start "$(node 3)" >/dev/null
step "waiting for n3 to catch up"
i=0
until docker exec "$(node 3)" rabbitmq-queues quorum_status qq --formatter json 2>/dev/null |
    python3 -c 'import json,sys; r=json.load(sys.stdin); c={x["Commit Index"] for x in r if x["Commit Index"] != ""}; m={x["Membership"] for x in r}; sys.exit(not (len(r) == 3 and len(c) == 1 and m <= {"voter"}))' 2>/dev/null; do
    i=$((i + 1)); [ $i -lt 300 ] || fail "n3 did not catch up"
    sleep 2
done
oom
l=$(driver leader)
step "killing the leader $l"; docker kill "$(node "${l#n}")" >/dev/null
sleep 5
step "starting $l"; docker start "$(node "${l#n}")" >/dev/null
step "consuming"
driver consume "$TOTAL" || fail "messages were lost or damaged"
oom
kill "$sampler"; sampler=
limit=$(docker inspect -f '{{.HostConfig.Memory}}' "$(node 1)")
awk -v limit="$limit" '{ if ($2 > max[$1]) max[$1] = $2 }
    END { for (n in max) printf "%s peak %d MiB of %d MiB\n", n, max[n] / 1048576, limit / 1048576 }' "$peak" | sort
rm -f "$peak"
step "ok"
