#!/bin/sh
# Soak test: mixed load with broker crashes, then the disk alarm and a full
# disk. Everything runs in containers with CPU, memory and disk limits and is
# removed at the end.
#
#   test/soak/run.sh                          10 minutes, kill every 2 minutes
#   SOAK_DURATION=7200 test/soak/run.sh       two hours
#   SOAK_PHASES=run test/soak/run.sh          only the crash phase (run disk enospc)
#   BROKER_IMAGE=rabbitmq:4.3.8-management test/soak/run.sh   same test on RabbitMQ
set -eu
cd "$(dirname "$0")"

export BROKER_IMAGE=${BROKER_IMAGE:-bunnymq:soak}
export SOAK_DURATION=${SOAK_DURATION:-600}
KILL_EVERY=${SOAK_KILL_EVERY:-120}
PHASES=${SOAK_PHASES:-run disk enospc}

if [ "$BROKER_IMAGE" = bunnymq:soak ]; then
    echo "building bunnymq:soak from this repository"
    docker build -q -t bunnymq:soak ../.. >/dev/null
fi

C="docker compose"
cleanup() { $C --profile disk --profile enospc --profile driver down -v --remove-orphans >/dev/null 2>&1 || true; }
trap cleanup EXIT INT TERM
cleanup
mkdir -p results
rm -f results/*
$C --profile driver build -q driver
status=0

mem_sample() {
    id=$($C ps -q "$1" 2>/dev/null || true)
    [ -n "$id" ] || return 0
    m=$(docker stats --no-stream --format '{{.MemUsage}}' "$id" 2>/dev/null | cut -d/ -f1) || return 0
    echo "$(date +%s),$m" >> results/memory.csv
    if [ "$(docker inspect -f '{{.State.OOMKilled}}' "$id" 2>/dev/null)" = true ]; then
        echo "$(date +%s) $1" >> results/oom.log
    fi
}

for phase in $PHASES; do
    case $phase in
    run)
        echo "== crash phase: ${SOAK_DURATION} s, broker killed or restarted every ${KILL_EVERY} s"
        $C up -d --wait broker >/dev/null
        cid=$($C --profile driver run -d driver run)
        n=0
        last=$(date +%s)
        while [ "$(docker inspect -f '{{.State.Running}}' "$cid")" = true ]; do
            sleep 10
            mem_sample broker
            now=$(date +%s)
            if [ $((now - last)) -ge "$KILL_EVERY" ] && [ $((now - last)) -lt "$SOAK_DURATION" ]; then
                n=$((n + 1))
                if [ $((n % 2)) -eq 1 ]; then
                    echo "$(date +%T) kill -9 the broker"
                    $C kill -s KILL broker >/dev/null 2>&1
                    $C start broker >/dev/null 2>&1
                else
                    echo "$(date +%T) restart the broker (SIGTERM)"
                    $C restart -t 30 broker >/dev/null 2>&1
                fi
                echo "$now" >> results/events.log
                last=$(date +%s)
            fi
        done
        docker logs "$cid" 2>&1 | tail -n 40
        [ "$(docker inspect -f '{{.State.ExitCode}}' "$cid")" = 0 ] || status=1
        docker rm -f "$cid" >/dev/null
        $C down -v >/dev/null 2>&1
        ;;
    disk|enospc)
        echo "== $phase phase"
        $C --profile "$phase" up -d --wait "$phase-broker" >/dev/null
        BROKER_HOST=$phase-broker $C --profile driver run --rm driver "$phase" > "results/$phase.log" 2>&1 || status=1
        tail -n 3 "results/$phase.log" | cut -c1-400
        if [ "$(docker inspect -f '{{.State.Running}}' "$($C --profile "$phase" ps -aq "$phase-broker")")" != true ]; then
            echo "$phase: the broker is no longer running"
            $C logs --tail 30 "$phase-broker"
            status=1
        fi
        $C --profile "$phase" down -v >/dev/null 2>&1
        ;;
    esac
done

echo
$C --profile driver run --rm --no-deps driver report || status=1
exit $status
