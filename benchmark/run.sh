#!/bin/sh
# Runs the same FastAPI + Celery workload on RabbitMQ and on BunnyMQ and
# prints the results side by side.
#
#   ./run.sh                      both brokers, BunnyMQ built from this repo
#   ./run.sh bunnymq              one broker
#   BUNNYMQ_IMAGE=ghcr.io/rroblf01/bunnymq:latest ./run.sh   published image
#   BENCH_TASKS=20000 ./run.sh    a longer run
set -eu
cd "$(dirname "$0")"

brokers=${*:-rabbitmq bunnymq}
if [ -z "${BUNNYMQ_IMAGE:-}" ]; then
    case " $brokers " in *" bunnymq "*)
        echo "building bunnymq:local from this repository"
        docker build -q -t bunnymq:local .. >/dev/null ;;
    esac
    export BUNNYMQ_IMAGE=bunnymq:local
fi

mkdir -p results
status=0
for broker in $brokers; do
    export BROKER=$broker
    echo "== $broker"
    rm -f "results/$broker.json" "results/$broker.mem" "results/$broker.idle.mem"
    docker compose down -v --remove-orphans >/dev/null 2>&1 || true
    docker compose up -d --build --wait broker api worker >/dev/null
    sleep 5
    docker stats --no-stream --format '{{.MemUsage}}' "$(docker compose ps -q broker)" \
        | cut -d/ -f1 > "results/$broker.idle.mem"
    docker compose run --rm loadtest || status=1
    docker stats --no-stream --format '{{.MemUsage}}' "$(docker compose ps -q broker)" \
        | cut -d/ -f1 > "results/$broker.mem"
    docker compose down -v --remove-orphans >/dev/null 2>&1
done

echo
docker compose run --rm --no-deps loadtest python loadtest.py --summary
docker compose down --remove-orphans >/dev/null 2>&1
exit $status
