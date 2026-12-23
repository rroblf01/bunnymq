#!/bin/sh
# Rehearses docs/migration.md: definitions export and import, then moving the
# messages with RabbitMQ's shovel. Everything runs in containers and is
# removed at the end.
set -eu
cd "$(dirname "$0")"
if [ -z "${BUNNYMQ_IMAGE:-}" ]; then
    echo "building bunnymq:migration from this repository"
    docker build -q -t bunnymq:migration ../.. >/dev/null
fi
C="docker compose"
trap '$C --profile migrate down -v --remove-orphans >/dev/null 2>&1' EXIT INT TERM
$C --profile migrate down -v --remove-orphans >/dev/null 2>&1 || true
$C --profile migrate build -q migrate
# A RabbitMQ container sometimes exits while starting on a busy machine: show
# why and start the brokers again before giving up.
for attempt in 1 2 3; do
    if $C --profile migrate up -d --wait bunnymq rabbitmq; then
        break
    fi
    echo "the brokers did not start (attempt $attempt):"
    $C --profile migrate logs --no-color --tail 25 rabbitmq || true
    [ "$attempt" -lt 3 ] || exit 1
    $C --profile migrate down -v --remove-orphans >/dev/null 2>&1 || true
done
$C --profile migrate run --rm migrate
