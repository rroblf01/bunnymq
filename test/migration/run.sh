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
$C --profile migrate run --rm migrate
