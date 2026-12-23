#!/bin/sh
# Starts the published image, runs the checks, restarts the node and checks that
# persistent data survived. Everything runs in Docker.
set -eu
cd "$(dirname "$0")"
export COMPOSE_PROJECT_NAME=bunnymq-example
dc="docker compose"
cleanup() { $dc down -v >/dev/null 2>&1 || true; }
trap cleanup EXIT

$dc pull bunnymq
$dc build smoke
$dc up -d --wait bunnymq
echo "== running image: ${BUNNYMQ_IMAGE:-ghcr.io/rroblf01/bunnymq:latest}"

echo "== functional checks"
$dc run --rm smoke full

echo "== durability across a restart"
$dc run --rm smoke fill
$dc restart bunnymq
$dc up -d --wait bunnymq
$dc run --rm smoke verify

echo "== all good"
