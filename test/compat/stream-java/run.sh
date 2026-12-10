#!/bin/sh
# Smoke test with RabbitMQ's Java stream client (through stream-perf-test):
# connect, create a stream, publish with confirms, consume and delete it.
set -u
out=$(java -jar /stream_perf_test/stream-perf-test.jar --uris "rabbitmq-stream://guest:guest@${STREAM_HOST:-bunnymq}:5552/%2f" \
	--load-balancer --summary-file false --producers 1 --consumers 1 --size 1000 \
	--time 8 --streams java-smoke --delete-streams 2>&1)
summary=$(printf '%s\n' "$out" | grep 'Summary: published')
echo "$summary"
if [ -z "$summary" ] || printf '%s\n' "$out" | grep -qiE 'could not|exception'; then
	printf '%s\n' "$out" | grep -iE 'could not|exception' | head -5
	echo "stream-java: FAILED"
	exit 1
fi
consumed=$(printf '%s' "$summary" | sed -E 's/.*consumed ([0-9]+).*/\1/')
[ "${consumed:-0}" -gt 0 ] || { echo "stream-java: nothing consumed"; exit 1; }
echo "stream-java: ok"
