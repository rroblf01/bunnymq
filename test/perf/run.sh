#!/usr/bin/env bash
# Run the same PerfTest scenarios against BunnyMQ and RabbitMQ 4.3.8 and print
# throughput, latency and broker memory side by side.
#
#   test/perf/run.sh [bunnymq|rabbitmq ...]
#
# DURATION (seconds per timed scenario, default 20), BACKLOG (messages for the
# backlog scenario, default 500000) and BROKER_CPUS (default 4) tune the run.
set -euo pipefail
cd "$(dirname "$0")"

duration=${DURATION:-20}
backlog=${BACKLOG:-500000}
brokers=("$@")
[ ${#brokers[@]} -gt 0 ] || brokers=(bunnymq rabbitmq)
out=$(mktemp -d)
trap 'docker compose down -v >/dev/null 2>&1 || true; rm -rf "$out"' EXIT

sperf() {
	local broker=$1
	shift
	# --load-balancer: connect to the given host instead of the advertised one.
	docker compose run --rm -T stream-perf-test --uris "rabbitmq-stream://guest:guest@$broker:5552/%2f" \
		--load-balancer --summary-file false "$@" 2>&1
}

perf() {
	local broker=$1
	shift
	docker compose run --rm -T perf-test --uri "amqp://guest:guest@$broker:5672" -i 5 "$@" 2>&1
}

mem() {
	docker stats --no-stream --format '{{.MemUsage}}' "$(docker compose ps -q "$1")" | cut -d/ -f1 | tr -d ' '
}

rate() {
	awk -v n="$1" -v s="$2" -v e="$(date +%s.%N)" 'BEGIN { printf "%d", n / (e - s) }'
}

summary() {
	# PerfTest prints "sending rate avg: N msg/s", "receiving rate avg: N msg/s"
	# and "consumer latency min/median/75th/95th/99th a/b/c/d/e µs".
	local send recv lat
	send=$(grep -oE 'sending rate avg: [0-9]+' "$1" | grep -oE '[0-9]+$' || echo -)
	recv=$(grep -oE 'receiving rate avg: [0-9]+' "$1" | grep -oE '[0-9]+$' || echo -)
	lat=$(grep -oE 'consumer latency min/median/75th/95th/99th/max [0-9/]+' "$1" | awk '{print $NF}' | cut -d/ -f2 || echo -)
	printf '%s %s %s' "$send" "$recv" "${lat:--}"
}

ssummary() {
	# stream-perf-test ends with "Summary: published N msg/s, confirmed N msg/s,
	# consumed N msg/s, latency 95th N ms, ...".
	local line send recv lat
	line=$(grep -E 'Summary: published' "$1" | tail -1)
	send=$(grep -oE 'published [0-9]+' <<<"$line" | grep -oE '[0-9]+' || echo -)
	recv=$(grep -oE 'consumed [0-9]+' <<<"$line" | grep -oE '[0-9]+' || echo -)
	lat=$(grep -oE 'latency 95th [0-9]+' <<<"$line" | grep -oE '[0-9]+$' || echo -)
	printf '%s %s %s' "${send:--}" "${recv:--}" "${lat:+${lat}000}"
}

docker compose build -q bunnymq
for broker in "${brokers[@]}"; do
	docker compose down -v >/dev/null 2>&1 || true
	docker compose up -d --wait "$broker" >/dev/null 2>&1
	idle=$(mem "$broker")

	perf "$broker" -x 1 -y 1 -a -s 1000 -z "$duration" -u perf.transient -ad false >"$out/transient"
	perf "$broker" -x 1 -y 1 -f persistent -c 200 -q 200 -A 50 -s 1000 -z "$duration" -u perf.confirm -ad false >"$out/confirm"
	perf "$broker" -x 4 -y 4 -f persistent -c 200 -q 200 -A 50 -s 1000 -z "$duration" -u perf.multi -ad false \
		--queue-pattern 'perf.multi-%d' --queue-pattern-from 1 --queue-pattern-to 4 >"$out/multi"
	perf "$broker" -x 1 -y 1 -f persistent -c 200 -q 200 -s 1000 -z "$duration" -u perf.stream -ad false \
		-qa x-queue-type=stream >"$out/stream"
	sperf "$broker" --producers 1 --consumers 1 --size 1000 --time "$duration" --streams perf.sp \
		--delete-streams >"$out/sproto"
	sleep 15 # both brokers settle (RabbitMQ hibernates idle processes)
	busy=$(mem "$broker")

	start=$(date +%s.%N)
	perf "$broker" -x 1 -y 0 -f persistent -c 1000 -s 1000 -C "$backlog" -u perf.backlog -ad false >"$out/fill"
	fill=$(rate "$backlog" "$start")
	sleep 15
	full=$(mem "$broker")
	start=$(date +%s.%N)
	perf "$broker" -x 0 -y 1 -q 500 -A 100 -D "$backlog" -u perf.backlog -ad false -p >"$out/drain"
	drain=$(rate "$backlog" "$start")

	{
		echo "$broker transient $(summary "$out/transient")"
		echo "$broker confirm $(summary "$out/confirm")"
		echo "$broker multi-4x4 $(summary "$out/multi")"
		echo "$broker stream-amqp $(summary "$out/stream")"
		echo "$broker stream-protocol $(ssummary "$out/sproto")"
		echo "$broker backlog-fill $fill - -"
		echo "$broker backlog-drain - $drain -"
		echo "$broker memory idle=$idle after-load=$busy with-backlog=$full"
	} | tee -a "$out/results"
done

echo
{ echo BROKER SCENARIO SEND/s RECV/s LATENCY-µs; cat "$out/results"; } | column -t
