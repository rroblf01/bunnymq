#!/usr/bin/env bash
# Start compose.yaml with RabbitMQ and with BunnyMQ, changing only the image,
# and compare what a client, the management API, Prometheus and the command
# line tools observe.
#
#   test/compat/dropin/run.sh [bunnymq-image]
#
# The BunnyMQ image defaults to bunnymq:compat, built from the repository.
set -euo pipefail
cd "$(dirname "$0")"

rabbitmq_image=rabbitmq:4.3.8-management
bunnymq_image=${1:-bunnymq:compat}
if [ -z "${1:-}" ]; then
	docker build -q -t "$bunnymq_image" ../../.. >/dev/null
fi

out=$(mktemp -d)
trap 'rm -rf "$out"; docker compose down -v >/dev/null 2>&1 || true' EXIT

run() {
	local name=$1 image=$2
	export BROKER_IMAGE=$image
	docker compose down -v >/dev/null 2>&1 || true
	docker compose up -d --wait broker >/dev/null 2>&1
	docker compose run --rm --build client 2>/dev/null | tail -n 1 >"$out/$name.client"
	{
		docker compose exec -T broker rabbitmqctl -q list_queues -p orders name durable | sort
		docker compose exec -T broker rabbitmqctl -q list_exchanges -p orders name type | grep -v '^amq\.' | sort
		docker compose exec -T broker rabbitmqctl -q list_bindings -p orders source_name destination_name routing_key | sort
		docker compose exec -T broker rabbitmqctl -q list_users | sort
		docker compose exec -T broker rabbitmqctl -q list_permissions -p orders | sort
		docker compose exec -T broker rabbitmqctl -q list_topic_permissions -p orders
		docker compose exec -T broker rabbitmqctl -q list_vhost_limits -p orders
		docker compose exec -T broker rabbitmqctl -q list_user_limits --user app
		docker compose exec -T broker rabbitmq-diagnostics -q check_port_connectivity >/dev/null && echo "port connectivity ok"
		docker compose exec -T broker rabbitmq-diagnostics -q check_virtual_hosts
		docker compose exec -T broker rabbitmqctl -q authenticate_user app app-secret
		docker compose exec -T broker rabbitmqctl -q authenticate_user app wrong >/dev/null 2>&1 || echo "wrong password refused"
	} | sed "s/rabbit@rabbit/NODE/g" >"$out/$name.cli"
	cp "$out/$name.client" "$out/$name.client.json"
	docker compose down -v >/dev/null 2>&1
}

run rabbitmq "$rabbitmq_image"
run bunnymq "$bunnymq_image"

status=0
for kind in client cli; do
	if diff -u "$out/rabbitmq.$kind" "$out/bunnymq.$kind"; then
		echo "$kind: identical"
	else
		status=1
	fi
done
if [ -n "${SHOW:-}" ]; then
	python3 -m json.tool "$out/bunnymq.client.json" || cat "$out/bunnymq.client.json"
	cat "$out/bunnymq.cli"
fi
if [ $status -eq 0 ]; then
	echo "BunnyMQ behaved like RabbitMQ with the unmodified compose file."
fi
exit $status
