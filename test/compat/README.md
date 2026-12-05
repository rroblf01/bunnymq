# Real-client compatibility suite

This directory runs the broker against real client libraries. The clients are
installed in containers and are never part of the Go module.

```sh
docker compose -f test/compat/compose.yaml up --build
```

Or run one client at a time:

```sh
docker compose -f test/compat/compose.yaml up -d --build bunnymq
docker compose -f test/compat/compose.yaml run --rm pika
docker compose -f test/compat/compose.yaml run --rm paho
docker compose -f test/compat/compose.yaml run --rm stomp
docker compose -f test/compat/compose.yaml run --rm rhea
docker compose -f test/compat/compose.yaml run --rm web
docker compose -f test/compat/compose.yaml down -v
```

The suite covers AMQP 0-9-1 (pika), MQTT (paho-mqtt), STOMP (stomp.py), AMQP 1.0
(rhea) and the WebSocket variants (ws + mqtt).

## Differential suite against RabbitMQ 4.x

`differential/compose.yaml` starts BunnyMQ and RabbitMQ 4.3.8 with the MQTT and
STOMP plugins enabled. The clients execute the same scenario against both
brokers and compare normalized results.

```sh
docker compose -f test/compat/differential/compose.yaml up -d --build bunnymq rabbitmq
docker compose -f test/compat/differential/compose.yaml run --rm pika-diff
docker compose -f test/compat/differential/compose.yaml run --rm paho-diff
docker compose -f test/compat/differential/compose.yaml run --rm stomp-diff
docker compose -f test/compat/differential/compose.yaml run --rm rhea-diff
docker compose -f test/compat/differential/compose.yaml down -v
```
