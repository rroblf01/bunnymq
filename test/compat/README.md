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
