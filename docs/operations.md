# Operations

## Start

```sh
bunnymq serve --config /etc/bunnymq/config.json
```

The process logs JSON to stdout. `SIGINT` and `SIGTERM` trigger a graceful
shutdown: listeners close, management HTTP stops, queues flush and the metadata
snapshot is written.

## Ports

| Port | Protocol |
| --- | --- |
| 5672 | AMQP 0-9-1 and AMQP 1.0 |
| 5671 | AMQP over TLS (when a certificate is configured) |
| 1883 | MQTT |
| 8883 | MQTT over TLS (when a certificate is configured) |
| 61613 | STOMP |
| 61614 | STOMP over TLS (when a certificate is configured) |
| 15672 | Management UI and HTTP API |
| 15674 | STOMP over WebSocket |
| 15675 | MQTT over WebSocket |

## CLI

```sh
bunnymq version
bunnymq healthcheck
bunnymq user list
bunnymq user add app secret /
bunnymq user passwd app new-secret
bunnymq user delete app
bunnymq definitions export definitions.json
bunnymq definitions import definitions.json
```

`user` and `definitions` commands use the default configuration and data
directory. Set `BUNNYMQ_DATA_DIR` (and other environment variables) before
running them.

## Backups

Stop the process or take a filesystem snapshot of the data directory. The
directory contains `meta.json`, `users.json` and the `queues/` logs. Copying a
live directory without a snapshot can capture a partially written log; recovery
will still discard only the incomplete tail, but a snapshot is safer.

A metadata-only export is available through `GET /api/definitions` or
`bunnymq definitions export`. It does not include queued message bodies.

## Monitoring

- `GET /metrics` exposes Prometheus text metrics: connections, publish/deliver/
  ack counters and per-queue ready depth.
- `GET /healthz` and `/readyz` return `ok` for liveness and readiness probes.
- `GET /api/health/checks/alarms` returns the management alarm status.
- `GET /api/overview` returns queue totals, message stats and listeners.

The Docker image includes `HEALTHCHECK` using `bunnymq healthcheck`.

## Upgrades

1. Stop the old process after it drains.
2. Replace the binary or image.
3. Start it against the same data directory.

Metadata and queue logs are versioned. The current format is version 1; future
versions will document migration steps in `CHANGELOG.md`.

## Capacity

- One queue dispatcher goroutine per queue. Thousands of queues are cheap; tens
  of thousands should be benchmarked for your workload.
- Durable messages consume disk and a small in-memory index; transient messages
  consume memory.
- `max_length`, `max_length_bytes` and `sync_writes` are the main knobs for
  predictable resource use.
- Use per-consumer prefetch to bound in-flight deliveries on slow consumers.
