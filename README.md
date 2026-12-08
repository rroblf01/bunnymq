# BunnyMQ

BunnyMQ is a lightweight, multi-protocol message broker written in Go with **zero
third-party dependencies**. It implements the RabbitMQ exchange/queue model and
speaks AMQP 0-9-1, AMQP 1.0, MQTT 3.1.1/5.0 and STOMP 1.0/1.1/1.2, including
their WebSocket variants.

The project is designed for small memory footprints, fast delivery and a tiny
static container image. It is a from-scratch implementation based on the public
protocol specifications and on observed RabbitMQ behaviour; it does not contain
RabbitMQ source code.

## Status

BunnyMQ is at the `v1.0.0` milestone: a working single-node broker with durable
queues, publisher confirms, management API/UI, TLS and adapters for AMQP 0-9-1,
AMQP 1.0, MQTT 3.1.1/5.0 and STOMP. AMQP and WebSocket listeners share the same
exchange/queue core, so a message published by MQTT can be consumed by AMQP and
vice versa.

Real-client checks have been run with `amqp091-go`, Python `pika`, Python
`paho-mqtt`, Python `stomp.py`, Node `rhea` and WebSocket clients for STOMP and
MQTT. See
[`docs/compatibility.md`](docs/compatibility.md) for the supported feature
matrix, address mappings and known limitations. Clustering, quorum replication,
federation/shovel and arbitrary RabbitMQ plugins are intentionally outside the
single-node contract.

## Quick start

### Docker

```sh
docker run --rm -p 5672:5672 -p 15672:15672 -p 15692:15692 \
  -v rabbitmq-data:/var/lib/rabbitmq \
  ghcr.io/rroblf01/bunnymq:1.0.0
```

The AMQP endpoint is `amqp://guest:guest@localhost:5672/` and the management UI
is available at <http://localhost:15672> with the same credentials. Prometheus
metrics are served at <http://localhost:15692/metrics>.

The image is laid out like the official `rabbitmq` image, so an existing
deployment only changes its `image:`. It reads `/etc/rabbitmq/rabbitmq.conf`,
`conf.d/*.conf`, `enabled_plugins` and the `RABBITMQ_*` variables, keeps its
data under the `/var/lib/rabbitmq` volume, runs as the `rabbitmq` user
(uid 999), and ships `rabbitmqctl`, `rabbitmq-diagnostics`, `rabbitmq-plugins`,
`rabbitmq-queues` and `rabbitmq-upgrade` for scripts, health checks and
`docker exec`.

### From source

```sh
go build -o bunnymq ./cmd/bunnymq
./bunnymq serve
```

### Docker Compose

```sh
docker compose up --build
```

## Configuration

BunnyMQ reads a JSON configuration file (`--config bunnymq.json`) and supports
environment overrides:

| Variable | Default | Description |
| --- | --- | --- |
| `BUNNYMQ_AMQP_LISTEN` | `0.0.0.0:5672` | AMQP 0-9-1/1.0 listener |
| `BUNNYMQ_MQTT_LISTEN` | `0.0.0.0:1883` | MQTT listener |
| `BUNNYMQ_MQTT_TLS_LISTEN` | `0.0.0.0:8883` | MQTT TLS listener |
| `BUNNYMQ_STOMP_LISTEN` | `0.0.0.0:61613` | STOMP listener |
| `BUNNYMQ_STOMP_TLS_LISTEN` | `0.0.0.0:61614` | STOMP TLS listener |
| `BUNNYMQ_MGMT_LISTEN` | `0.0.0.0:15672` | Management HTTP listener |
| `BUNNYMQ_DATA_DIR` | `./data` (`/var/lib/rabbitmq/bunnymq` in the image) | Persistent data directory |
| `BUNNYMQ_DEFAULT_USER` | `guest` | Default user |
| `BUNNYMQ_DEFAULT_PASS` | `guest` | Default password |
| `BUNNYMQ_DEFAULT_VHOST` | `/` | Default virtual host |
| `BUNNYMQ_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |

RabbitMQ's `rabbitmq.conf` keys and `RABBITMQ_*` variables are read too; see
[`docs/configuration.md`](docs/configuration.md) for the full reference and the
precedence rules.

## Architecture

```
AMQP 0-9-1 ─┐
AMQP 1.0   ─┤
MQTT       ─┼─▶ protocol adapters ─▶ broker core ─▶ durable storage
STOMP      ─┤                        (vhosts, exchanges,
WebSocket  ─┘                         queues, bindings)
```

All protocols share the same exchanges, queues, bindings, policies and
management surface, so messages can flow from an MQTT publisher to an AMQP
consumer, for example.

## Performance snapshot

`make perf` runs RabbitMQ's own load generator, PerfTest, against BunnyMQ and
RabbitMQ 4.3.8 with the same scenarios and 4 CPUs each. On a 12-core development
machine with an NVMe disk, 1 KB messages:

| Scenario | BunnyMQ | RabbitMQ 4.3.8 |
| --- | --- | --- |
| Transient, 1 producer / 1 consumer | 107k msg/s, 95 µs | 92k msg/s, 6 ms |
| Persistent with confirms, 1 / 1 | 59k msg/s, 145 µs | 46k msg/s, 1.7 ms |
| Persistent with confirms, 4 queues, 4 / 4 | 122k msg/s | 70k msg/s |
| Fill a 300k persistent backlog | 65k msg/s | 41k msg/s |
| Drain it | 135k msg/s | 60k msg/s |
| Memory, idle | 5.5 MiB | 159 MiB |
| Memory with the 300k backlog queued | 118 MiB | 202 MiB |

Latencies are consumer medians. Persistent scenarios depend on the disk's fsync
latency and vary between runs. The image is under 10 MB. These numbers are a
starting point, not a guarantee: run `test/perf/run.sh` on the hardware and
workload you care about.

## Development

Requirements: Go 1.27+ and Docker (optional).

```sh
make test        # unit tests
make race        # tests with the race detector
make fuzz        # short fuzzing run
make image       # build the scratch image
make compat      # real-client compatibility suite (Docker)
```

BunnyMQ has no Go module dependencies. Any third-party client used for
compatibility testing runs inside a container and is never linked into the
broker.

## License

MIT. See [`LICENSE`](LICENSE).

RabbitMQ is a trademark of Broadcom Inc. BunnyMQ is an independent project and
is not affiliated with or endorsed by Broadcom.
