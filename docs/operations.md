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
| 15692 | Prometheus metrics |
| 15674 | STOMP over WebSocket |
| 15675 | MQTT over WebSocket |
| 25672 | Inter-node traffic, when clustered |

## RabbitMQ command line tools

The binary also answers to RabbitMQ's tool names (the image links them on
`PATH`; `bunnymq rabbitmqctl ...` works too):

```sh
rabbitmqctl list_queues -p orders name messages consumers
rabbitmqctl add_user app secret
rabbitmqctl set_permissions -p orders app ".*" ".*" ".*"
rabbitmqctl export_definitions /tmp/definitions.json
rabbitmq-diagnostics -q ping
rabbitmq-diagnostics check_port_connectivity
rabbitmq-plugins enable rabbitmq_mqtt
rabbitmq-queues rebalance all
```

They talk to the running broker through a unix socket,
`<data_dir>/bunnymq.sock` (mode 0660, override with `BUNNYMQ_CONTROL_SOCKET`),
which serves the management API as a trusted local administrator; no Erlang
cookie or network port is involved. Output, `--formatter json`, `-q`, `-s` and
exit codes follow RabbitMQ (64 usage, 65 data error, 69 node unavailable, 70
internal error, 75 temporary failure). `cluster_status`, `join_cluster` and
`forget_cluster_node` manage a cluster (see
[Clustering](configuration.md#clustering)); `stop_app` and `start_app` are
accepted so RabbitMQ's join procedure works unchanged; `reset`,
`force_reset`, `update_cluster_nodes`, `change_cluster_node_type` and
`rename_cluster_node` are not supported. `rabbitmq-queues` shows and
changes quorum queue members (`quorum_status`, `add_member`,
`delete_member`, `grow`, `shrink`, `rebalance`,
`check_if_node_is_quorum_critical`).

`rabbitmq-plugins` edits `enabled_plugins`; changes apply on restart.

## BunnyMQ CLI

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
- `GET /api/health/checks/alarms` (and `local-alarms`) answers 503 with the
  alarms in effect, like RabbitMQ; `rabbitmq-diagnostics check_alarms` exits
  with code 69 meanwhile.
- `GET /api/overview` returns queue totals, message stats and listeners.

- `GET :15692/metrics` exposes RabbitMQ's `rabbitmq_*` Prometheus metrics, with
  `/metrics/per-object`, `/metrics/detailed` and `/metrics/memory-breakdown`,
  so existing RabbitMQ dashboards and alerts work unchanged.

The Docker image includes `HEALTHCHECK` using `rabbitmq-diagnostics -q ping`.

### Resource alarms

As in RabbitMQ, BunnyMQ checks its resident memory and the free space of the
data directory's disk every second. The memory alarm goes off above
`vm_memory_high_watermark` (0.6 of the container's memory by default), the disk
alarm below `disk_free_limit` (50 MB by default). While an alarm is in effect,
every connection that publishes is blocked after its next publish: the broker
stops reading from it, and AMQP 0-9-1 clients that support it receive
`connection.blocked` ("low on memory", "low on disk") and later
`connection.unblocked`. Consumers keep receiving messages, so queues drain.
The management API shows such connections as `blocked` (`blocking` before
they publish), and alarms appear in `/api/nodes`, the `rabbitmq_alarms_*`
metrics, `rabbitmq-diagnostics alarms` and `status`.

Checks come sooner as free space nears the limit (down to every 100 ms), as
in RabbitMQ, so fast publishers are blocked before the disk fills. If the
disk fills anyway, a durable queue keeps the messages it could not write in
memory and does not confirm them. It refuses new ones, closing the channel
with `INTERNAL_ERROR`. As soon as consumers free space, it writes the pending
messages and confirms them. In the same situation RabbitMQ 4.3 takes the
vhost down.

The thresholds can be changed at runtime with
`rabbitmqctl set_vm_memory_high_watermark <fraction> | absolute <size>` and
`rabbitmqctl set_disk_free_limit <size> | mem_relative <fraction>`; a
watermark of 0 blocks every publisher, as in RabbitMQ.

## Upgrades

1. Stop the old process after it drains.
2. Replace the binary or image.
3. Start it against the same data directory.

Metadata and message stores are versioned and migrated automatically on start:
queue logs written by 1.x releases are converted to the segmented store the
first time their queue is opened. Changes are listed in `CHANGELOG.md`.

## Capacity

- One queue dispatcher goroutine per queue. Thousands of queues are cheap; tens
  of thousands should be benchmarked for your workload.
- A queue keeps at most 2048 ready messages (8 MiB of bodies) in memory and
  pages the rest of its backlog out to disk, so a deep queue costs disk and a
  small in-memory index (about 100 bytes per message). Priority queues keep
  every message in memory.
- A stream keeps one record of its index in memory for every chunk it holds
  (about 90 bytes, and up to 300 bytes of resident memory counting the
  allocator's slack), and a publisher that confirms each message before it
  sends the next makes a chunk of every message. A stream without retention
  therefore costs memory in proportion to its size: 740 000 such messages
  made each node of a three-node cluster 150 MiB larger in the soak test.
  Set `x-max-length-bytes` or `x-max-age` on a stream that lives long, and
  publish in batches (a chunk then holds many messages) where you can.
- `max_length`, `max_length_bytes` and `sync_writes` are the main knobs for
  predictable resource use.
- Use per-consumer prefetch to bound in-flight deliveries on slow consumers.
