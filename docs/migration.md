# Migrating from RabbitMQ

BunnyMQ replaces a single RabbitMQ node by changing only the image: it reads
the same `rabbitmq.conf`, `enabled_plugins` and definitions, listens on the
same ports and answers the same command line tools. It does not read
RabbitMQ's data directory, though, so queued messages must be drained or
moved. This guide covers both cases. Every step below is rehearsed by
[`test/migration/run.sh`](../test/migration/run.sh) against RabbitMQ 4.3.8.

## 1. Check that BunnyMQ covers what you use

BunnyMQ clusters replicate metadata and quorum queues, and classic queues
are usable from every node, but streams are not replicated yet. Look
elsewhere if you need:

- stream replication, so a stream survives the loss of a node;
- a cluster mixing RabbitMQ and BunnyMQ nodes (move a cluster by draining
  it, as below);
- static or AMQP 1.0 shovels running on the broker itself (dynamic AMQP
  0-9-1 shovels and federation are supported);
- plugins other than the ones in [compatibility.md](compatibility.md):
  management, Prometheus, MQTT, STOMP, Web MQTT/STOMP, stream, stream
  management, tracing, shovel, federation, the HTTP, cache, OAuth 2 and LDAP
  authentication backends, and the delayed message, consistent hash and event
  exchanges, which are built in.

[compatibility.md](compatibility.md) lists the protocol and API details.
`benchmark/run.sh` runs a FastAPI + Celery application on both brokers and
shows how to check your own application the same way.

## 2. What carries over unchanged

| Item | Notes |
|---|---|
| Image and ports | Swap `rabbitmq:4.x-management` for `ghcr.io/rroblf01/bunnymq`. Ports, the `rabbitmq` user (999) and the `/var/lib/rabbitmq` volume are the same. |
| Configuration | `rabbitmq.conf`, `conf.d/`, `enabled_plugins` and `RABBITMQ_*` variables. [configuration.md](configuration.md) lists the keys BunnyMQ reads; the others are accepted and logged as ignored. |
| Definitions | Users keep their passwords: RabbitMQ's SHA-256, SHA-512 and MD5 hashes are imported as they are. Vhosts, permissions, topic permissions, limits, policies, exchanges, queues and bindings carry over too. |
| Health checks | `rabbitmq-diagnostics -q ping` and the other `rabbitmqctl` and `rabbitmq-diagnostics` commands of a single node. |
| Clients | No change: same URLs, credentials and behaviour. |

Not carried over:

- **Queued messages.** BunnyMQ keeps its data in `bunnymq/` inside the
  volume and ignores RabbitMQ's files. Start BunnyMQ on a new, empty volume
  anyway, and keep RabbitMQ's volume until the migration is done.
- **Stream contents and stored consumer offsets.** The procedures below do not
  move them; consumers of a migrated stream start from the offset they ask
  for.
- **Operator policies.** RabbitMQ leaves them out of definition exports. Set
  them again with `rabbitmqctl set_operator_policy`.

## 3a. Short downtime: drain, then switch

Use this when the publishers can stop for a few minutes.

1. Stop the publishers and let the consumers empty the queues
   (`rabbitmqctl list_queues name messages` shows 0).
2. Export the definitions:
   ```sh
   docker compose exec rabbitmq rabbitmqctl export_definitions /tmp/definitions.json
   docker compose cp rabbitmq:/tmp/definitions.json ./definitions.json
   ```
3. Stop RabbitMQ. In the compose file, change the image and use a new volume.
4. Load the definitions on start, as RabbitMQ does, with
   `load_definitions = /etc/rabbitmq/definitions.json` in `rabbitmq.conf` and
   the file mounted there. Alternatively, import them once the broker is up:
   `rabbitmqctl import_definitions /path/definitions.json`, or
   `POST /api/definitions`.
5. Start BunnyMQ, then the consumers, then the publishers.

## 3b. No downtime: move the messages with a shovel

Use this when queues cannot be drained first. BunnyMQ runs next to RabbitMQ,
and RabbitMQ's own shovel plugin moves the messages over AMQP 0-9-1.

1. Start BunnyMQ next to RabbitMQ, on its own host name and volume.
2. Copy the definitions: export them from RabbitMQ (`GET /api/definitions`)
   and import them into BunnyMQ (`POST /api/definitions`).
3. Enable the shovel on RabbitMQ:
   ```sh
   rabbitmq-plugins enable rabbitmq_shovel rabbitmq_shovel_management
   ```
4. Create one shovel per queue, from RabbitMQ's queue to the same queue on
   BunnyMQ:
   ```sh
   curl -u admin:secret -X PUT -H 'content-type: application/json' \
     http://rabbitmq:15672/api/parameters/shovel/<vhost>/move-orders -d '{"value": {
       "src-protocol": "amqp091", "src-uri": "amqp:///<vhost>", "src-queue": "orders",
       "dest-protocol": "amqp091", "dest-uri": "amqp://user:password@bunnymq/<vhost>",
       "dest-queue": "orders",
       "ack-mode": "on-confirm", "src-delete-after": "never"}}'
   ```
   Some settings matter:
   - **`"ack-mode": "on-confirm"`.** A message leaves RabbitMQ only once
     BunnyMQ has confirmed it.
   - **Queue type on both sides.** Quorum queues need
     `"src-queue-args": {"x-queue-type": "quorum"}` and the same
     `dest-queue-args`, or the shovel fails to declare them.
   - **`"src-delete-after": "never"`.** With `queue-length`, the shovel of a
     quorum queue can stop before its last acknowledgements and leave copies
     of moved messages behind in RabbitMQ.
5. Point the publishers at BunnyMQ. Messages that still reach RabbitMQ
   meanwhile are moved by the shovels.
6. Point the consumers at BunnyMQ.
7. When RabbitMQ's queues stay at 0, delete the shovels
   (`DELETE /api/parameters/shovel/<vhost>/<name>`) and stop RabbitMQ.

Each queue keeps its order, and messages keep their properties and headers.
If a consumer moves before its queue is fully moved, it sees the older
messages after newer ones published to BunnyMQ.

## 4. Check the result

- `rabbitmq-diagnostics -q ping` and `rabbitmq-diagnostics status` on the
  new container.
- `rabbitmqctl list_queues name messages consumers` and the management UI on
  port 15672. BunnyMQ's UI is its own: it covers the same objects and actions,
  laid out differently.
- Your application's own checks; `benchmark/` shows one way to compare both
  brokers with the same compose file.

## Differences you may notice

- BunnyMQ uses much less memory: tens of megabytes where RabbitMQ uses
  hundreds. Alerts with absolute memory thresholds may need adjusting.
- Deprecated features RabbitMQ 4.3 denies by default stay allowed:
  `transient_nonexcl_queues`, `global_qos` and `queue_master_locator`. Their
  status reads `permitted`.
- The definitions export is in RabbitMQ's format, with one difference:
  internal exchanges are exported, with `"internal": true`, so the file can
  be imported back. RabbitMQ leaves them out but keeps their bindings.
- RabbitMQ's `amq.rabbitmq.log` exchange does not exist.

## Going back

BunnyMQ's definitions export imports into RabbitMQ. Messages can move back
the same way, with a shovel running on RabbitMQ whose source is BunnyMQ. This
direction is not rehearsed by the migration test.
