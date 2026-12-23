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
docker compose -f test/compat/compose.yaml run --rm rstream
docker compose -f test/compat/compose.yaml run --rm stream-java
docker compose -f test/compat/compose.yaml run --rm rhea
docker compose -f test/compat/compose.yaml run --rm web
docker compose -f test/compat/compose.yaml run --rm ui
docker compose -f test/compat/compose.yaml down -v
```

The suite covers AMQP 0-9-1 (pika), MQTT (paho-mqtt), STOMP (stomp.py), the
stream protocol (rstream: streams, stored offsets and a super stream; RabbitMQ's
Java stream client through stream-perf-test: publish, consume and delete under
load), AMQP 1.0
(rhea), the WebSocket variants (ws + mqtt) and the management UI (Playwright
with headless Chromium: every page and form, failing on any JavaScript error;
set `SHOTS` to a mounted directory to keep screenshots).

## Differential suite against RabbitMQ 4.x

`differential/compose.yaml` starts BunnyMQ and RabbitMQ 4.3.8 with the MQTT,
STOMP, stream, consistent hash exchange and event exchange plugins enabled. The clients execute the same scenario against both
brokers and compare normalized results.

```sh
docker compose -f test/compat/differential/compose.yaml up -d --build bunnymq rabbitmq
docker compose -f test/compat/differential/compose.yaml run --rm pika-diff
docker compose -f test/compat/differential/compose.yaml run --rm paho-diff
docker compose -f test/compat/differential/compose.yaml run --rm mqtt-diff
docker compose -f test/compat/differential/compose.yaml run --rm limits-diff
docker compose -f test/compat/differential/compose.yaml run --rm stomp-diff
docker compose -f test/compat/differential/compose.yaml run --rm streams-diff
docker compose -f test/compat/differential/compose.yaml run --rm stream-proto-diff
docker compose -f test/compat/differential/compose.yaml run --rm rhea-diff
docker compose -f test/compat/differential/compose.yaml run --rm amqp10-diff
docker compose -f test/compat/differential/compose.yaml run --rm http-diff
docker compose -f test/compat/differential/compose.yaml run --rm exchanges-diff
docker compose -f test/compat/differential/compose.yaml run --rm auth-diff
docker compose -f test/compat/differential/compose.yaml run --rm oauth-diff
docker compose -f test/compat/differential/compose.yaml run --rm ldap-diff
docker compose -f test/compat/differential/compose.yaml up -d --build rabbitmq-delayed
docker compose -f test/compat/differential/compose.yaml run --rm delayed-diff
docker compose -f test/compat/differential/compose.yaml down -v
```

Both brokers read the same `rabbitmq/rabbitmq.conf` and `enabled_plugins`.
`http-diff` exercises the management API (vhosts, exchanges, queues, bindings,
publish/get, users, permissions, policies and operator policies, deprecated
features, health checks, definitions) and compares the
status code and the normalized body of every response. `amqp10-diff` uses
RabbitMQ's AMQP 1.0 Python client (`rabbitmq-amqp-python-client`) for the
`/management` node, v2 addresses, publish and consumer outcomes, large and
pre-settled messages, stream consumers and AMQP 0-9-1 interoperability. `mqtt-diff` uses paho-mqtt and pika for MQTT 5 property forwarding, MQTT 3.1.1
subscribers, MQTT/AMQP 0-9-1 conversion in both directions and retained
messages (exact matching, QoS, clearing, expiry), and raw packets for QoS 2
handling, CONNACK properties, session queues, session takeover, subscription identifiers and options,
redelivery on resume and resource
permissions. `limits-diff` covers vhost and user limits and topic permissions: the
management endpoints and their validation errors, the refusals over AMQP 0-9-1
and MQTT, and definitions export and import. `streams-diff` covers stream
queues with pika and raw STOMP frames: declaration errors, unsupported
operations, offsets, credit, filtering, retention and management.
`stream-proto-diff` drives the stream protocol (port 5552) with raw frames:
the handshake and errors, `Create`/`Delete` and their arguments, publishing,
confirms and deduplication, subscriptions (offset specifications, credit,
`Deliver` v2, metadata updates), stored offsets and statistics, filtering,
conversion to and from AMQP 0-9-1, single active consumers, super streams
and the stream management API (connections, publishers and consumers).
`exchanges-diff` covers the `x-consistent-hash` (same queue for every routing
key, header and property, weights, rebinding and errors), `x-modulus-hash` and
`x-local-random` exchanges, `CC`/`BCC` routing, the firehose tracer's trace
messages and the event exchange's events and headers.
`auth-diff` configures both brokers with `auth_backends` (HTTP backend served by
a small Python server, cache, internal) and compares logins, vhost, resource
and topic checks, the per-channel permission cache and the management API over
AMQP 0-9-1, MQTT and STOMP. `oauth-diff` signs JWTs with generated keys and
compares logins, scope permissions, token expiry and `update-secret`.
`ldap-diff` runs OpenLDAP with users, nested groups, vhost and topic entries and
compares tags, LDAP queries, refusals and evaluation errors.
`stomp-diff` sends raw frames and compares MESSAGE headers, SEND conversion
to AMQP 0-9-1 properties, refused SENDs and destinations. `delayed-diff` compares
the delayed message exchange against `rabbitmq-delayed`: RabbitMQ 4.2 with the
`rabbitmq_delayed_message_exchange` 4.2.0 plugin, which does not load on 4.3.

## Drop-in test

`dropin/run.sh` builds the BunnyMQ image and starts `dropin/compose.yaml` twice,
changing only `BROKER_IMAGE`: first `rabbitmq:4.3.8-management`, then BunnyMQ.
The compose file mounts a `rabbitmq.conf`, `enabled_plugins` and a definitions
file, as a real deployment would. A pika client then exercises the imported
topology, policies and users, and `rabbitmqctl`/`rabbitmq-diagnostics` list the
broker state; both outputs must be identical.

```sh
test/compat/dropin/run.sh                # builds bunnymq:compat
SHOW=1 test/compat/dropin/run.sh my:tag  # an existing image, printing results
```

## Cluster test

`../cluster/run.sh` starts a 3-node RabbitMQ 4.3.8 cluster, then a 3-node
BunnyMQ cluster, and plays the same scenario on each: queues declared on one
node and used from the others, a stopped node and its return, and a lost
majority. It compares what the clients and the management API observed.

```sh
test/cluster/run.sh                               # builds bunnymq:cluster-test
BUNNYMQ_IMAGE=my:tag test/cluster/run.sh          # an existing image
```

## Chaos test

`../chaos/run.sh` runs a 3-node BunnyMQ cluster under a workload of six
publishers with confirms (a quorum queue and a durable classic queue),
consumers that acknowledge, and exchange declares through random nodes.
Meanwhile it cuts nodes off from their peers while they keep serving their
clients, freezes one (`docker pause`), kills nodes with `SIGKILL`, one and
then two at once, and combines a partition with a kill. Once the cluster is
healed it checks that every confirmed message was consumed, that nothing was
consumed that was never published, and that every node lists the same
exchanges, queues and quorum queue members. It takes about ten minutes.

```sh
test/chaos/run.sh                        # builds bunnymq:chaos-test
KEEP=1 test/chaos/run.sh                 # leaves the cluster up if a check fails
BUNNYMQ_IMAGE=my:tag test/chaos/run.sh   # an existing image
CHAOS_ROUNDS=12 test/chaos/run.sh        # a soak: the faults 12 times (about 75 minutes)
```

## Memory test

`../memory/run.sh` runs a 3-node BunnyMQ cluster whose nodes may use 256 MiB
each (`MEM_LIMIT`) and puts a backlog of 100000 messages of 10 KiB (about
1 GiB, `TOTAL`) in a quorum queue, with confirms. Halfway through it kills a
node, which has to catch up on the rest when it comes back; before the
backlog is consumed it kills the queue's leader. Every message must come
back with its body, no node may run out of memory, and it prints each
node's peak memory.

```sh
test/memory/run.sh                       # builds bunnymq:memory-test
KEEP=1 TOTAL=20000 test/memory/run.sh    # smaller; leaves the cluster up if a check fails
```

With `CHAOS_ROUNDS` of 3 or more it also samples each node's memory every 30
seconds and fails if the peak of the last round is far above the second's
(`memreport.py`; the stream's index, which the test never trims, is allowed
for). A soak of 12 rounds found two bugs a single round did not: a quorum queue
that confirmed a message its leader could not commit, and a stream member
left with a short snapshot image. The `soak` workflow runs it on GitHub.
