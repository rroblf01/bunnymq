# Compatibility

BunnyMQ speaks four protocols over one shared exchange/queue model. The goal is
drop-in compatibility with a single RabbitMQ node for applications using these
protocols, not compatibility with RabbitMQ's clustering, federation or plugin
ecosystem.

## Protocol matrix

| Area | Status |
| --- | --- |
| AMQP 0-9-1 wire protocol | Implemented |
| AMQP 1.0 core (open/begin/attach/flow/transfer/disposition/detach/end/close) | Implemented |
| AMQP 1.0 SASL PLAIN | Implemented |
| MQTT 3.1.1 | Implemented |
| MQTT 5.0 (properties, reason codes, sessions, retained, shared subscriptions) | Implemented |
| STOMP 1.0/1.1/1.2 | Implemented |
| Web-STOMP and Web-MQTT | Implemented |
| TLS for AMQP and WebSocket | Implemented |
| Management HTTP API and UI | Implemented (subset) |
| Definitions export/import | Implemented |
| Prometheus text metrics | Implemented |

## AMQP 0-9-1

Implemented:

- Connection negotiation, `channel_max`, `frame_max`, heartbeats, SASL
  `PLAIN`/`AMQPLAIN`.
- Channels, `channel.flow`, channel and connection errors with AMQP reply
  codes.
- Default exchange and `amq.direct`, `amq.fanout`, `amq.topic`,
  `amq.headers`, `amq.match`.
- Direct, fanout, topic and headers routing; exchange-to-exchange bindings;
  alternate exchanges; internal exchanges.
- Queue declare/bind/unbind/purge/delete, passive declarations, durable,
  exclusive, auto-delete and server-generated queue names.
- Publish, consume, get, ack, nack, reject, recover and recover-async.
- Per-consumer and channel-wide QoS/prefetch.
- Publisher confirms (`confirm.select` plus `basic.ack`/`basic.nack`).
- Transactions (`tx.select`, `tx.commit`, `tx.rollback`).
- Mandatory publishes with `basic.return`.
- Message and queue TTL (the lower of both applies, `expiration: "0"` is
  honoured), expired at the head of the queue even without consumers.
- Dead-letter exchanges, including the default exchange (`""`), dead-letter
  routing keys and RabbitMQ's `x-death` format: one entry per queue and reason
  with an incrementing `count`, `original-expiration`, and the
  `x-first-death-*`/`x-last-death-*` headers. Dead-letter cycles without a
  rejection are dropped, as in RabbitMQ.
- `x-max-length`/`x-max-length-bytes` with `x-overflow` `drop-head`,
  `reject-publish` (publisher confirms receive `basic.nack`) and
  `reject-publish-dlx`; `x-max-priority` (higher priorities are capped);
  `x-expires` (an unused queue is deleted even if it holds messages);
  single-active-consumer.
- RabbitMQ-style policies (`pattern`, `apply-to` including `classic_queues`/
  `quorum_queues`/`streams`, `priority`, `definition`). As in RabbitMQ only the
  highest-priority matching policy applies; for limits (`message-ttl`,
  `expires`, `max-length`, `max-length-bytes`) the lower of the argument and
  the policy wins, otherwise the queue argument wins.
- Exclusive queues are locked to their connection (`RESOURCE_LOCKED`) for
  consume, get, purge, delete and bind. Server-named queues keep the flags the
  client asked for. Deleting a missing queue or exchange succeeds.
- Delivery tags start at 1. A channel error closes only the channel; frames
  already in flight are discarded until `channel.close-ok`. Unacknowledged
  deliveries are requeued when their channel closes and stay ackable after
  `basic.cancel`.
- Transactions cover publishes and acknowledgements (`basic.ack`/`nack`/
  `reject` take effect on `tx.commit`).
- Only durable queues, exchanges and bindings survive a restart.
- Vhosts, users, permissions (configure/write/read regular expressions, checked
  like RabbitMQ: bindings need write on the destination and read on the source,
  purge needs read, publishing to the default exchange needs write on
  `amq.default`) and loopback-restricted accounts.
- TLS 1.2/1.3, heartbeats and graceful shutdown.

Known limitations:

- `basic.qos` with a non-zero `prefetch-size` is rejected with
  `NOT_IMPLEMENTED`, matching RabbitMQ.
- `immediate` publishes are rejected with `NOT_IMPLEMENTED`, matching modern
  RabbitMQ.
- Quorum and stream queue types are accepted only where they can be represented
  as classic single-node queues. There is no Raft replication or stream offset
  support.
- `channel.flow` pauses/resumes delivery but is otherwise a compatibility shim.
- `x-queue-mode=lazy` is accepted but messages are still kept in memory.
- Non-durable, non-exclusive queues are accepted. RabbitMQ 4.x refuses them by
  default (`transient_nonexcl_queues` deprecated feature); BunnyMQ keeps the
  permissive RabbitMQ 3.x behaviour so applications from either version work.

## AMQP 1.0

Implemented:

- AMQP 1.0 and SASL protocol headers, SASL PLAIN.
- Open/close, begin/end, attach/detach, flow, transfer and disposition.
- Sender and receiver links with credit-based flow control.
- Delivery settlement (accepted/rejected/released/modified).
- Source/target addresses: RabbitMQ v2 `/queues/name`,
  `/exchanges/name/key`, plus `queue://name`, `exchange://name/key`,
  `topic://name`, `/queue/name`, and plain queue names.
- Message sections: header, properties, application-properties, data,
  amqp-value and amqp-sequence (incoming).
- Message property and application-property conversion to/from the BunnyMQ
  message model.

Known limitations:

- No link resumption, no AMQP 1.0 transactions and no delivery annotations
  beyond what is needed to move messages. AMQP 1.0 transactions are an explicit
  v1.0 non-goal; see [`v1-scope.md`](v1-scope.md).
- Address formats follow RabbitMQ v2 (`/queues/...`, `/exchanges/...`) and
  retain the legacy v1 forms for compatibility with earlier BunnyMQ releases.

## MQTT

Implemented:

- MQTT 3.1.1 and MQTT 5.0 CONNECT/CONNACK.
- QoS 0, 1 and 2 (inbound duplicate suppression for QoS 2, outbound
  PUBREC/PUBREL/PUBCOMP flow).
- SUBSCRIBE/UNSUBSCRIBE, shared subscriptions (`$share/group/filter`), topic
  wildcards `+` and `#`.
- Retained messages, will messages and keep-alive.
- Clean and persistent sessions, session expiry, topic aliases and user
  properties for MQTT 5.
- MQTT-over-WebSocket on port 15675.

MQTT topics are mapped to AMQP topic-exchange routing keys by replacing `/`
with `.` and `+` with `*`. The original MQTT topic is preserved in the
`x-mqtt-topic` header so consumers see the original spelling.

Known limitations:

- MQTT 3.1 (`MQIsdp`) is not accepted.
- All standard MQTT 5 property identifiers are parsed and user properties are
  preserved. Server-generated packets emit the interoperable subset (reason
  codes, assigned client identifier and empty property blocks); exhaustive
  optional server capability advertisement is an explicit v1.0 non-goal. See
  [`v1-scope.md`](v1-scope.md).
- Retained messages are stored in memory and are not replicated.

## STOMP

Implemented:

- STOMP 1.0/1.1/1.2 CONNECT/STOMP and CONNECTED.
- SEND, SUBSCRIBE, UNSUBSCRIBE, ACK, NACK, BEGIN, COMMIT, ABORT, DISCONNECT.
- `auto`, `client` and `client-individual` acknowledgement modes.
- Receipts, heart-beats, content-length and header escaping.
- Destinations `/queue/...`, `/topic/...`, `/exchange/.../...`, `/amq/queue/...`.
- STOMP-over-WebSocket on port 15674.

STOMP topic destinations are mapped to AMQP routing keys by replacing `/` with
`.`. The original destination is preserved in the `x-stomp-destination` header.

Known limitations:

- STOMP transactions cover SEND and ACK/NACK operations.
- Durable STOMP subscriptions are supported only through the `durable` and
  `auto-delete` headers on queues that map directly to queues.

## Management API

Implemented endpoints include:

- `GET /api/overview`, `/api/connections`, `/api/channels`, `/api/nodes`
- `GET /api/exchanges`, `/api/queues`, `/api/bindings`
- `GET|DELETE /api/queues/{vhost}/{name}`
- `POST /api/queues/{vhost}/{name}/get`
- `DELETE /api/queues/{vhost}/{name}/contents`
- `GET|POST /api/definitions`
- `GET /api/health/checks/alarms`, `/api/whoami`, `/api/policies`
- `GET /api/users`, `GET|PUT|DELETE /api/users/{name}` (password, or
  `password_hash` with `hashing_algorithm`; tags as a comma-separated string or
  a list; never changes permissions)
- `GET /api/permissions`, `GET|PUT|DELETE /api/permissions/{vhost}/{user}`
- `GET /metrics`, `/healthz`, `/readyz`

Access follows RabbitMQ's user tags: a user needs `management`, `monitoring`,
`policymaker` or `administrator` to use the API; users, permissions and
definitions need `administrator`; policy changes need `policymaker`. The
default user is created with the `administrator` tag.

Definitions import accepts RabbitMQ exports, including users hashed with
`rabbit_password_hashing_sha256`, `_sha512` or `_md5`, and their permissions.

The vhost component in queue paths uses `%2F` for the default vhost, as in
RabbitMQ.

## Not implemented

- Clustering, mirrors, quorum queues with Raft, stream queues.
- Federation and shovel.
- OAuth, LDAP and external identity providers.
- Arbitrary RabbitMQ plugins.
- AMQP 0-10 and MQTT 3.1.
- Full `rabbitmqctl` or Erlang distribution compatibility.

These are intentionally outside the single-node compatibility contract.

## Differential testing

`test/compat/differential/` starts BunnyMQ and RabbitMQ 4.3.8 (management, MQTT
and STOMP plugins enabled), runs the same AMQP 0-9-1, MQTT, STOMP and AMQP 1.0
scenarios against both brokers, and compares normalized message metadata and
bodies. See [`../test/compat/README.md`](../test/compat/README.md).

## Tested clients

The repository's integration tests are dependency-free. Real-client checks have
been run with:

- `github.com/rabbitmq/amqp091-go` v1.10.0
- Python `pika` 1.3.2
- Python `paho-mqtt` 2.1.0
- Python `stomp.py` 8.1.0
- Node `rhea` 3.0.1 (AMQP 1.0, with and without SASL)
