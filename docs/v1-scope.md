# v1.0 scope contract

BunnyMQ v1.0 is a single-node, multi-protocol broker with RabbitMQ-compatible
exchange and queue semantics. This document is the explicit scope of the v1.0
release. It exists so compatibility claims are testable instead of implied by
the size of RabbitMQ's plugin ecosystem.

## In scope

- AMQP 0-9-1: connection/channel lifecycle, heartbeats, direct/fanout/topic/
  headers exchanges, default exchange, queue declarations, bindings, publish/
  consume/get, ack/nack/reject/recover, QoS, publisher confirms, transactions,
  mandatory returns, TTL, dead-lettering, priorities, max-length, policies,
  vhosts, permissions and TLS.
- AMQP 1.0: SASL PLAIN, open/begin/attach/flow/transfer/disposition/detach/
  end/close, sender and receiver links, link credit, settlement, message
  sections, `/queues/...` and `/exchanges/...` address format v2, and the
  legacy `/queue/...` style accepted by earlier BunnyMQ releases.
- MQTT 3.1.1 and 5.0: CONNECT/CONNACK, QoS 0/1/2, subscriptions and shared
  subscriptions, retained messages, wills, keep-alive, clean and persistent
  sessions, session expiry, topic aliases, user properties, and WebSocket.
- STOMP 1.0/1.1/1.2: SEND, SUBSCRIBE, UNSUBSCRIBE, ACK, NACK, BEGIN, COMMIT,
  ABORT, receipts, heart-beats and WebSocket. Transactions cover SEND and
  ACK/NACK.
- Management HTTP API and UI, definitions export/import, metrics and health
  endpoints.
- Durable queue logs with CRC32C, crash recovery, compaction and metadata
  snapshots.

## Explicit non-goals

These are not part of the v1.0 contract. They are listed here so applications
can make an informed decision instead of assuming plugin parity.

- Clustering, replicated queues and quorum queues with Raft (stream queues
  and the stream protocol run on a single node).
- Arbitrary RabbitMQ plugins (dynamic shovels arrived in v1.6 and
  federation in v1.7).
- AMQP 0-10, MQTT 3.1 (`MQIsdp`) and Web-STOMP/Web-MQTT protocol extensions
  beyond the WebSocket transport.
- AMQP 1.0 transactions and link resumption. BunnyMQ implements the AMQP 1.0
  messaging and settlement model, not the transaction coordinator.
- Exhaustive server-generated MQTT 5 property echo. BunnyMQ parses every
  standard MQTT 5 property identifier it receives, preserves user properties
  and emits the properties RabbitMQ does (reason codes, assigned client
  identifier and RabbitMQ's CONNACK capabilities). It does not implement
  server-side request/response correlation or subscription identifiers on
  outgoing publishes.
- MQTT retained-message replication and cross-node session ownership.
- OAuth, LDAP or external identity providers.

## Compatibility method

The compatibility suite runs real client libraries against BunnyMQ and, for the
differential suite, against RabbitMQ 4.3.8 with the MQTT and STOMP plugins
enabled. The same scenario is executed on both brokers and normalized results
are compared. See `test/compat/differential/`.

This is a behavioral contract, not a claim that BunnyMQ embeds RabbitMQ or its
plugins. The implementation is independent Go code under the MIT license.
