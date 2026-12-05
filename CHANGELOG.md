# Changelog

## v1.0.0

- Add RabbitMQ 4.3.8 differential compatibility tests for AMQP 0-9-1, MQTT,
  STOMP and AMQP 1.0.
- Add AMQP 1.0 address format v2 (`/queues/...`, `/exchanges/...`).
- Add protocol-specific MQTT sessions, STOMP subscriptions and AMQP 1.0 links
  to the management API and UI.
- Implement transactional STOMP ACK/NACK.
- Add management API queue declaration (`PUT /api/queues/...`).
- Publish the explicit v1.0 scope and non-goals contract.

## v0.1.2

- Add RabbitMQ-style policies with `pattern`, `apply-to`, `priority` and
  `definition`, including management CRUD and definitions import/export.
- Re-apply policies to existing queues when they change.

## v0.1.1

- Reject `x-queue-type=stream` explicitly and validate priority limits.
- Delete STOMP exclusive queues when their connection closes.
- Correct publisher-statistics accounting.
- Add Web-STOMP/Web-MQTT compatibility checks and MQTT/STOMP TLS listeners.

## v0.1.0

Initial implementation.

- AMQP 0-9-1 broker with direct, fanout, topic and headers exchanges.
- Durable queues with CRC-protected segmented logs and crash recovery.
- Publisher confirms, transactions, QoS/prefetch and mandatory returns.
- TTL, dead-lettering, priorities, max-length and queue policies.
- Vhosts, users and regular-expression permissions.
- AMQP 1.0, MQTT 3.1.1/5.0 and STOMP 1.0/1.1/1.2 adapters.
- Web-STOMP and Web-MQTT over RFC 6455.
- Management HTTP API, embedded UI, definitions import/export and metrics.
- Static `scratch` Docker image published to GHCR.
- Dependency-free Go module.
