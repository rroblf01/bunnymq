# Changelog

## Unreleased

Correctness release: every change below was checked against RabbitMQ 4.3.8 with
the differential suite, which now runs 22 AMQP 0-9-1 scenarios.

### Fixed

- Delivery tags now start at 1. Tag 0 made `basic.ack(0, multiple=true)`
  acknowledge every outstanding delivery.
- A channel error no longer closes the whole connection: frames already in
  flight on the closing channel are discarded until `channel.close-ok`.
- Unacknowledged deliveries are requeued when their channel closes. They were
  left unacknowledged in the queue until the broker restarted.
- `basic.cancel` no longer requeues outstanding deliveries; they stay ackable.
- Message TTL expires messages at the head of the queue even when it has no
  consumers, so TTL + dead-letter delay queues work. The lower of the queue and
  per-message TTL applies and `expiration: "0"` is honoured.
- Expired or dropped durable messages are no longer recovered after a restart.
- `x-dead-letter-exchange: ""` dead-letters through the default exchange.
- `x-death` follows RabbitMQ: one entry per queue and reason with an
  incrementing `count`, `original-expiration`, and the `x-first-death-*` and
  `x-last-death-*` headers. Dead-lettered messages carry the dead-letter
  exchange and routing key, and cycles without a rejection are dropped.
- `x-overflow: reject-publish` and `reject-publish-dlx` are implemented;
  rejected publishes are nacked to publishers using confirms (and rejected on
  AMQP 1.0).
- Exclusive queues are locked to their owning connection for consume, get,
  purge, delete and bind (`RESOURCE_LOCKED`).
- Server-named queues keep the durable/exclusive/auto-delete flags requested
  by the client.
- Deleting a missing queue or exchange succeeds, as in RabbitMQ.
- Binding to or from the default exchange is refused with `ACCESS_REFUSED`.
- Permissions are checked like RabbitMQ: bindings need write on the destination
  and read on the source, `queue.purge` needs read, and publishing to the
  default exchange needs write on `amq.default`.
- Transactions now cover `basic.ack`, `basic.nack` and `basic.reject`.
- Policies: only the highest-priority matching policy applies; the queue
  argument wins over the policy, except for limits where the lower value wins.
  `apply-to` accepts `classic_queues`, `quorum_queues` and `streams`. Exchange
  policies no longer modify the declared arguments, which made redeclaration
  fail with `PRECONDITION_FAILED`.
- Redeclaring an exchange or queue without arguments no longer fails when the
  original declaration had an empty argument table.
- Alternate exchanges are followed in a chain.
- `x-max-priority` caps higher message priorities.
- `x-expires` deletes unused queues even when they hold messages, measures idle
  time from the last use and honours policies.
- Auto-delete exchanges are deleted when their last binding goes away, including
  when the bound queue is deleted.
- `queue.unbind`/`exchange.unbind` match binding arguments.
- Headers exchange: binding keys starting with `x-` are ignored, `all-with-x`
  and `any-with-x` are supported, void values match on presence and numbers
  compare by value.
- Concurrent metadata saves can no longer persist an older snapshot.

### Changed

- Only durable queues, exchanges and bindings survive a restart, as in
  RabbitMQ.
- The management API enforces RabbitMQ user tags. Users need a management tag
  to log in; users, permissions and definitions need `administrator`; policy
  changes need `policymaker`. The default user gets `administrator`, also on
  upgrade when no administrator exists.
- `PUT /api/users/{name}` no longer grants permissions and accepts tags as a
  comma-separated string, as in RabbitMQ.

### Added

- `GET /api/users/{name}` and `GET|PUT|DELETE /api/permissions/{vhost}/{user}`.
- Definitions import of RabbitMQ users (`rabbit_password_hashing_sha256`,
  `_sha512`, `_md5`) and permissions.

### Security

- Stored password hashes in an unknown format were compared as plaintext, so an
  imported hash worked as the password. They are now rejected.
- Any authenticated user could use the whole management API, including creating
  administrators.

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
