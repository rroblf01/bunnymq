# Architecture

BunnyMQ is a single Go binary with no third-party dependencies. A
protocol-neutral broker core owns vhosts, exchanges, queues, bindings and
persistent storage; each protocol adapter translates its wire format to that
core.

```
AMQP 0-9-1 ─┐
AMQP 1.0   ─┤
MQTT       ─┼─▶ protocol adapters ─▶ broker core ─▶ storage
STOMP      ─┤                        (vhosts, queues,  (metadata +
WebSocket  ─┘                         bindings)         queue logs)
```

## Packages

| Package | Responsibility |
| --- | --- |
| `internal/model` | Messages, properties, field tables, queue entries |
| `internal/amqp` | AMQP 0-9-1 frames, methods, properties, server |
| `internal/amqp10` | AMQP 1.0 type system, frames, SASL, links |
| `internal/mqtt` | MQTT 3.1.1/5.0 codec and server |
| `internal/stomp` | STOMP 1.0/1.1/1.2 codec and server |
| `internal/websocket` | Minimal RFC 6455 server |
| `internal/broker` | Vhosts, exchanges, queues, consumers, routing |
| `internal/store` | CRC-protected segmented queue logs and snapshots |
| `internal/auth` | Users, PBKDF2 hashes, vhost permissions |
| `internal/mgmt` | HTTP API, embedded UI, definitions, metrics |
| `internal/config` | JSON plus environment configuration |
| `internal/transport` | Listeners and AMQP protocol detection |
| `cmd/bunnymq` | CLI and process wiring |

## Broker core

Each vhost holds a map of exchanges and queues. An exchange owns a list of
bindings; a binding points at a queue or another exchange. Routing walks the
binding graph with cycle protection and a depth limit. Fanout and direct
exchanges use bindings directly; topic exchanges use a DP wildcard matcher;
headers exchanges compare binding arguments with message headers.

A queue is a mutex-protected deque with a condition variable and one dispatcher
goroutine. The dispatcher waits for a ready consumer and a ready message, pops
the message, assigns it to a consumer, and calls the consumer's protocol sink.
Acknowledgements and prefetch credit wake the dispatcher. Rejected or
unacknowledged deliveries are prepended so order is preserved as closely as AMQP
allows.

Messages are immutable after publish and can be shared by a fanout. Queue
entries carry the redelivered flag and expiry time. The original MQTT topic and
STOMP destination are preserved in headers so cross-protocol consumers do not
lose the source address spelling.

## Storage

Metadata is saved as `meta.json` with an atomic write (`tmp`, `fsync`,
`rename`, directory `fsync`). Queue declarations and bindings trigger a
snapshot.

Durable queues append CRC32C-protected records to a per-queue log. A record
contains an ID, enqueue time, expiry, redelivered flag, JSON metadata and the
body. Acknowledgements are appended as compact ack records. Recovery scans the
log, stops at the first truncated or corrupt record, truncates the tail and
replays the live entries. Logs are compacted by rewriting only live and
unacknowledged entries.

Durable messages (`delivery_mode=2`) on durable queues are fsynced before the
publisher confirm, unless `sync_writes` is disabled. Transient messages stay in
memory. Every queue has a byte counter and optional max-length limits; the
broker never relies on the Go garbage collector alone for backpressure.

## Connections and writers

Each connection has a reader loop and, for AMQP 0-9-1, a single writer goroutine.
Deliveries are assembled into frame batches so a method, content header and body
cannot be interleaved with another delivery on the same connection. Buffers are
bounded; a slow client applies backpressure to its queue consumers instead of
growing memory without limit.

AMQP 0-9-1 and AMQP 1.0 share port 5672. The transport peeks at the eight-byte
protocol header and dispatches to the correct adapter. MQTT and STOMP use their
own listeners. WebSocket listeners perform the RFC 6455 upgrade and then hand
the byte stream to the MQTT or STOMP server.

## Security

- Passwords use PBKDF2-HMAC-SHA256 with per-user salts.
- SASL PLAIN is supported for AMQP 0-9-1 and AMQP 1.0.
- Vhost isolation and configure/write/read regular-expression permissions are
  enforced on declarations, publishes, binds and consumes.
- Frame and message sizes, handshake timeouts, heartbeats and connection
  limits bound resource use.
- The container runs as an unprivileged numeric user on a `scratch` base.

## Concurrency model

- One goroutine per queue dispatcher.
- One goroutine per AMQP connection writer and one per heartbeat timer.
- MQTT and STOMP write directly under a per-connection mutex.
- No global lock is held while writing to a socket.
- The queue lock protects the deque, consumers and unacknowledged map; protocol
  sinks use atomics for credit checks to avoid lock-order inversions.

## Failure model

The broker provides at-least-once delivery. A crash after a persistent message
is fsynced but before its acknowledgement record is fsynced can cause a
redelivery. A crash before a publisher confirm means the publish may or may not
have happened, which is the same contract as RabbitMQ's publisher confirms.
Clients should use idempotent consumers or application-level deduplication when
exactly-once effects are required.
