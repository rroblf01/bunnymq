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

Each durable queue has a message store like RabbitMQ's classic queues: a
directory of segment files (`queues/<sha256 of vhost and name>/*.seg`) of about
8 MiB. Persistent messages are appended to the active segment as CRC32C-protected
records holding the ID, enqueue time, expiry, redelivered flag, routing
information, properties and body in a typed binary encoding, so header values
keep their exact AMQP types across restarts. An acknowledgement sets a flag byte
in the record in place; a segment is deleted as soon as every message in it is
acknowledged, so nothing is rewritten and an acknowledgement costs the same for a
short or a long queue. Recovery reads the segments in order, skips flagged
records, truncates a torn tail and deletes empty segments.

Writes go through group commit. Appends land in a per-queue buffer; a single
syncer goroutine writes the buffers of every dirty queue and fsyncs them in
parallel, outside the queue locks, while new publishes accumulate for the next
batch. Publisher confirms (`basic.ack`, in sequence order and coalesced with
`multiple`), `tx.commit-ok` and the acknowledgements of the other protocols are
sent once a message is on disk; the publisher is never blocked waiting for it.
Data nobody waits for (persistent publishes without confirms) is fsynced at
least every 200 ms, as RabbitMQ does, and acknowledgement flags are written in
batches, so most segments are deleted without ever writing them. With
`sync_writes` disabled, data is handed to the operating system without fsync. Streams
are never fsynced before their publishers are confirmed, as in RabbitMQ: each
stream has a writer that packs pending messages into chunks of at most 1 MiB
and appends them to the active segment.

Like RabbitMQ's classic queues, a queue keeps only the head of its backlog in
memory: 2048 ready messages and at most 8 MiB of their bodies. A message
published beyond that window is paged out. A persistent message on a durable
queue is already in the message store, so only its in-memory copy is released;
other messages are first written to the store with a flag that keeps them from
being recovered after a restart (non-durable queues get a temporary store under
`paging/`, emptied on start). The queue keeps a small entry for each paged
message and reads them back in batches, with one read per run of adjacent
records, as they reach the head. Recovery loads only the first window of a
durable queue. A priority queue keeps one FIFO per priority, each paged the
same way; a paged entry remembers its priority. The management API and Prometheus
report `messages_ram` and `messages_paged_out` per queue.

The Go garbage collector is given the memory alarm threshold
(`vm_memory_high_watermark`, 60% of the container's memory by default) as its
soft limit, unless `GOMEMLIMIT` is set, so the heap is collected harder before
the alarm would block publishers. Every 10 seconds BunnyMQ also checks how
much it allocated since the last check: after a busy period (32 MiB or more),
the first quiet check collects the garbage and returns the freed memory to the
operating system at once, as RabbitMQ does by hibernating idle processes,
instead of waiting for the next collection and Go's background scavenger.
Every queue has a byte counter and optional max-length limits.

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

The broker provides at-least-once delivery. A confirmed persistent message
survives a crash (`kill -9` or power loss). A crash before the acknowledgement
flags of consumed messages are written (at most about 200 ms) can cause their
redelivery. A crash before a publisher confirm means the publish may or may not
have happened, which is the same contract as RabbitMQ's publisher confirms.
Clients should use idempotent consumers or application-level deduplication when
exactly-once effects are required.
