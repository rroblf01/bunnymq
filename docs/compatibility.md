# Compatibility

BunnyMQ speaks five protocols over one shared exchange/queue model. The goal is
drop-in compatibility with RabbitMQ for applications using these protocols,
on one node or a cluster of BunnyMQ nodes, not with RabbitMQ's plugin
ecosystem.
Dynamic shovels and federation are built in.

## Protocol matrix

| Area | Status |
| --- | --- |
| AMQP 0-9-1 wire protocol | Implemented |
| AMQP 1.0 (RabbitMQ 4 native: v2 addresses, `/management` node, outcomes, flow control) | Implemented |
| AMQP 1.0 SASL PLAIN, AMQPLAIN, ANONYMOUS | Implemented |
| MQTT 3.1 (`MQIsdp`) and 3.1.1 | Implemented |
| MQTT 5.0 (properties, reason codes, sessions, retained, shared subscriptions) | Implemented |
| STOMP 1.0/1.1/1.2 | Implemented |
| RabbitMQ stream protocol (port 5552, super streams, single active consumer) | Implemented |
| Web-STOMP and Web-MQTT | Implemented |
| TLS for AMQP and WebSocket | Implemented |
| Management HTTP API and UI | Implemented (RabbitMQ response format) |
| Definitions export/import | Implemented |
| Prometheus `rabbitmq_*` metrics on port 15692 | Implemented |
| `rabbitmq.conf`, `conf.d`, `enabled_plugins`, `RABBITMQ_*` | Implemented |
| `rabbitmqctl`, `rabbitmq-diagnostics`, `rabbitmq-plugins`, `rabbitmq-queues`, `rabbitmq-upgrade` | Implemented |
| Clustering (BunnyMQ nodes, replicated metadata and quorum queues, classic queues on every node) | Implemented, including replicated streams |
| Official image layout (`/etc/rabbitmq`, `/var/lib/rabbitmq`, uid 999) | Implemented |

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
- Direct reply-to (`amq.rabbitmq.reply-to`): a no-ack consumer on the pseudo
  queue, `reply_to` rewritten to a per-channel address, replies delivered
  straight to the consumer without a queue. As in RabbitMQ, an address routes
  while its channel is open (replies after `basic.cancel` are dropped, after
  the channel closes they are returned), and the errors match: `reply consumer
  cannot acknowledge`, `reply consumer already set`, `fast reply consumer does
  not exist`.
- Message and queue TTL (the lower of both applies, `expiration: "0"` is
  honoured), expired at the head of the queue even without consumers.
- Published properties are validated like RabbitMQ: `user_id` must name the
  authenticated user (unless it has the `impersonator` tag) and `expiration`
  must be a whole number of milliseconds up to 4294967295, with RabbitMQ's
  406 errors (`no_integer`, `{value_negative,N}`, `{leftover_string,S}`,
  `{value_too_large,N}`).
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
  the policy wins, otherwise the queue argument wins. `apply-to` defaults to
  `all`, and policy definitions are validated with RabbitMQ's errors.
- Operator policies (`/api/operator-policies`, `set_operator_policy`),
  restricted to RabbitMQ's keys (`expires`, `message-ttl`, `max-length`,
  `max-length-bytes`, `max-in-memory-length`, `max-in-memory-bytes`,
  `delivery-limit`, `overflow`, `queue-version`, `target-group-size`). They
  apply to queues alongside the user policy: for numeric limits the lowest of
  the queue argument, the policy and the operator policy wins, and the
  operator's `overflow` wins. Queues report `operator_policy` and the merged
  `effective_policy_definition`. As in RabbitMQ, operator policies are kept
  across restarts but not included in definitions exports.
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
- Topic permissions as in RabbitMQ: per user, vhost and topic exchange, a
  `write` pattern checked against the routing key of every publish and a
  `read` pattern checked against the binding key of `queue.bind`,
  `queue.unbind` and exchange bindings, with `{username}` and `{vhost}`
  expanded (and `{client_id}` for MQTT). Exchanges of other types and
  exchanges without a topic permission are not restricted. They also apply to
  MQTT (publish and subscribe on `amq.topic`) and STOMP.
- Virtual host limits (`max-connections`, `max-queues`) and user limits
  (`max-connections`, `max-channels`), with RabbitMQ's refusals: `NOT_ALLOWED`
  at `connection.open` and on `channel.open` (connection error),
  `PRECONDITION_FAILED` for a queue past the limit. Connections of every
  protocol count; MQTT refuses with "quota exceeded" (CONNACK `0x97`, or `5`
  for MQTT 3.1.1) and AMQP 1.0 with `amqp:resource-limit-exceeded`.
- TLS 1.2/1.3, heartbeats and graceful shutdown.
- Quorum queue delivery limits as in RabbitMQ 4.3: every return adds to
  `x-acquired-count` and failed returns (`basic.reject` with requeue, a closed
  channel) to `x-delivery-count`; `basic.nack` and `basic.recover` do not
  count as failures. Past `x-delivery-limit` (default 20, negative for
  unlimited, the lower of argument and `delivery-limit` policy) the message
  is dead-lettered with reason `delivery_limit` or dropped. Returned messages
  go back to the head of the queue. The counts are kept in memory and start
  again after a restart. `x-delivery-limit` on a classic queue is refused.
- Consumer timeouts as in RabbitMQ 4.3: only quorum queues enforce them, from
  the consumer's `x-consumer-timeout` argument, the queue's (argument or
  `consumer-timeout` policy, the lower wins) or `consumer_timeout`. With the
  default `notify_consumer` response, the consumer receives `basic.cancel` and
  its unacknowledged messages return to the queue, redelivered; the consumer
  stays registered until the client cancels it, and late acknowledgements are
  ignored. `close_channel` closes the channel with `PRECONDITION_FAILED`.
  Timed-out `basic.get` deliveries are returned too. `x-consumer-timeout` on a
  classic queue is refused, as in RabbitMQ.
- Memory and disk alarms: publishing connections are blocked with
  `connection.blocked`/`connection.unblocked` (see Operations).
- The `x-delayed-message` exchange type of the delayed message exchange
  plugin, built in (no plugin file to mount) and checked against RabbitMQ 4.2
  with the plugin's 4.2.0 release. `x-delayed-type` picks the routing (direct,
  fanout, topic or headers) and is validated, with the plugin's errors, when
  the exchange is created. A message with a positive `x-delay` (milliseconds,
  an integer or a decimal string, at most 2^32-1) is routed once the delay has
  passed, with `x-delay` negated; other messages are routed right away. As
  with the plugin, the delayed publish itself routes nowhere (a mandatory
  message is returned and the alternate exchange gets a copy), messages are
  kept by exchange name (deleting and redeclaring the exchange keeps them),
  messages sent to a durable exchange survive a restart whatever their
  delivery mode, message TTL counts from the delayed routing, and the
  management API reports `messages_delayed`. Unlike the plugin on RabbitMQ
  4.2, topic delayed exchanges route, and a non-numeric `x-delay` string routes
  the message right away instead of closing the connection.
- The `x-consistent-hash` exchange of the consistent hash exchange plugin,
  built in and available when `rabbitmq_consistent_hash_exchange` is in
  `enabled_plugins`. A binding key is the destination's weight (1 to 10000).
  The routing key, the `hash-header` header or the `hash-property` property
  (`message_id`, `correlation_id` or `timestamp`) is hashed with the plugin's
  algorithm (Erlang's `phash2` and jump consistent hashing), so a message
  reaches the same queue as on RabbitMQ, and adding a queue only moves
  messages to the new one. Declaration and binding errors are the plugin's.
  A header that holds a float, table or array is hashed differently from
  RabbitMQ, though still to a stable queue.
- The built-in `x-modulus-hash` exchange (one destination picked by the hash
  of the routing keys, as RabbitMQ picks it) and `x-local-random` exchange
  (one random bound queue, with RabbitMQ's binding rules: empty binding key,
  classic queues only).
- Sender-selected distribution: the `CC` and `BCC` header arrays add routing
  keys, and `BCC` is removed before delivery. A `CC` or `BCC` header that is
  not an array is refused, as in RabbitMQ.
- The firehose tracer: every vhost has the internal `amq.rabbitmq.trace`
  topic exchange, and `rabbitmqctl trace_on`/`trace_off` (or the management
  API's vhost `tracing` field) turn tracing on and off; the setting survives a
  restart. While it is on, AMQP 0-9-1 publishes and deliveries are copied to
  the exchange as `publish.<exchange>` and `deliver.<queue>` messages with
  RabbitMQ's headers. As in RabbitMQ, MQTT (channel 0), STOMP (channel 1) and
  AMQP 1.0 (the session's channel) are traced too, with the message's AMQP
  0-9-1 properties; the stream protocol is not. Like RabbitMQ, a vhost deleted
  while traced is traced again when it is recreated under the same name.
- The `amq.rabbitmq.event` exchange of the event exchange plugin, built in
  and available in the default vhost when `rabbitmq_event_exchange` is in
  `enabled_plugins`. Events have RabbitMQ 4.3's names and headers (an empty,
  persistent body, the event in the routing key, `timestamp_in_ms` and
  `user_who_performed_action` headers) and were checked against RabbitMQ:
  authentication, connections, channels and consumers over AMQP 0-9-1, MQTT,
  STOMP, AMQP 1.0 and the stream protocol, each with the headers RabbitMQ
  gives that protocol; exchanges, queues (with the fields of each queue type)
  and bindings whatever the protocol, including a `binding.deleted` for each
  binding of a deleted queue; users, permissions, topic permissions,
  policies, operator policies, vhost and user limits and vhosts changed
  through the management API or `rabbitmqctl`. Erlang-specific values (pids,
  addresses, client properties, arguments) are rendered the same way.
- The `rabbitmq_tracing` plugin, built in and available when it is in
  `enabled_plugins`: `/api/traces` starts and stops traces (a pattern over
  the firehose's routing keys, `json` or `text` format, an optional
  `max_payload_bytes` and tracer credentials, `tracing.username` and
  `tracing.password` by default), each consuming through an exclusive
  `amq.gen-` queue, and `/api/trace-files` lists, serves and deletes the logs
  in `tracing.dir`. Requests, errors, the JSON log lines and the text
  records (Erlang terms wrapped as RabbitMQ prints them) were checked against
  RabbitMQ 4.3. As in RabbitMQ, traces end with the broker and their logs
  stay. Unlike RabbitMQ, a refused trace (bad credentials, or a name already
  tracing) leaves nothing behind. The UI has a Tracing page under Admin.
- Runtime parameters: `/api/parameters` (with `vhost-limits` listed as in
  RabbitMQ), `rabbitmqctl set_parameter`, `clear_parameter` and
  `list_parameters`, the `parameter.set` and `parameter.cleared` events, and
  definitions export and import. Parameters are kept in the data directory.
  Components of plugins that are not enabled are refused (`component X not
  found`) and skipped, with a warning, when importing definitions.
- Dynamic shovels (`rabbitmq_shovel`, with `rabbitmq_shovel_management` for
  `/api/shovels` and the UI's Shovel Status and Shovel Management pages under
  Admin), over AMQP 0-9-1: `src-queue` or `src-exchange` (with
  `src-exchange-key`) to `dest-queue` or `dest-exchange` (with
  `dest-exchange-key`), `src-queue-args`/`dest-queue-args`,
  `src-prefetch-count`, the three `ack-mode`s, `src-delete-after` (`never`,
  `queue-length` or a count, the shovel deleting itself when done),
  `reconnect-delay`, URI lists (one picked at random), `dest-publish-properties`,
  `dest-add-forward-headers` (`x-shovelled`) and
  `dest-add-timestamp-header`. A URI without a host (`amqp://`,
  `amqp:///vhost`) connects to the node directly, as RabbitMQ's direct
  connections do: they are listed with type `direct` and protocol
  `Direct 0-9-1`. Others connect over the network, with TLS for `amqps://`
  and RabbitMQ's `cacertfile`, `certfile`, `keyfile`, `verify` and
  `server_name_indication` query parameters. Validation messages, the status
  objects, `rabbitmqctl shovel_status`, `restart_shovel` and `delete_shovel`
  were checked against RabbitMQ 4.3. Static shovels (from `advanced.config`)
  and AMQP 1.0 and `local` shovels are not supported: `src-protocol` and
  `dest-protocol` accept only `amqp091`.
- Federation (`rabbitmq_federation`, with `rabbitmq_federation_management`
  for `/api/federation-links` and the UI's Federation Status and Federation
  Upstreams pages under Admin): `federation-upstream` and
  `federation-upstream-set` parameters, and the `federation-upstream`,
  `federation-upstream-set` (`all` included) and
  `federation-upstream-pattern` policy keys, for exchanges and queues.
  Exchange links declare the upstream queue
  (`federation: X -> rabbit@node:vhost:X`) and the internal
  `x-federation-upstream` exchange (with its A/B suffix), copy the local
  bindings with `x-bound-from`, honour `max-hops`, `expires`, `message-ttl`,
  `queue-type`, `bind-nowait` and the three `ack-mode`s, and add
  `x-received-from`. Queue links consume from the upstream queue with
  priority -1 only while the local queue is empty and has consumers, and
  add `x-received-from` with `visit-count` and the `x-original-*` headers.
  Links connect to this node directly (user `none`) and to the upstream
  over the network (TLS as for shovels), reconnect after `reconnect-delay`,
  and are named `Federation link (upstream: U, policy: P)`. Validation
  messages, the link status objects, `rabbitmqctl federation_status` and
  `restart_federation_link`, and the cleanup when a policy goes away were
  checked against RabbitMQ 4.3. Link ids are hashes of their own, not
  RabbitMQ's, and `local_channel` has no `message_stats`.

Known limitations:

- `basic.qos` with a non-zero `prefetch-size` is rejected with
  `NOT_IMPLEMENTED`, matching RabbitMQ.
- `immediate` publishes are rejected with `NOT_IMPLEMENTED`, matching modern
  RabbitMQ.
- Quorum queues follow RabbitMQ's quorum queue semantics (delivery limits,
  consumer timeouts). On a single node they are not replicated; in a
  cluster each one is a Raft group (see [Clustering](#clustering)).
- `channel.flow` pauses/resumes delivery but is otherwise a compatibility shim.
- Stream queues are reachable over AMQP 0-9-1, AMQP 1.0, STOMP and the
  stream protocol (port 5552), and run on a single node.
- `x-queue-mode=lazy` is accepted and has no extra effect: as with RabbitMQ's
  classic queues v2, every queue keeps at most 2048 messages (8 MiB) in memory
  and pages the rest of its backlog to disk. Priority queues keep one FIFO
  per priority, like `rabbit_priority_queue`, and page the same way.
- Non-durable, non-exclusive queues are accepted. RabbitMQ 4.x refuses them by
  default (`transient_nonexcl_queues` deprecated feature); BunnyMQ keeps the
  permissive RabbitMQ 3.x behaviour so applications from either version work.

## AMQP 1.0

BunnyMQ follows RabbitMQ 4.3's native AMQP 1.0 support, so RabbitMQ's AMQP
1.0 client libraries (Java, .NET, Go, Python, JavaScript) work unchanged.
Checked with `rabbitmq-amqp-python-client` by the `amqp10-diff` differential.

Implemented:

- SASL PLAIN, AMQPLAIN and ANONYMOUS (logging in as `anonymous_login_user`,
  `guest` by default; `anonymous_login_user = none` disables it). SASL is
  required, as in RabbitMQ 4. The virtual host comes from the open frame's
  hostname (`vhost:name`).
- The open frame advertises RabbitMQ's limits (max frame 131072, channel max
  63, idle timeout 30 s), the `LINK_PAIR_V1_0` and `ANONYMOUS-RELAY`
  capabilities, the product `RabbitMQ` and version 4.3.8. RabbitMQ's AMQP 1.0
  clients refuse any other product or a version below 4.0; the `information`
  and `platform` properties identify BunnyMQ.
- The `/management` node: `PUT`/`GET`/`DELETE /queues/:q`,
  `DELETE /queues/:q/messages`, `PUT`/`DELETE /exchanges/:x`,
  `POST /bindings`, `GET /bindings?src=&dstq=|dste=&key=` and
  `DELETE /bindings/:location`, with RabbitMQ's status codes, bodies and error
  texts. A request the node does not know ends the session, as in RabbitMQ.
- Addresses: `/queues/:q` (source or target, the queue must exist),
  `/exchanges/:x` (empty routing key), `/exchanges/:x/:key`, and the anonymous
  terminus, which routes each message on its `to` address. RabbitMQ 3 (v1)
  addresses are refused with RabbitMQ's error unless
  `deprecated_features.permit.amqp_address_v1 = true`.
- Publish outcomes: accepted; released when unroutable; rejected with
  `amqp:resource-limit-exceeded` by a full `reject-publish` queue and with
  `amqp:not-found` or `amqp:precondition-failed` on the anonymous terminus.
  Durable messages are settled once every copy is on disk.
- Consumer outcomes: accepted, rejected (dead-letters), released, modified
  (`delivery-failed` counts against the quorum queue delivery limit,
  `undeliverable-here` dead-letters). Detaching a link or closing the
  session returns unsettled messages to the queue.
- Dynamic sources and targets, as in RabbitMQ 4.3: the `temporary-queue`
  capability gets an exclusive `amq.dyn-...` classic queue deleted when the
  link detaches, and a pre-settled `rabbitmq:volatile-queue` source (with
  the `link-detach` expiry policy) gets a direct reply-to address whose
  messages go straight to the link while it has credit and are dropped
  otherwise. Other dynamic termini are refused with `amqp:not-implemented`.
- Session windows, link credit with drain and echo, transfers split to the
  client's max frame size, pre-settled (at-most-once) links, heartbeats.
- Messages are stored as published and delivered with a fresh header and
  message annotations (`x-exchange`, `x-routing-key`, `x-first-death-*`,
  `x-last-death-*`, `x-opt-deaths`, `x-acquired-count`), and converted to and
  from AMQP 0-9-1 like RabbitMQ's `mc_amqpl`: `group-id` is `app_id`,
  `reply-to` `/queues/:q` is the queue name, application properties are
  headers, non-data bodies travel to AMQP 0-9-1 as type `amqp-1.0`.

Known limitations:

- No link resumption and no AMQP 1.0 transactions. AMQP 1.0 transactions are
  an explicit
  non-goal; see [`v1-scope.md`](v1-scope.md).
- Binding locations returned by `GET /bindings` identify arguments with a
  32-bit hash of the same shape as RabbitMQ's, but not RabbitMQ's
  `erlang:phash2` value. Clients use the locations the broker returns, so
  this is not visible to them.
- OAuth token renewal (`PUT /auth/tokens`) is not supported.

## MQTT

Implemented:

- MQTT 3.1 (`MQIsdp`, level 3), 3.1.1 and 5.0 CONNECT/CONNACK. As in
  RabbitMQ, any other protocol name or level closes the connection without a
  CONNACK, and an empty client identifier without a clean session is refused
  with "identifier rejected" before MQTT 5. Connections are listed as
  `MQTT 3-1`, `MQTT 3-1-1` and `MQTT 5-0`, with the client identifier in
  their client properties.
- QoS 0 and 1, like RabbitMQ: QoS 2 subscriptions are granted QoS 1, MQTT
  3.1.1 QoS 2 publishes and wills are downgraded to QoS 1, and MQTT 5 ones
  are refused with "QoS not supported" (`0x9B`, a DISCONNECT or CONNACK).
- SUBSCRIBE/UNSUBSCRIBE, topic wildcards `+` and `#`, and shared
  subscriptions (`$share/group/filter`), which RabbitMQ lacks.
- Retained messages, will messages and keep-alive. As in RabbitMQ 4.3,
  retained messages are kept per vhost on disk and survive a restart, are
  delivered only to subscriptions whose filter is exactly their topic (not to
  wildcard filters), at the lower of their QoS and the subscription's, and
  honour the MQTT 5 message expiry interval.
- Clean and persistent sessions, session expiry, topic aliases and user
  properties for MQTT 5. Sessions use RabbitMQ's queues:
  `mqtt-subscription-<client id>qos0` and `...qos1`, durable, exclusive while
  the session ends with the connection (the QoS 0 one then reports type
  `rabbit_mqtt_qos0_queue`) and with `x-expires` otherwise: the MQTT 5 session
  expiry interval, or a day for MQTT 3.1.1, capped at a day as
  `mqtt.max_session_expiry_interval_seconds` does. A reconnecting client
  resumes its persistent session without subscribing again; deliveries it
  had not acknowledged come back in order with the DUP flag. At most
  `mqtt.prefetch` (10) QoS 1 deliveries are unacknowledged per connection.
- MQTT 5 subscription identifiers and options, kept like RabbitMQ in the
  binding's `x-mqtt-subscription-opts` argument (MQTT 3.1.1 bindings have
  none): deliveries carry the identifiers of every matching subscription of
  their queue, `no-local` skips the client's own messages,
  `retain-as-published` keeps the retain flag, and retain handling 1 sends
  retained messages only for a new or changed subscription and 2 never.
- A new connection with a client identifier already connected takes the
  session over: the old connection is closed (MQTT 5 clients get "session
  taken over", `0x8E`).
- MQTT 5 CONNACK announces what RabbitMQ does: no shared subscriptions,
  maximum QoS 1, the granted session expiry, 16 topic aliases and a 16 MiB
  maximum packet size, after the assigned client identifier when the server
  chose it.
- MQTT-over-WebSocket on port 15675.

MQTT topics are mapped to AMQP topic-exchange routing keys as RabbitMQ does:
`/` becomes `.` and `+` becomes `*` (dots are kept, so `a.b/c` is routed as
`a.b.c`), and routing keys reach MQTT subscribers with `.` turned into `/`.
Messages convert between MQTT and AMQP 0-9-1 like RabbitMQ's `mc_mqtt`: QoS 1
and 2 publishes are persistent (delivery mode 2) and QoS 0 ones transient; the
MQTT 5 content type, correlation data, response topic (`x-reply-to-topic`),
message expiry (`expiration`) and user properties (headers) become AMQP
properties and back. MQTT-to-MQTT deliveries forward the publisher's
properties unchanged, with the remaining message expiry interval. A message
that is not persistent is delivered to MQTT subscribers at QoS 0.

Subscribing needs configure (to declare it), write and read permission on
the session queue and read permission on `amq.topic`; publishing needs write
permission on `amq.topic`, as in RabbitMQ.

When a subscription fails, the SUBACK carries its reason code (`0x87` not
authorized, `0x97` quota exceeded; `0x80` on MQTT 3.1.1) for it and every
following filter, and the connection is closed, as RabbitMQ does with its
default `mqtt.disconnect_on_unauthorized`. A refused publish also closes the
connection. On MQTT 5, a QoS 1 publish that reaches no queue is acknowledged
with "no matching subscribers" (`0x10`).

Known limitations:

- The vhost is chosen as RabbitMQ does: a `vhost:user` username (split at the
  last colon, unless `mqtt.ignore_colons_in_username` is set), then
  `mqtt.vhost`. The `mqtt_port_to_vhost_mapping` and `mqtt_default_vhosts`
  global parameters are not supported. A missing vhost or refused credentials
  are answered after RabbitMQ's 3 second delay, with the same return codes.
- All standard MQTT 5 property identifiers are parsed and user properties are
  preserved.
- Retained messages are kept on the node that received them; they are not
  shared across a cluster.
- The QoS 0 session queue reports RabbitMQ's type and, like RabbitMQ, drops
  its oldest messages while more than `mqtt.mailbox_soft_limit` (200; 0
  never drops) wait for a client that does not keep up. RabbitMQ counts the
  messages in the connection's mailbox and also checks that the socket is
  busy; BunnyMQ counts the messages waiting in the queue.
- Subscription identifiers are taken from the subscriptions at delivery;
  RabbitMQ records them when the message is routed, which differs only for a
  message queued before a matching subscription was added.

## STOMP

Implemented:

- STOMP 1.0/1.1/1.2 CONNECT/STOMP and CONNECTED.
- SEND, SUBSCRIBE, UNSUBSCRIBE, ACK, NACK, BEGIN, COMMIT, ABORT, DISCONNECT.
- `auto`, `client` and `client-individual` acknowledgement modes.
- Receipts, heart-beats, content-length and header escaping.
- Destinations `/queue/...`, `/topic/...`, `/exchange/.../...`, `/amq/queue/...`.
- STOMP-over-WebSocket on port 15674.

STOMP topic destinations are mapped to AMQP routing keys by replacing `/` with
`.`.

The CONNECT `host` header names the vhost, as in RabbitMQ (the configured
default vhost without it); a missing or forbidden vhost, or an empty header,
is refused with `Bad CONNECT` and "Virtual host '...' access denied". SEND and
SUBSCRIBE to a `/queue/...` destination declare the queue as RabbitMQ does:
durable unless `durable` or `persistent` is `false`, with the `auto-delete`
and `exclusive` headers and the `x-` argument headers (`x-max-length`,
`x-message-ttl`, `x-queue-type`, `x-dead-letter-exchange`, ...).

Frames are converted to and from AMQP 0-9-1 like RabbitMQ: on SEND,
`content-type`, `content-encoding`, `persistent` (`true`), `priority`,
`correlation-id`, `reply-to`, `expiration`, `amqp-message-id`, `timestamp`,
`type`, `user-id` and `app-id` become properties and the other headers
(including `receipt`) message headers; a repeated header keeps its first value
and `message-id` is refused. A MESSAGE carries those properties, the string and
integer message headers, `redelivered`, and a `destination` built from the
exchange and routing key (`/queue/q`, `/topic/k`, `/exchange/x/k`); a
`reply-to` without a leading `/` becomes `/reply-queue/...`.

Known limitations:

- STOMP transactions cover SEND and ACK/NACK operations.
- Durable STOMP subscriptions are supported only through the `durable` and
  `auto-delete` headers on queues that map directly to queues.

## Management API

The API answers in RabbitMQ's format: the same paths (with `%2F` for the
default vhost), status codes (201 created, 204 updated or deleted, 400, 401,
404 with `{"error":"Object Not Found","reason":"Not Found"}`), field names and
defaults. Implemented endpoints:

- `overview`, `cluster-name`, `nodes`, `nodes/{node}`, `extensions`,
  `whoami`, `auth`, `feature-flags`
- `vhosts`, `vhosts/{vhost}` (with `permissions`, `connections`, `channels`)
- `exchanges`, `exchanges/{vhost}/{name}` (PUT/DELETE with `if-unused`),
  `.../bindings/source|destination`, `.../publish`
- `queues`, `queues/{vhost}/{name}` (PUT/DELETE with `if-empty`/`if-unused`),
  `.../bindings`, `.../contents`, `.../get`, `.../actions`
- `bindings` with `e`/`q` destinations and RabbitMQ properties keys
- `connections` (DELETE closes with `CONNECTION_FORCED`), `channels`,
  `consumers`
- `users`, `users/{name}`, `users/bulk-delete`, `permissions`, `policies`,
  `operator-policies`, `global-parameters`
- `deprecated-features` and `deprecated-features/used`
- with `rabbitmq_stream_management` enabled (it is by default, as the other
  plugins): `stream/connections` (with their `publishers` and `consumers`;
  DELETE closes one), `stream/publishers` and `stream/consumers`, per vhost
  and per stream, and stream details on queues (leader, members, segments,
  first timestamp, stream consumers)
- `topic-permissions` (list, get, PUT, DELETE per user or per exchange, and the
  `vhosts/{vhost}` and `users/{name}` views), `vhost-limits` and
  `user-limits`, with RabbitMQ's validation errors
- `definitions` and `definitions/{vhost}` (export and import)
- `health/checks/*` (alarms, local-alarms, virtual-hosts, port-listener,
  protocol-listener, certificate-expiration, quorum checks, is-in-service) and
  `aliveness-test/{vhost}`
- `/metrics`, `/healthz`, `/readyz`

List endpoints accept `page`, `page_size`, `name`, `use_regex`, `sort`,
`sort_reverse` and `columns`, and return `message_stats` with rates. With
`lengths_age`/`lengths_incr`, `msg_rates_age`/`msg_rates_incr` or
`data_rates_age`/`data_rates_incr`, the `*_details` of the overview, vhosts,
queues, exchanges and connections also carry `samples`, `avg` and
`avg_rate`, from a history sampled every 5 seconds and kept as RabbitMQ's
default retention policies keep it (a day for the overview and vhosts, an
hour for the rest). Endpoints for features
BunnyMQ lacks (such as `rabbitmq_sharding`) answer like a RabbitMQ node
without the plugin.

Deprecated features list RabbitMQ 4.3's eight with their phase. BunnyMQ
still allows `queue_master_locator`, `global_qos` and
`transient_nonexcl_queues`, so it reports them as `permitted` where RabbitMQ
reports `denied`; `amqp_address_v1` is `permitted` only when the
configuration permits it. `deprecated-features/used` lists
`transient_nonexcl_queues` while such a queue exists.

Access follows RabbitMQ's user tags: a user needs `management`, `monitoring`,
`policymaker` or `administrator` to use the API; users, permissions and
definitions need `administrator`; policy changes need `policymaker`. The
default user is created with the `administrator` tag.

Definitions exports use RabbitMQ's format. One difference: internal
exchanges are exported, with `"internal": true`. RabbitMQ leaves them out but
keeps their bindings, so its export cannot be imported back.
[migration.md](migration.md) describes moving from RabbitMQ.

Definitions import accepts RabbitMQ exports, including users hashed with
`rabbit_password_hashing_sha256`, `_sha512` or `_md5`, their permissions,
topic permissions and limits, and vhost limits (`vhost-limits` parameters and
the vhosts' `limits`).

The vhost component in queue paths uses `%2F` for the default vhost, as in
RabbitMQ.

Connections report `recv_oct`, `send_oct`, `recv_cnt` and `send_cnt` with
rates (counted on the socket, TLS records included; WebSocket connections
report 0), vhosts report `message_stats` summed over their queues, and
exchanges `publish_in`/`publish_out` once messages were published to them.

### Management UI

Port 15672 serves BunnyMQ's own management UI, built on the API above: like
RabbitMQ's, its files load without credentials and the browser logs in
through the API with Basic authentication, so the same users and tags apply.
It covers:

- an overview with object totals, queued-message and message-rate charts,
  node resources and alarms, listeners, and definitions export and import;
- connections (client properties, traffic, channels, force close), channels
  and their consumers, MQTT sessions, STOMP subscriptions and AMQP 1.0 links;
- exchanges and queues (classic, quorum and streams): paged, filtered and
  sorted lists, declaration with argument presets per type, details with
  charts, consumers, bindings (add and remove), publishing, getting messages,
  purge and delete;
- administration: users and tags, virtual hosts, permissions and topic
  permissions, policies and operator policies, vhost and user limits,
  feature flags, deprecated features and the cluster name;
- stream connections with their publishers and consumers, and the publishers
  and consumers of each stream (with `rabbitmq_stream_management`).

The view refreshes every 5 seconds by default (configurable or off) without
resetting forms being filled in, filters by virtual host, and follows the
browser's light or dark preference. Charts show the last ten minutes of the
broker's sample history. The UI is
not a copy of RabbitMQ's: pages and labels differ, and features BunnyMQ lacks
are absent.

## Stream queues

`x-queue-type: stream` declares an append-only log stored in BunnyMQ's own
segment files (`streams/` in the data directory). As in RabbitMQ 4.3:

- Stream data is written to its segment files before publishers are
  confirmed, but not fsynced: the operating system writes it out, as osiris
  does. `sync_writes` applies only to queues.
- Streams are durable, not exclusive and not auto-delete; queue arguments other
  than `x-max-length-bytes`, `x-max-age`, `x-stream-max-segment-size-bytes`,
  `x-stream-filter-size-bytes`, `x-initial-cluster-size` and
  `x-queue-leader-locator` are refused with RabbitMQ's errors. The `max-age`
  and `stream-max-segment-size-bytes` policy keys apply too.
- `x-stream-max-segment-size-bytes` is between 4096 and 3000000000, with
  RabbitMQ's errors.
- Messages are written in chunks; a chunk never makes its segment much larger
  than the segment size. Each new segment starts with a tracking chunk (the
  offsets consumers stored and the publishers' last sequences), which uses up
  one offset, as in osiris. Retention removes whole segments from the start,
  by size or by age, keeping the active one.
- Consumers need a prefetch and manual acknowledgements. `x-stream-offset`
  takes `first`, `last` (the start of the last chunk), `next` (the default), an
  offset, a timestamp or an interval such as `1h`; deliveries carry the
  `x-stream-offset` header. Acknowledging only returns credit: nack, reject and
  AMQP 1.0 `released` never redeliver, and `redelivered` is always false.
- `x-stream-filter-value` (a header, or a message annotation for AMQP 1.0
  publishers) feeds a per-chunk Bloom filter; `x-stream-filter` and
  `x-stream-match-unfiltered` skip chunks without a matching value, so a chunk
  shared with matching messages is delivered whole, as in RabbitMQ.
- AMQP 1.0 property filter expressions (`amqp:properties-filter` and
  `amqp:application-properties-filter`, by name or code), as RabbitMQ 4.3
  implements them: exact values, `&p:` prefixes, `&s:` suffixes, `&&`
  escapes and null, numbers equal across types, up to 16 fields, one filter
  per section (the last one in the filter set). Messages that do not match
  are skipped without using credit, whatever protocol published them. The
  attach is answered with the filters in place: filters that do not parse
  are left out, and other queue types echo property filters without
  applying them, like RabbitMQ.
- AMQP 1.0 SQL filter expressions (`sql-filter`, `amqp:sql-filter` by name
  or code) on streams, with RabbitMQ 4.3's grammar and limits (4096
  characters, 200 tokens): comparison, arithmetic, `AND`/`OR`/`NOT` with
  unknown values, `LIKE` with `ESCAPE`, `IN`, `IS [NOT] NULL`, `UTC()`,
  string, binary, number and boolean literals, and identifiers for
  application properties (plain or `[delimited]`), `header.priority` and
  the properties fields (`properties.`/`p.`, `application_properties.`/
  `a.`). An SQL filter and property filters exclude each other, the last
  one in the filter set winning. Stream attaches offer the
  `AMQP_FILTEX_PROP_V1_0` and `AMQP_FILTEX_SQL_V1_0` capabilities.
- `basic.get`, `queue.purge` and automatic acknowledgement close the
  connection with `NOT_IMPLEMENTED`; `x-priority` is refused.
- AMQP 1.0 receivers use the `rabbitmq:stream-offset-spec`,
  `rabbitmq:stream-filter` and `rabbitmq:stream-match-unfiltered` source
  filters and may be pre-settled. STOMP subscriptions use the
  `x-stream-offset` (`first`, `last`, `next`, `offset=N`, `timestamp=T`),
  `x-stream-filter` (comma-separated) and `x-stream-match-unfiltered` headers
  and need `ack:client` and a `prefetch-count`.

## Stream protocol

The `rabbitmq_stream` plugin's binary protocol listens on port 5552
(`stream.listeners.tcp`, and 5551 with TLS), enabled by default as are the other
protocols, and gated by `enabled_plugins` like RabbitMQ's. Checked frame by
frame against RabbitMQ 4.3:

- The handshake (peer properties, SASL PLAIN, AMQPLAIN and ANONYMOUS, tune,
  open) and the response codes of every command. The peer properties announce
  RabbitMQ's version, as clients enable features by it. `Metadata` and `Open`
  advertise the host name and listener port, or `stream.advertised_host` and
  `stream.advertised_port`.
- `Create` maps its arguments to queue arguments as RabbitMQ's stream manager
  does (unknown keys ignored, a number that does not parse closes the
  connection); `Delete`, `Metadata` (this node is the leader, without
  replicas, even in a cluster), `StreamStats` (first, last and committed chunk ids and the
  committed offset) and `MetadataUpdate` to publishers and subscribers when a
  stream goes away.
- Publishing (`Publish` v1 and v2 with a filter value): messages are stored as
  published and read back unchanged; AMQP 0-9-1, AMQP 1.0 and STOMP consumers
  see them routed through the default exchange to the stream. Named publishers
  are deduplicated by publishing id, also after a restart (`QueryPublisherSequence`).
  Confirms and `PublishError` follow RabbitMQ's.
- Subscriptions read by chunks with RabbitMQ's chunk header (CRC-32 of the
  data); credit counts chunks. Offset specifications `first`, `last`, `next`,
  an offset and a timestamp; `filter.N` and `match-unfiltered` properties;
  `Deliver` v2 (with the committed chunk id) once the client announces it in
  `ExchangeCommandVersions`. Messages published over other protocols are read
  in the AMQP 1.0 form RabbitMQ stores: header with `first-acquirer`, then
  `x-routing-key` and `x-exchange` annotations.
- `StoreOffset` writes a tracking chunk (it uses up an offset, as in
  RabbitMQ) and `QueryOffset` reads it, also after a restart.
- Single active consumer (`single-active-consumer` and `name`): the first
  subscription of a group is active; `ConsumerUpdate` tells a subscription it
  is active and it starts at the offset its response gives. On super stream
  partitions (`super-stream`) the active subscription is the partition's index
  modulo the group's size, and the previous one is deactivated first.
- Super streams: `CreateSuperStream` creates the partitions (with
  `x-queue-leader-locator: balanced`), a direct exchange with
  `x-super-stream: true` and bindings with `x-stream-partition-order`;
  `Route`, `Partitions` and `DeleteSuperStream` as RabbitMQ.
- `ResolveOffsetSpec` (command 31): the offset a subscription with the given
  offset specification would start at, an offset inside a chunk resolving to
  the chunk's first offset, as osiris resolves it.

Differences: there is a single node, so `Metadata` lists no replicas.
RabbitMQ sometimes holds back new chunks from a subscription that has used much
of its credit; BunnyMQ delivers while credit remains (clients top up credit
after each chunk). `Create` refuses an `x-max-age` that does not parse, which
RabbitMQ's stream manager accepts. Annotations from AMQP 0-9-1 `x-` headers are
written in key order, not in header order. Stream protocol connections are
listed with the other connections in the management API.

## Authentication backends

`auth_backends` chains the `internal`, `http`, `cache`, `oauth2` and `ldap`
backends as RabbitMQ 4.3 does, with the same requests, refusals and error
messages on AMQP 0-9-1, AMQP 1.0, MQTT, STOMP, the stream protocol and the
management API. Checks follow RabbitMQ: a passive declare needs any
permission on the resource, the default exchange is checked as
`amq.default`, refusals from an erroring backend carry `backend X returned
an error: ...`, and each channel caches up to 12 successful resource checks
and 12 topic checks. OAuth 2 tokens are checked against the configured keys
or JWKS, scopes are expanded as RabbitMQ does (`{vhost}` and claim
variables, aliases, rich authorization requests), expiry closes AMQP 0-9-1
connections with `CONNECTION_FORCED - credential expired`, and
`update-secret` renews the token. The LDAP backend implements RabbitMQ's
query language and its evaluation, including how `and`/`or` return their
last result and evaluation errors (`ldap_evaluate_error`).

Differences: the cache backend keeps one cache, without RabbitMQ's choice of
cache modules. LDAP referrals are not followed (as with RabbitMQ's default)
and only presence and equality filters are sent, which is all the query
language uses.

## Clustering

Nodes form a cluster as described in
[configuration.md](configuration.md#clustering). What a client and an
operator observe follows RabbitMQ 4.3.8:

- Metadata (vhosts, exchanges, queues, bindings, users, permissions,
  policies, parameters, limits) is the same on every node. Changes need a
  majority; without one they fail after 30 seconds with RabbitMQ's
  `541 INTERNAL_ERROR` texts, while passive declares, redeclaring an
  existing queue and publishing to local queues keep working.
- A classic queue lives on the node whose connection declared it and is
  used from any node: publishes, confirms, consumers with prefetch,
  acknowledgements, rejects, `basic.get`, purge, exclusive ownership and
  statistics.
- With the queue's node down the queue is listed with `state: down`,
  declares, consumes and gets answer `404 NOT_FOUND - queue 'q' in vhost '/'
  process is stopped by supervisor`, publishes with confirms are nacked,
  deleting it closes the connection with `541`, and binding to it works.
  Its consumers on other nodes are cancelled (`basic.cancel`), messages
  they had not acknowledged are requeued, and the lost node's exclusive
  queues are deleted. Its transient queues stay `down` until it restarts
  (or is forgotten), which deletes them; durable queues and their messages
  are back with the node.
- The management API lists every node's connections, channels and consumers
  (each with its `node`), queue `node` and `state`, `/api/nodes` with
  `cluster_links` and down nodes, and the overview totals and listeners of
  the whole cluster; requests for another node's connection or channel are
  forwarded to it. `rabbitmqctl cluster_status` prints RabbitMQ's text and
  JSON formats.
- Dynamic shovels and federation links run on one node and move to another
  when it goes down.
- A quorum queue is a Raft group of its own on `x-quorum-initial-group-size`
  nodes (default 3, the declaring node first; never more than the running
  nodes). Its leader is the declaring node; publishes are confirmed once a
  majority of members has written them, and consumers, gets and
  acknowledgements on any node go to the leader. When the leader is lost,
  another member is elected and serves the same messages: those delivered
  but not acknowledged are requeued and redelivered with `redelivered` set.
  Without a majority, publishes are nacked after 60 seconds and passive
  declares report the member's own copy. Members keep their messages across
  restarts.
- `rabbitmq-queues quorum_status`, `add_member`, `delete_member`, `grow`,
  `shrink`, `rebalance` and `check_if_node_is_quorum_critical` (and the
  `node-is-quorum-critical` health check, and `POST /api/rebalance/queues`)
  work as in RabbitMQ, with its table, TSV and JSON output and exit codes.
  Queue objects carry `leader`, `members` and `online`.

- **Streams** declared in a cluster are replicated: one Raft group per stream,
  whose members (`x-initial-cluster-size`, three by default, the declaring
  node first) each keep the log, written the same way on every member, so a
  message has the same offset everywhere. Publishes (AMQP 0-9-1, AMQP 1.0,
  MQTT, STOMP and the stream protocol) go to the leader, from any node, and
  are confirmed once a majority has written them; consumers read the
  members' own log, from any member, with `x-stream-offset`, filters and
  stored offsets; named publishers are deduplicated across a leader change.
  A stream survives the loss of a member, and a member that was away, or is
  new, catches up from the leader's log or, if that has moved on, from its
  snapshot (the segments, sent in 1 MiB chunks). Retention applies to each
  member's own log. The management API reports the real `leader`,
  `members` and `online`. Without a majority publishes are nacked after 60
  seconds.

Not supported yet in a cluster: consuming a stream on a node that is not one
of its replicas (`540 NOT_IMPLEMENTED`; with a stream's default of three
members this only matters in clusters of more than three nodes), adding and
removing a stream's replicas (`rabbitmq-streams add_replica` and
`delete_replica`), the stream protocol's `Metadata` pointing clients at the
leader and the replicas (it names the node that answers, which forwards
publishes), `x-queue-leader-locator` (classic queues are always local to the
declaring node, quorum queue leaders start on it), non-voting
(`promotable`) quorum queue members, `reset` and `force_reset`, and
aggregated shovel and federation status (each node reports the links it
runs).

A quorum queue pages its backlog out of memory on every member, as a
classic queue does: each member keeps at most 2048 ready messages (8 MiB of
bodies) in memory, and its Raft log and snapshots are on disk, read and sent
to a member that falls behind in 1 MiB chunks.

## Not implemented

- Classic queue mirroring, and clusters with RabbitMQ nodes.
- Static shovels and AMQP 1.0 shovels.
- Arbitrary RabbitMQ plugins (the delayed message, consistent hash and event
  exchanges, the tracing plugin, dynamic shovels and federation are built
  in).
- AMQP 0-10.
- Erlang distribution: `rabbitmqctl` reaches only the local node, through a
  unix socket, and BunnyMQ nodes talk their own protocol on port 25672.

## Differential testing

`test/compat/differential/` starts BunnyMQ and RabbitMQ 4.3.8 (management, MQTT,
STOMP and stream plugins enabled), runs the same AMQP 0-9-1, MQTT, STOMP and AMQP 1.0
scenarios against both brokers, and compares normalized message metadata and
bodies. `http-diff` sends the same management API requests to both and compares
status codes and response bodies. `amqp10-diff` runs RabbitMQ's AMQP 1.0
Python client (management node, addresses, outcomes, conversion to and from
AMQP 0-9-1) against both. `stream-proto-diff` drives the stream protocol with
raw frames (handshake, streams, publishing and deduplication, subscriptions,
offsets, filtering, conversion, single active consumer and super streams).
`exchanges-diff` compares the consistent hash, modulus hash and local random
exchanges, sender-selected distribution, the firehose tracer and the event
exchange. `auth-diff`, `oauth-diff` and `ldap-diff` run the same logins and
checks against both brokers configured with the HTTP and cache backends,
OAuth 2 tokens and an OpenLDAP server. `delayed-diff` compares the delayed message
exchange with RabbitMQ 4.2 running the plugin's 4.2.0 release, which does not
load on 4.3.

`test/cluster/run.sh` starts a 3-node RabbitMQ 4.3.8 cluster and a 3-node
BunnyMQ cluster in turn, plays the same scenario against each (queues used
across nodes, a stopped node, its return, and a lost majority) and compares
what clients and the management API observed.

`test/compat/dropin/` starts one unmodified compose file twice, once with the
`rabbitmq:4.3.8-management` image and once with BunnyMQ's, with the same
`rabbitmq.conf`, definitions and plugins, and checks that a client and the
command line tools observe the same broker. See
[`../test/compat/README.md`](../test/compat/README.md).

## Tested clients

The repository's integration tests are dependency-free. Real-client checks have
been run with:

- `github.com/rabbitmq/amqp091-go` v1.10.0
- Python `pika` 1.3.2
- Python `paho-mqtt` 2.1.0
- Python `stomp.py` 8.1.0
- Node `rhea` 3.0.1 (AMQP 1.0)
- Python `rabbitmq-amqp-python-client` 1.0.2 (AMQP 1.0, RabbitMQ 4 client)
- Python `rstream` 1.1.1 (stream protocol, super streams)
- RabbitMQ's Java stream client 1.13.1, through `stream-perf-test`
- Headless Chromium with Playwright 1.52 (management UI)
