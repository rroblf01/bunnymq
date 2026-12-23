# Changelog

## Unreleased

### Added

- `examples/docker`: a Compose example that pulls the published image, runs
  a stock `pika` client against it (classic and quorum queues, topic routing,
  TTL with dead-lettering, prefetch consumers, management API, metrics) and
  checks that persistent messages survive a restart. Run it with `./run.sh`.

## v2.4.0

### Fixed

- A quorum queue confirmed messages it had not stored. When a publisher was
  connected to a node that is not the queue's leader and the leader could not
  commit the message (it had lost its place, for instance when a frozen node
  woke up, or no majority answered), the leader told the publisher's node
  that the message was accepted and the publisher got its confirm. The
  publish is nacked now. A soak test found it: 9 to 13 confirmed messages of
  about 700 000 lost in 12 rounds of faults.
- A replicated stream's member could be left unable to start. A snapshot
  image sent to a member that was far behind was written to a file named
  after the group and the snapshot's index only, so a second transfer of it
  (the leader asking again while the member was still installing the first
  one, or another leader after a failover) truncated the file the first one
  had left for the group to adopt, and the member stored and failed to
  restore a short image (`restoring a snapshot: stream snapshot: EOF`).
  Every transfer has its own file now, the receiver checks that the image is
  as long as its sender said before it hands it over, and a leader does not
  send an image again for two minutes after sending it. Upgrade every node of
  a cluster together: nodes of different versions cannot transfer images to
  each other.

### Documented

- A stream's index is kept in memory, one record per chunk: a stream without
  retention that holds one-message chunks costs about 300 bytes of memory per
  message. See [Capacity](docs/operations.md#capacity).

### Added

- TLS between nodes (`cluster_tls`, `cluster_tls_ca`, `cluster_tls_cert` and
  `cluster_tls_key`, or `BUNNYMQ_CLUSTER_TLS*`): the links that carry the
  Raft logs use mutual TLS 1.3, and a node with a certificate of another CA,
  or without TLS, cannot join. See
  [Clustering](docs/configuration.md#tls-between-nodes).
  `test/tls/run.sh` forms such a cluster and runs in the `cluster` workflow.

## v2.3.1

### Changed

- The CI compares BunnyMQ with RabbitMQ before anything is published. The
  `differential` (all 15 suites), `compat` (all 8 client suites and the
  drop-in) and new `cluster` (cluster comparison and chaos test) workflows
  run on every pull request to `main`, weekly and on demand, and
  `release.yml` runs them first: a tag publishes an image only if they pass.
  A failed job uploads its container logs and reports the reason as an
  annotation.
- Tests that depended on timing or on RabbitMQ's own variance are stable on
  GitHub's runners: the stream retention, OAuth expiry, federation
  connections, hour-of-day timestamps and the minority quorum queue count
  of the differential and cluster tests, and the wait of
  `TestQuorumMembers`. The migration and cluster tests start their brokers
  again, with their logs, if one fails to start.

## v2.3.0

### Added

- Replicated streams. A stream declared in a cluster is a Raft group with
  one member per replica (`x-initial-cluster-size`, three by default); each
  keeps the log, written by the group's state machine so that every member
  numbers the messages alike. Publishes (from any node, over any protocol)
  are confirmed once a majority has written them, consumers read any
  member's log, a stream survives the loss of a member, and a member that
  was away or is new catches up from the leader's log or its snapshot. See
  [docs/design/v2.3-replicated-streams.md](docs/design/v2.3-replicated-streams.md).
- Queue objects of the management API report a replicated stream's real
  `leader`, `members` and `online`.
- The chaos test covers a replicated stream: after the faults every node
  must return every confirmed message, none that was not published, and the
  same messages at the same offsets.

### Not yet

- Consuming a stream on a node that is not one of its replicas, adding and
  removing replicas, and the stream protocol's `Metadata` pointing at the
  leader and the replicas.

## v2.2.0

### Changed

- A quorum queue no longer keeps its backlog in memory. Every member keeps
  at most 2048 ready messages (8 MiB of bodies) and pages the rest to disk,
  as a classic queue does, so a backlog larger than memory is possible. The
  leader's queue pages as well, and is rebuilt from the paged messages after
  a failover.
- Raft snapshots of a quorum queue are written to a file and sent to a
  member that falls behind in 1 MiB chunks, instead of being built whole in
  memory.
- A Raft group keeps in memory at most 8 MiB of entry data (a leader waits
  for its followers up to four times that): the rest is read back from the
  write-ahead log when needed.
- A leader keeps at most 8 MiB of entry data in flight to each follower
  (it was only limited by count, to 256 appends of 1 MiB).

### Fixed

- A new Raft group kept a copy of every entry in the storage's memory until
  its next snapshot, so a quorum queue's backlog still grew the heap on
  every member.
- A member restarting with a large log loaded all of it, data included,
  while replaying the write-ahead log, and asked for all of its committed
  entries at once; with a backlog larger than memory it was killed before it
  could rejoin the cluster. Replay keeps one megabyte of data per group and
  committed entries are applied in batches.
- A leader catching up a follower on a large log ran out of memory (see the
  in-flight limit above).

### Added

- `test/memory`: three nodes limited to 256 MiB each take a quorum queue
  backlog of 1 GiB while one node is killed, and the leader is killed before
  the backlog is consumed; every message must come back intact and no node
  may run out of memory. The nodes peak at 130 to 160 MiB.
- Raft group status reports the entry data its log keeps in memory
  (`LogBytes`).

## v2.1.2

### Fixed

- A queue whose backlog was paged out of memory could deliver the wrong
  message: reading messages back from the segment being written could take
  an earlier message's record for the one asked for. Present since v1.1.0
  in classic queues with more than 2048 messages (or 8 MiB) ready; found by
  a test that failed intermittently in CI.

### Changed

- The Raft storage no longer keeps a second in-memory copy of each running
  group's log; a group restarted in the same process reads its log back
  from the WAL.

### Added

- `test/chaos`: a 3-node cluster under partitions, frozen and killed nodes
  and a lost majority, checking that no confirmed message is lost and that
  the nodes agree once healed.

## v2.1.1

### Fixed

- A data race between AMQP 0-9-1 connections starting at the same time
  (each wrote the server's configuration defaults), which failed the race
  detector in CI.

## v2.1.0

### Added

- Quorum queues are replicated in a cluster: each one is a Raft group on
  `x-quorum-initial-group-size` nodes (default 3), led by the declaring
  node. Publishes are confirmed once a majority has written them, and
  consumers, gets and acknowledgements work from any node. When the leader
  is lost another member takes over with the same messages, redelivering
  those not acknowledged. Without a majority, publishes are nacked after 60
  seconds. Members keep their messages across restarts.
- `rabbitmq-queues quorum_status`, `add_member`, `delete_member`, `grow`,
  `shrink`, `rebalance` and `check_if_node_is_quorum_critical`, with
  RabbitMQ's tables, TSV and JSON output and exit codes. The
  `node-is-quorum-critical` health check reports the queues (and the
  metadata store) that would lose their majority, and
  `POST /api/rebalance/queues` moves quorum queue leaders.
- Quorum queues in the management API carry `leader`, `members` and
  `online`.
- `test/cluster` covers quorum queues and `rabbitmq-queues`.

### Changed

- Raft commits are faster: the leader sends entries before writing them
  itself and does not sync a state that only moves the commit index.

### Fixed

- A declare or delete through a node that does not hold the queue reported
  a message count up to half a second old.

### Not yet supported in a cluster

- Stream replication (v2.2); non-voting quorum queue members. Quorum queue
  members keep their messages in memory as well as on disk.

## v2.0.0

### Added

- Clustering of BunnyMQ nodes, configured as a RabbitMQ cluster is:
  `cluster_formation.peer_discovery_backend` (`classic_config` or `dns`),
  the Erlang cookie (`RABBITMQ_ERLANG_COOKIE` or `.erlang.cookie`) and port
  25672 (`RABBITMQ_DIST_PORT`). Nodes form or join the cluster at startup
  and rejoin it on restart.
- Vhosts, exchanges, queues, bindings, users, permissions, policies,
  parameters and limits are replicated with Raft (an in-house
  implementation, still without dependencies). Without a majority, changes
  fail after 30 seconds with RabbitMQ's `541 INTERNAL_ERROR` texts, while
  passive declares, redeclares and publishes to local queues keep working.
- Classic queues live on the declaring node and are used from every node:
  publishes with confirms, consumers with prefetch and flow control,
  acknowledgements, `basic.get`, purge and exclusive queues. When a queue's
  node is down it is reported `down`, consuming answers RabbitMQ's
  `process is stopped by supervisor`, publishes are nacked, consumers on
  other nodes are cancelled and the node's exclusive queues are deleted
  (its transient queues when it restarts or is forgotten).
- The management API and UI show the whole cluster: every node's
  connections, channels and consumers, queue nodes and states, `/api/nodes`
  with `cluster_links` and down nodes, overview totals and listeners
  (`clustering` on 25672).
- `rabbitmqctl cluster_status` in RabbitMQ's text and JSON formats,
  `join_cluster`, `forget_cluster_node`, and `stop_app` and `start_app` so
  RabbitMQ's join procedure works.
- Dynamic shovels and federation links run on one node of the cluster and
  move when it goes down.
- `test/cluster`: a differential suite that plays the same scenario on a
  3-node RabbitMQ 4.3.8 cluster and a 3-node BunnyMQ cluster, with stopped
  nodes and a lost majority.

### Not yet supported in a cluster

- Quorum queue replication (v2.1) and stream replication (v2.2); consuming a
  stream held by another node answers `540 NOT_IMPLEMENTED`.
- `reset`, `force_reset`, queue leader locators and `rebalance`.

## v1.7.0

### Added

- The `rabbitmq_federation` and `rabbitmq_federation_management` plugins:
  federated exchanges and queues from `federation-upstream` and
  `federation-upstream-set` parameters and the `federation-upstream`,
  `federation-upstream-set` and `federation-upstream-pattern` policy keys,
  with RabbitMQ's upstream queues, `x-federation-upstream` exchanges,
  `x-bound-from` and `x-received-from` headers, `max-hops`, acknowledgement
  modes and cleanup. `/api/federation-links`, `rabbitmqctl federation_status`
  and `restart_federation_link`, and the Federation Status and Federation
  Upstreams pages of the UI report and manage the links.

### Fixed

- `rabbitmqctl list_parameters` and `shovel_status` with `--formatter json`
  print RabbitMQ's streamed JSON, with its key order and without escaping
  `<`, `>` and `&`.

## v1.6.0

### Added

- Runtime parameters: `/api/parameters` lists, sets and clears the
  parameters of enabled components, `rabbitmqctl set_parameter`,
  `clear_parameter` and `list_parameters` work, definitions export and import
  them, and the event exchange publishes `parameter.set` and
  `parameter.cleared`.
- The `rabbitmq_shovel` and `rabbitmq_shovel_management` plugins: dynamic
  AMQP 0-9-1 shovels between queues and exchanges, on this node (direct
  connections) or remote brokers (with TLS), with RabbitMQ's acknowledgement
  modes, `src-delete-after`, reconnection, forwarding headers and publish
  properties. `/api/shovels`, `rabbitmqctl shovel_status`, `restart_shovel`
  and `delete_shovel`, and the Shovel Status and Shovel Management pages of
  the UI report and manage them.
- Direct connections, as RabbitMQ's internal clients use: listed with type
  `direct` and protocol `Direct 0-9-1`.

## v1.5.0

### Added

- The firehose tracer also traces MQTT, STOMP and AMQP 1.0 publishes and
  deliveries, as RabbitMQ does.
- MQTT clients choose the vhost with a `vhost:user` username, as in RabbitMQ,
  and `mqtt.ignore_colons_in_username` turns it off.
- STOMP clients choose the vhost with the CONNECT `host` header, as in
  RabbitMQ.
- MQTT 3.1 (`MQIsdp`) clients are accepted, as in RabbitMQ.
- The stream protocol's `ResolveOffsetSpec` command (31), as in RabbitMQ
  4.3.
- AMQP 1.0 dynamic sources and targets: `temporary-queue` termini get an
  exclusive queue deleted with the link, and `rabbitmq:volatile-queue`
  sources a direct reply-to address, as in RabbitMQ 4.3.
- AMQP 1.0 property and SQL filter expressions on streams, as in RabbitMQ
  4.3.
- `mqtt.mailbox_soft_limit`: the QoS 0 session queue drops its oldest
  messages while more than the limit (200) wait for a slow client, as in
  RabbitMQ.
- The event exchange publishes authentication, connection, channel and
  consumer events for MQTT, STOMP, AMQP 1.0 and stream protocol clients, and
  events for operator policies, user limits and topic permissions, with
  RabbitMQ's headers.
- Sample history in the management API: with `lengths_age`, `msg_rates_age`
  or `data_rates_age` (and their `_incr`), `*_details` carry `samples`,
  `avg` and `avg_rate`, as in RabbitMQ. Queues report
  `messages_ready_details` and `messages_unacknowledged_details`, and the
  UI charts show the broker's history instead of what the open page
  sampled.
- The `rabbitmq_tracing` plugin: `/api/traces` and `/api/trace-files` log
  the firehose to files in `tracing.dir`, as JSON lines or RabbitMQ's text
  records, with a Tracing page in the UI. `tracing.dir`, `tracing.username`
  and `tracing.password` are read from `rabbitmq.conf`.

### Fixed

- SEND to a STOMP `/queue/...` destination declares the queue, and such
  queues are durable by default and take the `x-` argument headers, as in
  RabbitMQ.
- Refused MQTT logins are answered after RabbitMQ's 3 second delay, a
  missing vhost is refused before the login as bad credentials, and MQTT 5
  clients refused a vhost get "not authorized" (`0x87`).
- A vhost deleted while traced is traced again when it is recreated, as in
  RabbitMQ.
- Firehose trace messages include an empty `headers` table when the message
  has one.
- Deleting a queue publishes `binding.deleted` for each of its bindings, and
  `queue.created` carries the fields RabbitMQ gives each queue type.
- The management API lists MQTT, STOMP and AMQP 1.0 connections with
  RabbitMQ's protocol labels (`MQTT 3-1-1`, `MQTT 5-0`, `STOMP 1.2`,
  `AMQP 1-0`), and MQTT connections with their client identifier as client
  properties.
- An unknown MQTT protocol name or level closes the connection without a
  CONNACK, and an empty client identifier without a clean session is
  refused before MQTT 5, as in RabbitMQ.
- AMQP 1.0 attaches are answered with RabbitMQ's source: the filters in
  place, the distribution mode (`copy` for streams, `move` otherwise), the
  supported outcomes and the default outcome.
- Queues, exchanges and bindings declared by MQTT, STOMP and stream protocol
  clients name the client's user in their events, not `rmq-internal`.

## v1.4.0

### Added

- Authentication backends: `auth_backends` chains `internal`, `http`,
  `cache`, `oauth2` and `ldap` as RabbitMQ does, including separate
  `authn`/`authz` backends. They apply to AMQP 0-9-1, AMQP 1.0, MQTT, STOMP,
  the stream protocol and the management API, with RabbitMQ's refusal
  messages.
- The HTTP backend (`rabbitmq_auth_backend_http`): the same user, vhost,
  resource and topic requests as RabbitMQ, with GET or POST.
- The cache backend (`rabbitmq_auth_backend_cache`), with `cache_ttl` and
  `cache_refusals`.
- The OAuth 2 backend (`rabbitmq_auth_backend_oauth2`): JWT access tokens
  signed with configured keys or a JWKS, several resource servers, scope
  prefixes, aliases, extra scope claims and rich authorization requests.
  Expired tokens close AMQP 0-9-1 connections, and `update-secret` renews
  them. The management API accepts tokens as `Bearer` credentials.
- The LDAP backend (`rabbitmq_auth_backend_ldap`): user binds, DN lookups,
  StartTLS and LDAPS, and RabbitMQ's query language for tags and vhost,
  resource and topic access. The LDAP client is built in, with no new
  dependencies.
- A per-channel permission cache for users of external backends, as in
  RabbitMQ.

### Fixed

- A passive declare is allowed with any permission on the resource, as in
  RabbitMQ, instead of needing configure.
- Refusals for a missing vhost or a vhost the user cannot access close the
  connection with RabbitMQ's `NOT_ALLOWED` messages, and the management API
  answers failed logins with RabbitMQ's `401` bodies.

## v1.3.0

### Added

- The `x-consistent-hash` exchange type, enabled with the
  `rabbitmq_consistent_hash_exchange` plugin as in RabbitMQ. It hashes the
  routing key, a header or a property exactly as the plugin does, so messages
  land in the same queue as on RabbitMQ.
- The `x-modulus-hash` and `x-local-random` exchange types, built into
  RabbitMQ 4.
- The firehose tracer: the `amq.rabbitmq.trace` exchange in every vhost,
  `rabbitmqctl trace_on` and `trace_off`, and the vhost `tracing` field of the
  management API. AMQP 0-9-1 publishes and deliveries are traced with
  RabbitMQ's routing keys and headers.
- The event exchange: with `rabbitmq_event_exchange` enabled, the default
  vhost's `amq.rabbitmq.event` exchange receives RabbitMQ's events
  (connections, channels, consumers, queues, exchanges, bindings, users,
  permissions, policies, limits and vhosts) with the same names and headers.
- Sender-selected distribution: the `CC` and `BCC` headers add routing keys,
  and `BCC` is removed before delivery.

### Fixed

- With publisher confirms turned on after some publishes on the same
  channel, the first confirm carried the wrong delivery tag and clients
  waited for it forever.
- AMQP 0-9-1 header tables are written with their keys in a fixed order, so
  the headers of a message converted from MQTT come out the same every time
  and in the order RabbitMQ uses.
- An `INTERNAL_ERROR` now closes the connection, as in RabbitMQ, instead of
  only the channel.

## v1.2.0

### Fixed

- A full disk no longer breaks a durable queue for good. A failed write was
  remembered forever, so the queue refused every message even after its
  consumers freed the disk. Without `sync_writes`, publishers could also be
  confirmed for messages that were never written. Now the unwritten records
  stay buffered and their confirms are held back. They are written, and
  confirmed, as soon as there is room again. New publishes are refused only
  while the disk is still full.
- The disk alarm is checked more often as free space nears the limit, as in
  RabbitMQ, so fast publishers are blocked before the disk fills. Before, it
  was checked once a second.
- Definitions exports leave out `"internal": false` on exchanges, as
  RabbitMQ does. Internal exchanges are still exported, with
  `"internal": true`. RabbitMQ leaves them out but keeps their bindings,
  which makes its own export fail to import.

### Added

- `docs/migration.md`: how to move from RabbitMQ, either by draining the
  queues first or without downtime with RabbitMQ's shovel. Every step is
  rehearsed by `test/migration/run.sh` against RabbitMQ 4.3.8: definitions,
  password hashes, policies, limits, the messages of classic and quorum
  queues with their properties and order, and routing afterwards. It also
  runs weekly in the `differential` workflow.
- `test/soak/`: a soak test. It runs mixed load while the broker is killed
  or restarted, then fills the disk up to the alarm and then completely, and
  checks that no confirmed message is lost or corrupted and that memory stays
  flat. Every container has CPU, memory and disk limits. The `soak` workflow
  runs it for hours on a GitHub runner.

### Changed

- The management UI uses the project's rabbit icon as its favicon
  (`/favicon.ico`).

## v1.1.0

Correctness and drop-in release. Every change below was checked against
RabbitMQ 4.3.8: AMQP 0-9-1 behaviour with the differential suite (28
scenarios), AMQP 1.0 with RabbitMQ's own AMQP 1.0 client (19 scenarios), MQTT
with paho-mqtt, pika and raw packets (15 scenarios), limits and topic permissions (11
scenarios), streams (10 scenarios), the stream protocol with raw frames (10
scenarios), STOMP (5 scenarios), the management API with the HTTP differential (121 requests), and
the image itself with the drop-in test.

### Fixed

- RabbitMQ's Java stream client (and stream-perf-test) works: BunnyMQ
  closed the connection when the client answered `Tune` with the response
  key, did not answer a `Subscribe` or `Create` sent without its (empty)
  properties map, and deleting a stream while publishers were still sending
  could wait forever for the log to close.
- Integer arguments of durable queues, exchanges, bindings and policies keep
  their type across a restart. They came back as floating point numbers, so a
  client redeclaring its queue with the same `x-max-length` after a broker
  restart got `PRECONDITION_FAILED`, and headers bindings on integer values
  stopped matching.
- The management UI's static files are served without credentials, like
  RabbitMQ's; the API still requires them.
- `x-stream-max-segment-size-bytes` below 4096 or above 3000000000 is refused
  with RabbitMQ's errors.
- Messages published to a stream without a delivery mode read back with
  delivery mode 1, and AMQP 0-9-1 messages converted to AMQP 1.0 no longer
  carry an empty properties section, as in RabbitMQ.
- MQTT deliveries that come back to a resumed session carry the DUP flag and
  keep their order; they were requeued in random order without it.
- MQTT follows RabbitMQ's QoS: QoS 2 subscriptions are granted QoS 1, MQTT
  3.1.1 QoS 2 publishes and wills are downgraded to QoS 1 and MQTT 5 ones are
  refused with "QoS not supported" (`0x9B`). BunnyMQ ran the QoS 2 flow.
- MQTT subscriptions are checked against the configure, write and read
  permissions of their queue and read on `amq.topic`, and publishes against
  write on `amq.topic`, closing the connection like RabbitMQ.
- MQTT sessions use RabbitMQ's queues (`mqtt-subscription-<client id>qos0`
  and `qos1`), durable, exclusive for sessions that end with the connection
  and with `x-expires` (capped at a day) otherwise. MQTT 3.1.1 persistent
  sessions did not survive a restart, and MQTT 5 sessions without an expiry
  interval outlived the connection.
- A connection with a client identifier already connected now takes the
  session over (MQTT 5: "session taken over"), and a reconnecting client
  resumes its persistent session's subscriptions.
- MQTT 5 CONNACK carries RabbitMQ's properties: shared subscription
  availability, maximum QoS, session expiry, topic alias maximum and maximum
  packet size; assigned client identifiers have RabbitMQ's form.
- `user_id` and `expiration` are validated on publish (AMQP 0-9-1 and STOMP)
  with RabbitMQ's 406 errors; BunnyMQ accepted any user id, which let a client
  impersonate another user, and any expiration.
- STOMP frames are converted like RabbitMQ: SEND headers such as `priority`,
  `correlation-id`, `reply-to`, `expiration`, `amqp-message-id`, `timestamp`,
  `type`, `user-id` and `app-id` become AMQP properties instead of headers, a
  repeated header keeps its first value and `message-id` is refused. MESSAGE
  frames carry the message's properties and string and integer headers,
  `redelivered`, and a destination built from the exchange and routing key;
  BunnyMQ sent only `content-type` and the destination of the SEND.
- AMQP 1.0: a queue deleted while a receiving link attaches no longer leaves
  the link in the management registry (a data race between the attach and
  the queue's cancellation).
- 64-bit integers in AMQP 0-9-1 field tables are sent as the signed long `l`,
  as RabbitMQ does, and `l` is read as signed. BunnyMQ sent `L`, which clients
  such as the Java one reject, for headers such as `x-death` counts.
- Messages dead-lettered after a delivery (rejected) arrive in the
  dead-letter queue marked redelivered, as in RabbitMQ.
- `x-delivery-limit` is refused for classic queues and accepted with any value
  for quorum queues, as in RabbitMQ 4.3; BunnyMQ refused negative limits.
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
- Redeclaring an exchange or queue follows RabbitMQ's equivalence rules:
  passive declarations never compare properties (BunnyMQ answered 406 to a
  passive declare of an existing exchange), exchanges compare only type, flags
  and `alternate-exchange`, and queues compare their flags and RabbitMQ's list of
  `x-*` arguments, so unknown arguments and `x-delivery-limit` no longer make a
  redeclaration fail. Integers compare by value across AMQP integer types.
- Channel and connection errors carry RabbitMQ's reply texts, e.g.
  `PRECONDITION_FAILED - inequivalent arg 'durable' for queue 'q' in vhost '/':
  received 'false' but current is 'true'`, `NOT_FOUND - no queue 'q' in vhost
  '/'` and the `RESOURCE_LOCKED` exclusive-queue message.
- A closed broker no longer rewrites its metadata when connections finish
  closing after shutdown.
- Topic exchanges treat an empty routing key as having no words, like RabbitMQ:
  `*`, `#.*` and `#.` no longer match it.
- Queue arguments are validated like RabbitMQ (`x-message-ttl`, `x-expires`,
  `x-max-length`, `x-max-length-bytes`, `x-max-priority`, `x-overflow`,
  `x-queue-mode`, `x-queue-type`, `x-dead-letter-*`,
  `x-single-active-consumer`): invalid values fail with
  `PRECONDITION_FAILED` instead of being ignored.
- Management "get messages" with requeue returned the same message `count`
  times; it now returns consecutive messages and marks requeued ones as
  redelivered. `message_count` is the number left after each fetch, as in
  `basic.get-ok`, and messages without properties report `properties: []`.
- The queue dispatcher could skip a consumer in the round-robin, and crash when
  a consumer stopped accepting deliveries between two checks.

### Changed

- Policies are validated like RabbitMQ's: a bad pattern, `apply-to` or
  definition value is refused with 400 and RabbitMQ's reason (and
  `rabbitmqctl set_policy` exits with code 69), and `apply-to` defaults to
  `all` instead of `queues`.
- Streams are no longer fsynced before publishers are confirmed, as in
  RabbitMQ: their data is handed to the operating system, which writes it out.
  `sync_writes` still applies to queues. An fsync per chunk capped a stream at
  the disk's sync rate.
- The stream protocol forwards messages as they were published: they are no
  longer parsed as AMQP 1.0 when published or read back for stream protocol
  consumers. Chunks are at most 1 MiB, and the buffers to write, read and
  deliver them are reused. With 4 CPUs, one producer and one consumer with
  stream-perf-test went from about 150k to about 340k msg/s, on par with
  RabbitMQ.
- Garbage is collected and freed memory returned to the operating system as
  soon as the broker goes quiet after a busy period, so its footprint drops
  back after a backlog is drained instead of staying at its peak for minutes.
  The per-message entry each queue keeps in memory went from 104 to 64 bytes.

- AMQP 1.0 clients must authenticate with SASL, as in RabbitMQ 4; plain
  `queue://`, `exchange://` and `topic://` addresses are no longer accepted,
  and `/exchanges/:x` targets route with an empty routing key (the message
  subject is used only by RabbitMQ 3 addresses), as in RabbitMQ 4.
- Persistent messages are stored like RabbitMQ's classic queues: each durable
  queue keeps a directory of segment files, an acknowledgement flags its record
  in place and fully acknowledged segments are deleted. Logs are no longer
  rewritten (compacted), so acknowledging is cheap however long the queue is.
  1.x queue logs are migrated automatically on start.
- Group commit: one goroutine writes and fsyncs every queue with pending data
  in batches, outside the queue locks, instead of an fsync per message under
  the queue lock. Publisher confirms are sent asynchronously once the message
  is on disk, in order and coalesced with `multiple`; publishers are no longer
  blocked by the disk. `tx.commit-ok` and the acknowledgements of the other
  protocols also wait for the batch. Persistent publishes without confirms are
  fsynced at least every 200 ms, as in RabbitMQ. With RabbitMQ's PerfTest on 4
  CPUs, persistent publishing with confirms went from about 950 to 59,000
  messages per second (RabbitMQ 4.3.8: 46,000), and filling a persistent backlog
  from about 1,000 to 65,000 per second (RabbitMQ: 41,000).
- Stored messages use a typed binary encoding instead of JSON metadata: header
  values keep their exact AMQP type across restarts (integers used to come back
  as floating point numbers, re-encoded as doubles), and encoding is several
  times cheaper.
- Compiled permission patterns are cached; every publish used to compile the
  user's write regular expression.
- Queues page their backlog out of memory, like RabbitMQ's classic queues: only
  the first 2048 ready messages (at most 8 MiB of bodies) stay in memory, the
  rest is read back from the message store in batches as it reaches the head.
  Transient messages and non-durable queues page to a temporary store that is
  not recovered. Recovering a durable queue no longer loads every message. With
  a 300,000-message backlog of 1 KB messages the broker uses 118 MiB instead of
  564 MiB (RabbitMQ 4.3.8: 202 MiB). Priority queues keep one FIFO per
  priority, like RabbitMQ's `rabbit_priority_queue`, and page each one, so a
  large priority backlog no longer stays in memory; publishing to them is no
  longer O(n) in the queue length.
- MQTT follows RabbitMQ 4.3's message conversion (`mc_mqtt`): routing keys
  reach MQTT subscribers with `.` turned into `/` (BunnyMQ restored the
  publisher's spelling from an `x-mqtt-topic` header); QoS 1 and 2 publishes are
  persistent and QoS 0 ones transient, and non-persistent messages reach MQTT
  subscribers at QoS 0; the MQTT 5 content type, correlation data, response
  topic, message expiry and user properties map to AMQP 0-9-1 properties and
  headers and back. The `x-mqtt-topic` header is no longer added.
- Retained MQTT messages follow RabbitMQ 4.3: they are kept per vhost on disk
  and survive restarts, are delivered only to subscriptions whose filter is
  exactly their topic, at the lower of the message and subscription QoS, with
  their MQTT 5 properties and the remaining message expiry interval, and
  expire. They were held in memory, global to the broker, and matched against
  wildcard filters.
- The Go garbage collector's soft memory limit is set to RabbitMQ's memory
  alarm threshold (60% of the available memory) unless `GOMEMLIMIT` is set.
- Routing no longer scans every binding: direct exchanges look the routing key
  up in a map and topic exchanges walk a trie of words, as RabbitMQ does, and
  duplicate-binding checks use an index. With 10,000 topic bindings (one per
  MQTT subscription, say) routing a message takes about 200 ns instead of
  evaluating every pattern. Routing allocates less per publish.
- A consumer that reads its socket slowly no longer stalls a queue it shares
  with other consumers. AMQP and STOMP connections queue outgoing frames for a
  writer goroutine; once 4 MiB are waiting, the connection's consumers are
  skipped until the backlog drains below 1 MiB. Before, one stalled client
  blocked deliveries to every consumer of the queue.
- Only durable queues, exchanges and bindings survive a restart, as in
  RabbitMQ.
- The management API enforces RabbitMQ user tags. Users need a management tag
  to log in; users, permissions and definitions need `administrator`; policy
  changes need `policymaker`. The default user gets `administrator`, also on
  upgrade when no administrator exists.
- `PUT /api/users/{name}` no longer grants permissions and accepts tags as a
  comma-separated string, as in RabbitMQ.
- New passwords are hashed with `rabbit_password_hashing_sha256`, RabbitMQ's
  default, so exported definitions load in RabbitMQ. Existing PBKDF2 hashes
  keep working; `password_hashing_module` selects SHA-512 or MD5.
- Default listeners bind every interface by port (`:5672`) and the default node
  name is `rabbit@<hostname>`.
- The image follows the official RabbitMQ image layout: the volume is
  `/var/lib/rabbitmq` (data in `/var/lib/rabbitmq/bunnymq`), configuration in
  `/etc/rabbitmq`, the entrypoint is `docker-entrypoint.sh` with
  `rabbitmq-server` as the command, and the broker runs as the `rabbitmq` user
  (uid 999): started as root, the entrypoint hands the volume over and drops
  privileges, so volumes created by RabbitMQ can be reused. Data in
  `/var/lib/bunnymq` from earlier images is still used when present, and
  `serve`, `/bunnymq healthcheck` and the other old commands keep working.
- The image healthcheck runs `rabbitmq-diagnostics -q ping`.
- Management API errors use RabbitMQ's statuses: missing objects return 404
  with `{"error":"Object Not Found","reason":"Not Found"}`, invalid
  declarations 400 and reserved names 401.
- `PUT /api/queues/...` and `PUT /api/exchanges/...` default to
  `durable: false` and answer 201 when created and 204 when they existed; the
  exchange type defaults to `direct`. Purging a queue answers 204.
- Message properties in the management API use RabbitMQ's snake_case names
  (`content_type`, `delivery_mode`, ...).
- `GET /api/definitions` no longer exports `amq.*` exchanges and includes the
  cluster name, like RabbitMQ.
- `/metrics` on the management port now serves the same `rabbitmq_*` metrics as
  the Prometheus listener. The previous `bunnymq_*` metric names are gone.
- Queues declared without `x-queue-type` record `x-queue-type: classic` (or the
  vhost's default queue type) in their arguments, like RabbitMQ 4. Redeclaring
  with or without an explicit `classic` type is equivalent, including for
  queues stored by earlier releases.
- Binding `properties_key` values are encoded like RabbitMQ's (`order.%2A`,
  `~` for an empty key, `key~hash` with arguments); URLs accept the encoded and
  the plain routing key.

### Added

- `benchmark/`: a FastAPI application with a Celery worker, run with Docker
  Compose on RabbitMQ or BunnyMQ (picked with `BROKER`, same configuration
  files). `benchmark/run.sh` runs functional checks (chains, groups, retries,
  failures, countdowns, routing, large payloads, remote control, revoke),
  a throughput and latency run and memory measurements on both, and compares
  them.
- Operator policies, as in RabbitMQ: `/api/operator-policies`,
  `rabbitmqctl set_operator_policy`, `clear_operator_policy` and
  `list_operator_policies`, and a section on the UI's policies page. Only
  RabbitMQ's operator keys are accepted; numeric limits take the lowest of the
  queue argument, the policy and the operator policy, and queues report
  `operator_policy` and `effective_policy_definition`.
- Deprecated features: `/api/deprecated-features`,
  `/api/deprecated-features/used`, `rabbitmqctl list_deprecated_features`
  (`--used`) and an Admin page.
- The `rabbitmq_stream_management` plugin, enabled by default:
  `/api/stream/connections`, `/api/stream/publishers` and
  `/api/stream/consumers` (with their per-connection, per-vhost and
  per-stream views), stream consumers and details on stream queues, and a
  "Stream Connections" tab in the UI with each stream's publishers and
  consumers.
- A new management UI on port 15672 that covers what RabbitMQ's does for a
  single node: overview charts, node resources, connections, channels,
  exchanges, queues and streams (declare, bind, publish, get, purge, delete),
  users, virtual hosts, permissions, policies, limits, feature flags and
  definitions export/import. It logs in through the API like RabbitMQ's UI,
  refreshes live without resetting forms and has a dark mode.
- The management API reports connection traffic (`recv_oct`, `send_oct`,
  `recv_cnt`, `send_cnt` and rates), `message_stats` per vhost and
  `publish_in`/`publish_out` per exchange; the counters were always 0 or
  missing.
- The RabbitMQ stream protocol (the `rabbitmq_stream` plugin, port 5552 and
  5551 with TLS): publishing with confirms and deduplication of named
  publishers, chunk-based subscriptions with credit, offset specifications and
  filters, server-side offset tracking, `Deliver` v2, single active consumers,
  super streams (`CreateSuperStream`, `Route`, `Partitions`,
  `DeleteSuperStream`), stream statistics and metadata updates. Messages are
  shared with the other protocols, converted as RabbitMQ does. Stored
  offsets and publisher sequences live in tracking chunks of the stream's
  segments and survive restarts. New settings: `stream.listeners.*`,
  `stream.advertised_host`, `stream.advertised_port`, `stream.frame_max` and
  `stream.heartbeat`.
- MQTT 5 subscription identifiers and the no-local, retain-as-published and
  retain handling subscription options, stored like RabbitMQ in the binding's
  `x-mqtt-subscription-opts` argument so persistent sessions keep them.
- `mqtt.prefetch` (default 10, as in RabbitMQ; BunnyMQ allowed 100
  unacknowledged deliveries) and `mqtt.max_session_expiry_interval_seconds`.
- Stream queues (`x-queue-type: stream`) over AMQP 0-9-1, AMQP 1.0 and STOMP,
  stored in BunnyMQ's own segment files with chunk-level Bloom filters:
  offsets (`first`, `last`, `next`, numbers, timestamps, intervals), retention
  by `x-max-length-bytes` and `x-max-age` (also as policies), segment size,
  `x-stream-filter`/`x-stream-match-unfiltered`, and RabbitMQ 4.3's errors for
  refused arguments, `basic.get`, `queue.purge`, automatic acknowledgement and
  consumers without a prefetch. AMQP 1.0 receivers take the
  `rabbitmq:stream-*` source filters; STOMP subscriptions the
  `x-stream-offset`, `x-stream-filter` and `x-stream-match-unfiltered` headers.
- Topic permissions as in RabbitMQ: the `write` pattern is checked against
  the routing key of publishes and the `read` pattern against binding keys on
  topic exchanges, with `{username}`, `{vhost}` and (MQTT) `{client_id}`
  variables, over AMQP 0-9-1, MQTT and STOMP. Managed with
  `/api/topic-permissions`, `rabbitmqctl set_topic_permissions`,
  `clear_topic_permissions`, `list_topic_permissions` and
  `list_user_topic_permissions`, and kept in definitions.
- Virtual host limits (`max-connections`, `max-queues`) and user limits
  (`max-connections`, `max-channels`), refused with RabbitMQ's errors on
  every protocol. Managed with `/api/vhost-limits`, `/api/user-limits`,
  `rabbitmqctl set_vhost_limits`, `clear_vhost_limits`, `list_vhost_limits`,
  `set_user_limits`, `clear_user_limits` and `list_user_limits`, and kept in
  definitions (`vhost-limits` parameters and user `limits`).
- MQTT 5 subscriptions refused by topic permissions or the queue limit get the
  `0x87`/`0x97` SUBACK reason codes and close the connection, as in RabbitMQ;
  QoS 1 publishes that reach no queue are acknowledged with "no matching
  subscribers" (`0x10`).
- Native AMQP 1.0 following RabbitMQ 4.3.8, so RabbitMQ's AMQP 1.0 client
  libraries work unchanged:
  - The `/management` node (HTTP over AMQP link pair): declare, get, purge
    and delete queues; declare and delete exchanges; create, list and delete
    bindings, with RabbitMQ's status codes, bodies and error texts.
  - RabbitMQ 4 addresses: `/queues/:q` (which must exist),
    `/exchanges/:x` and `/exchanges/:x/:key`, and the anonymous terminus
    routing on each message's `to`. RabbitMQ 3 addresses (`/queue/`,
    `/exchange/`, `/topic/`, `/amq/queue/`) are refused as in RabbitMQ 4
    unless `deprecated_features.permit.amqp_address_v1 = true`.
  - Publish outcomes: accepted, released when unroutable, rejected with
    `amqp:resource-limit-exceeded` by a full `reject-publish` queue, with
    `amqp:not-found` for a missing exchange on the anonymous terminus.
    Durable messages are settled once on disk.
  - Consumer outcomes: accepted acknowledges, rejected dead-letters,
    released and modified requeue (`delivery-failed` counts against the
    quorum queue delivery limit, `undeliverable-here` dead-letters); a
    detached link returns its unsettled messages.
  - Messages are kept as published and delivered with a fresh header
    (`first-acquirer`, `delivery-count`) and message annotations
    (`x-exchange`, `x-routing-key`, dead-lettering and `x-opt-deaths`,
    `x-acquired-count`), and are converted to and from AMQP 0-9-1, MQTT and
    STOMP like RabbitMQ's message containers. Durable AMQP 1.0 messages are
    persisted with their sections.
  - Session windows, link credit with drain and echo, transfers split to the
    client's max frame size, pre-settled links, heartbeats, SASL PLAIN,
    AMQPLAIN and ANONYMOUS (`anonymous_login_user`/`anonymous_login_pass`,
    guest by default).
  - The open frame advertises the product `RabbitMQ` and version 4.3.8,
    which RabbitMQ's AMQP 1.0 clients require; the `information` and
    `platform` properties identify BunnyMQ.
  A new `amqp10-diff` differential suite runs these scenarios with
  `rabbitmq-amqp-python-client` against both brokers.
- The delayed message exchange (`x-delayed-message` exchanges with
  `x-delayed-type` and the `x-delay` header), built in and following the
  `rabbitmq_delayed_message_exchange` plugin on RabbitMQ 4.2: the same
  declaration errors, negated `x-delay` on delivery, returns and alternate
  exchange copies for the delayed publish, messages kept by exchange name and
  persisted for durable exchanges, and `messages_delayed` in the management
  API. A new `delayed-diff` differential suite compares it with the plugin.
- Quorum queue delivery limits, following RabbitMQ 4.3.8: returned messages
  carry `x-acquired-count` and, after failed returns (reject with requeue or a
  closed channel, not nack or recover), `x-delivery-count`. Past
  `x-delivery-limit` (default 20, `-1` for unlimited, also as the
  `delivery-limit` policy) the message is dead-lettered with reason
  `delivery_limit` or dropped, and
  `rabbitmq_global_messages_dead_lettered_delivery_limit_total` counts it.
- Consumer timeouts, following RabbitMQ 4.3.8: `consumer_timeout`,
  `consumer_timeout_response`, the `x-consumer-timeout` queue and consumer
  arguments and the `consumer-timeout` policy apply to quorum queues. A
  consumer holding a delivery past its timeout receives `basic.cancel` and
  its messages return to the queue (or its channel is closed with
  `close_channel`); the management API reports `consumer_timeout` per
  consumer. `x-consumer-timeout` is refused for classic queues, and
  `consumer_timeout` is no longer reported as an ignored setting.
- Memory and disk resource alarms, as in RabbitMQ: `vm_memory_high_watermark`
  and `disk_free_limit` (relative or absolute, with RabbitMQ's size units) are
  enforced instead of ignored. While an alarm is in effect, connections that
  publish are blocked after their next publish, AMQP 0-9-1 clients receive
  `connection.blocked`/`connection.unblocked`, and consumers keep draining
  queues. STOMP, MQTT and AMQP 1.0 publishers are blocked too. Alarms are
  reported by the alarm health checks (503), `/api/nodes`, the
  `rabbitmq_alarms_*` metrics, connection states `blocking`/`blocked`,
  `rabbitmq-diagnostics alarms`/`check_alarms`/`status` and
  `rabbitmqctl cluster_status`; `rabbitmqctl set_vm_memory_high_watermark`
  and `set_disk_free_limit` change the thresholds at runtime. Outputs were
  checked against RabbitMQ 4.3.8.
- Direct reply-to (`amq.rabbitmq.reply-to`) for AMQP 0-9-1 RPC clients:
  replies go straight to the requesting channel's no-ack consumer without a
  queue. Address lifetime, `basic.return` of replies to closed channels,
  `queue.declare` answers and the precondition errors follow RabbitMQ 4.3.8
  (new differential scenario). The `direct_reply_to` capability is now
  advertised.
- `GET /api/users/{name}` and `GET|PUT|DELETE /api/permissions/{vhost}/{user}`.
- Definitions import of RabbitMQ users (`rabbit_password_hashing_sha256`,
  `_sha512`, `_md5`) and permissions.
- RabbitMQ configuration: `rabbitmq.conf` (`RABBITMQ_CONFIG_FILE`) and
  `conf.d/*.conf` (`RABBITMQ_CONFIG_FILES`) are read for listeners, TLS,
  management and Prometheus ports, default user, vhost, tags and permissions,
  loopback users, heartbeat, frame and channel limits, maximum message size,
  cluster name, `load_definitions`, MQTT and STOMP vhosts and log level.
  Unsupported keys are logged and ignored.
- `enabled_plugins` (`RABBITMQ_ENABLED_PLUGINS_FILE`) decides which of the
  management, Prometheus, MQTT, STOMP, Web-STOMP and Web-MQTT listeners start.
- `RABBITMQ_DEFAULT_USER`, `RABBITMQ_DEFAULT_PASS`, `RABBITMQ_DEFAULT_VHOST`
  (and their `_FILE` variants), `RABBITMQ_NODENAME`, `RABBITMQ_NODE_PORT` and
  `RABBITMQ_NODE_IP_ADDRESS`.
- Definitions are loaded at boot (`load_definitions`, a file or a directory);
  when they declare users, the default user is not created.
- Client certificate verification (`ssl_options.cacertfile`, `verify`,
  `fail_if_no_peer_cert`), a startup failure when a port is busy and the
  "Server startup complete" log line.
- Management API endpoints, in RabbitMQ's format:
  - `/api/vhosts` (CRUD; the creating user gets full permissions),
    `/api/vhosts/{vhost}/permissions`, `/connections` and `/channels`.
  - `/api/exchanges/{vhost}/{name}` (GET, PUT, DELETE), its `bindings/source`,
    `bindings/destination` and `publish`.
  - `/api/queues/{vhost}`, `/api/queues/{vhost}/{name}/bindings` and
    `/actions`.
  - `/api/bindings/{vhost}/e/{exchange}/q/{queue}` and `.../e/{exchange}`
    (list, create, get and delete by properties key). Listings include the
    implicit default-exchange bindings.
  - `/api/connections/{name}` (GET and DELETE, which closes the connection
    with `CONNECTION_FORCED` and the `X-Reason` header), its channels,
    `/api/channels/{name}` and `/api/consumers[/{vhost}]`, with
    RabbitMQ-style names (`client:port -> server:port`), client properties and
    `user_provided_name`.
  - `/api/health/checks/*` (alarms, local-alarms, port-listener,
    protocol-listener, virtual-hosts, certificate-expiration,
    node-is-quorum-critical, is-in-service, ready-to-serve-clients and more)
    and `/api/aliveness-test/{vhost}`.
  - `/api/cluster-name`, `/api/nodes/{node}`, `/api/definitions/{vhost}`,
    `/api/users/without-permissions`, `/api/users/bulk-delete`,
    `/api/users/{name}/permissions`, `/api/policies/{vhost}[/{name}]`,
    `/api/feature-flags`, `/api/global-parameters`, `/api/extensions` and
    `/api/auth`.
  - Read-only empty answers for `/api/parameters`; writes to it return 400
    because BunnyMQ does not implement it.
- List endpoints support `page`, `page_size`, `name`, `use_regex`, `sort`,
  `sort_reverse` and `columns`, and show management users only the vhosts
  they can access (and only their own connections).
- Queue, vhost and overview statistics include byte counts, policy, idle time
  and `message_stats` with per-second rates.
- `rabbitmqctl`, `rabbitmq-diagnostics`, `rabbitmq-plugins`,
  `rabbitmq-queues` and `rabbitmq-upgrade`, with RabbitMQ's output, options
  (`-q`, `-s`, `-n`, `-t`, `-p`, `--formatter json`) and exit codes. They
  manage the running broker through a control socket in the data directory.
  - `rabbitmqctl`: `status`, `cluster_status`, `await_startup`, `list_queues`,
    `list_exchanges`, `list_bindings`, `list_connections`, `list_channels`,
    `list_consumers`, `list_users`, `list_vhosts`, `list_permissions`,
    `list_user_permissions`, `list_policies`, `add_user`, `delete_user`,
    `change_password`, `authenticate_user`, `set_user_tags`,
    `set_permissions`, `clear_permissions`, `add_vhost`, `delete_vhost`,
    `set_policy`, `clear_policy`, `purge_queue`, `delete_queue`,
    `close_connection`, `close_all_connections`, `import_definitions`,
    `export_definitions`, `set_cluster_name`, `stop` and more.
  - `rabbitmq-diagnostics`: `ping`, `check_running`, `check_local_alarms`,
    `check_alarms`, `check_port_connectivity`, `check_port_listener`,
    `check_protocol_listener`, `check_virtual_hosts`,
    `check_certificate_expiration`, `status`, `listeners`, `server_version`
    and more.
  - `rabbitmq-plugins enable|disable|set|list` edit `enabled_plugins`
    (`--offline` works, so Dockerfiles `FROM rabbitmq` keep building);
    unsupported plugins are accepted with a warning.
  - Clustering commands (`join_cluster`, `reset`, ...) fail with a clear
    message: BunnyMQ is a single node.
- A minimal `/bin/sh` and `curl` in the image, so string-form healthchecks
  (`test: rabbitmq-diagnostics -q ping`), `docker exec ... sh -c` and
  Dockerfile `RUN` lines work in the scratch image.
- Prometheus endpoint on port 15692 (`prometheus.tcp.port`), as served by the
  `rabbitmq_prometheus` plugin: `/metrics` (aggregated, or per object with
  `prometheus.return_per_object_metrics = true`), `/metrics/per-object` and
  `/metrics/detailed?family=queue_coarse_metrics|queue_consumer_count|queue_metrics`.
  Metric names, types and labels follow RabbitMQ 4.3 (`rabbitmq_identity_info`,
  `rabbitmq_queue_messages_ready`, `rabbitmq_global_messages_*`,
  `rabbitmq_channel_messages_*`, connection, channel and queue churn,
  memory, disk and file descriptors), so existing dashboards and alerts work.
- `test/compat/differential` gains `http-diff`, which sends the same management
  API requests to BunnyMQ and RabbitMQ and compares status codes and bodies;
  both brokers now read the same `rabbitmq.conf` and `enabled_plugins`.
- `test/compat/dropin/run.sh` starts one unmodified compose file (RabbitMQ
  configuration, definitions, plugins, CLI health check) with the RabbitMQ image
  and then with BunnyMQ's, and checks that clients and `rabbitmqctl` see the
  same broker.
- Documentation for the RabbitMQ configuration, plugins, command line tools,
  Prometheus endpoint and image layout.
- `messages_ram`, `messages_ready_ram`, `messages_unacknowledged_ram`,
  `message_bytes_ram`, `messages_paged_out` and `message_bytes_paged_out` in the
  management API's queue objects, and `rabbitmq_queue_messages_ram`,
  `_ram_bytes`, `_paged_out` and `_paged_out_bytes` Prometheus metrics.
- `test/perf/run.sh` (`make perf`) compares BunnyMQ and RabbitMQ 4.3.8 with
  RabbitMQ's PerfTest: transient and persistent throughput, publisher confirms,
  several queues, backlog fill and drain, latency and memory.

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
