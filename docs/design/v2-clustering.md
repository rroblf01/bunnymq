# Design: clustering (BunnyMQ v2.0)

Status: **approved** (2026-12-14), with the four decisions of section 7 as
written. v2.0 (metadata and classic queues) is implemented; see section 8.

## 1. Goal

Run several BunnyMQ nodes as one broker, behaving like a RabbitMQ 4.3
cluster to clients, operators and the Docker image's configuration:

- a client can connect to any node and reach every queue and exchange;
- metadata (vhosts, users, permissions, exchanges, queues, bindings,
  policies, parameters, limits) is the same on every node and survives the
  loss of a minority of nodes;
- quorum queues and streams are replicated and keep accepting and
  delivering messages while a majority of their members is up;
- `rabbitmqctl cluster_status`, `join_cluster`, `forget_cluster_node`, the
  management API's `/api/nodes` and the peer discovery settings of
  `rabbitmq.conf` work as in RabbitMQ.

A single node with no cluster settings keeps working exactly as v1.x does,
with the same data directory. Clustering is opt-in.

### Non-goals

- **Joining a RabbitMQ cluster, or RabbitMQ nodes joining a BunnyMQ
  cluster.** That needs Erlang distribution (epmd, the distribution
  protocol, the Erlang term formats of every internal message, Khepri's and
  Ra's wire formats). The cluster is BunnyMQ-only; moving from RabbitMQ stays
  the shovel or definitions-plus-drain route of `docs/migration.md`.
- Classic queue mirroring: RabbitMQ 4 removed it.
- Mnesia-era partition handling modes (`pause_minority`, `autoheal`): 4.3
  has none, since Khepri (Raft) settles who may change metadata.
- Third-party dependencies: everything, Raft included, is written in-house,
  as the store was.

## 2. The model to copy: RabbitMQ 4.3

| Concern | RabbitMQ 4.3 | Behaviour clients and operators see |
| --- | --- | --- |
| Metadata | Khepri, a Raft-replicated tree on every node (`khepri_db` is a *required* feature flag; Mnesia is gone) | Declares, binds and policy changes need a majority; a minority node refuses them (`timeout` errors), but keeps serving what it has |
| Classic queues | Not replicated: the queue process lives on one node (`node` in the API, `x-queue-leader-locator`, `queue_leader_locator`) | Publishes and consumes from other nodes are forwarded to it; if its node is down the queue is unavailable (durable) or gone (transient/exclusive) |
| Quorum queues | Ra: one Raft group per queue, members on `x-quorum-initial-group-size` nodes, a shared WAL per node | Survive a minority loss; leader election; `rabbitmq-queues add_member`, `delete_member`, `grow`, `shrink`, `rebalance` |
| Streams | Osiris: a leader writer and replicas, with the stream coordinator (a Raft group) choosing the leader | Survive a minority loss; the stream protocol's `Metadata` gives the leader and replicas, clients publish to the leader and may consume from replicas |
| Membership | Peer discovery (`classic_config`, `dns`, plus plugins), `join_cluster`, `forget_cluster_node`, `reset` | `cluster_status`, `/api/nodes` list all nodes with `running` |
| Auth between nodes | Shared Erlang cookie (`RABBITMQ_ERLANG_COOKIE`, `.erlang.cookie`) | A node without the cookie can't join |
| Ports | 4369 (epmd), 25672 (distribution), 35672-35682 (CLI) | |
| Maintenance | `rabbitmq-upgrade drain`/`revive`, feature flags | Rolling upgrades |

## 3. Architecture

### 3.1 Nodes and the inter-node transport

- **Node name**: `rabbit@<host>` as today (`RABBITMQ_NODENAME`, the
  hostname). It must be unique in the cluster.
- **Transport**: BunnyMQ's own protocol on port **25672** (the port
  RabbitMQ's distribution uses, so firewall rules and compose files carry
  over). One TCP (optionally TLS, with the `ssl_options` of
  `rabbitmq.conf`'s `inter_node_tls` style) connection per pair of nodes,
  multiplexed into channels: Raft traffic, message forwarding, RPC
  (management queries, CLI). Length-prefixed frames, the same typed binary
  encoding the store uses for messages.
- **Authentication**: the Erlang cookie stays the shared secret, read from
  `RABBITMQ_ERLANG_COOKIE` or `/var/lib/rabbitmq/.erlang.cookie` as the
  image does, so existing compose files keep working. Nodes do an HMAC
  challenge-response with it; the cookie is never sent.
- **epmd (4369)** is not needed: the port is fixed. BunnyMQ does not listen
  on 4369.
- **Failure detection**: heartbeats on each link (`net_ticktime`, default
  60 s, as in RabbitMQ), plus the Raft election timeouts.

### 3.2 Raft (`internal/raft`)

One in-house Raft library, used three ways (as Ra is):

- the **metadata** group: every node is a member;
- one group **per quorum queue**;
- the **stream coordinator** group: every node is a member.

Features: leader election with pre-vote, log replication with batching and
pipelining, snapshots and log truncation, membership changes one server at a
time (as Ra does), leadership transfer (for `rebalance` and drains), and
non-voting members while they catch up (as Ra's `promotable` members).

**Storage**: like Ra, a **shared write-ahead log per node** for every group,
written by one goroutine with group commit (the same design as today's
`syncer`), then per-group segment files and snapshots. Thousands of quorum
queues then cost one fsync per batch, not one per queue. The WAL lives in
`<data>/raft/wal`, segments in `<data>/raft/<group id>/`.

The library is tested on its own before anything uses it: deterministic
simulation tests (a fake clock and network that drop, delay, duplicate and
reorder messages, and crash nodes), checked for Raft's safety properties
(election safety, log matching, leader completeness, state machine safety).

### 3.3 Metadata store

The broker's metadata (what `meta.json` holds today, plus users,
permissions, policies, parameters and limits) becomes the state machine of
the metadata group:

- Every change (declare, delete, bind, set policy, ...) is a command
  proposed to the leader. The node that received the client's request
  waits until it is committed and applied on that node, then answers, so a
  client sees its own writes on any node, as in Khepri.
- Reads (routing, permission checks) use the node's local copy, so
  publishing never waits on Raft.
- Without a majority, changes fail after a timeout (RabbitMQ 4.3 answers
  `timeout` errors on declare; the exact codes and texts will be taken from
  a RabbitMQ cluster in the differential tests); reads and existing queues
  keep working.
- Snapshots of the state machine replace `meta.json`; a single node is a
  one-member group, so v1.x data directories are migrated on first start:
  `meta.json` becomes the group's first snapshot.

The broker's `Watch` hooks (added for federation) and the event exchange
then fire on every node when a change is applied, as RabbitMQ emits events
on the node where they happen (to be checked against RabbitMQ).

### 3.4 Queues and where they live

Each queue record in the metadata has a **leader node** (classic, stream)
or a **member list** (quorum, stream replicas). The node a client is on
handles:

- **Publish**: routing runs locally on the metadata copy and yields queues.
  Messages for local queues are enqueued as today; messages for queues on
  other nodes are batched per destination node and forwarded on the
  forwarding channel. Publisher confirms wait for every destination queue's
  confirm, as RabbitMQ's channel does (`mandatory` returns and
  `x-dead-letter` routing follow the same path).
- **Consume**: a consumer of a remote queue is registered on the queue's
  node through a **proxy consumer**; deliveries come back over the link and
  credit (prefetch) flows the other way, so the remote dispatcher sees one
  consumer with the client's prefetch. Acks, nacks, rejects and cancels are
  forwarded. `basic.get` is an RPC.
- **Classic queues** stay as they are (paging, priorities, the segmented
  store) on their leader node. The leader is chosen by
  `x-queue-leader-locator` / `queue_leader_locator` (`client-local`,
  `balanced`). If that node is down, declaring the queue passively answers
  RabbitMQ's `NOT_FOUND - home node ... is down or inaccessible` (text to
  be taken from RabbitMQ), and exclusive and transient queues on a lost node
  are deleted, as RabbitMQ does.
- **Quorum queues** become real Raft groups. Today's quorum semantics
  (delivery limits, `x-delivery-count`, consumer timeouts, `at-least-once`
  dead lettering, single active consumer, priorities) move into the group's
  state machine: commands are `enqueue`, `checkout` (a consumer), `settle`,
  `return`, `discard`, `modify` and `purge`, as Ra's `rabbit_fifo`. Message
  bodies are in the Raft log; the state machine holds indexes, so memory
  stays bounded as with today's paging. Members:
  `x-quorum-initial-group-size` (default: all nodes, at most 3 in RabbitMQ
  4.3 — to be confirmed) placed by `x-queue-leader-locator`.
- **Streams**: the leader appends chunks as today and replicates them to
  replica nodes (Osiris-style: replicas pull from the leader, and a chunk
  is confirmed to publishers once a majority has it). The stream
  coordinator group picks and moves leaders. The binary stream protocol's
  `Metadata` command and the `advertised_host`/`advertised_port` settings
  give clients the leader and replicas, so RabbitMQ's stream clients can
  connect to the right node.

### 3.5 Connections, channels and state that is not metadata

Connections, channels and consumers are per node, as in RabbitMQ. The
management API asks every node for its part (RPC on the inter-node link) and
merges the answers: `/api/connections`, `/api/channels`, `/api/consumers`,
`/api/nodes` (with `running`, `partitions`, the node's memory and disk
figures), and the overview totals. Stats history stays per node and is
merged when asked for. Exclusive queues and their owners stay on the
connection's node.

Users' connection limits and vhost connection limits count connections on
every node: each node reports its counts to the others (a small gossip,
as RabbitMQ's tracking does).

### 3.6 Membership and configuration

- **Peer discovery** from `rabbitmq.conf`, as the image is configured today:
  `cluster_formation.peer_discovery_backend = classic_config` with
  `cluster_formation.classic_config.nodes.N = rabbit@host`, and `dns` with
  `cluster_formation.dns.hostname`. The first node to start with no data
  forms the cluster; the others join it. `cluster_formation.target_cluster_size_hint`
  is honoured as RabbitMQ does (to be checked).
- **CLI**: `cluster_status`, `join_cluster` (with `stop_app`/`start_app`
  around it), `forget_cluster_node`, `reset`, `force_reset`,
  `rabbitmq-queues add_member/delete_member/grow/shrink/rebalance`,
  `rabbitmq-streams add_replica/delete_replica`,
  `rabbitmq-upgrade drain/revive`, and `-n rabbit@other` to reach another
  node's CLI (RabbitMQ's CLI reaches remote nodes over distribution; BunnyMQ
  over the inter-node port, with the cookie).
- **Cluster name**: already supported; becomes cluster-wide metadata.
- **Feature flags**: for rolling upgrades between v2.x versions, enabled
  only when every node supports them, as RabbitMQ does.

### 3.7 Failure behaviour, summed up

| Event | Behaviour |
| --- | --- |
| A minority of nodes down | Everything works; classic queues on the lost nodes are unavailable; quorum queues and streams elect new leaders where needed |
| A majority down | Metadata changes fail; publishes to existing local classic queues still work; quorum queues and streams without a majority stop accepting messages |
| Network partition | The majority side carries on; the minority side behaves as above until the partition heals, then catches up from the Raft logs. No split brain for metadata, quorum queues or streams |
| Node restarts | Rejoins, catches up from logs or snapshots |
| Disk lost on a node | `forget_cluster_node` on the others, then it joins as a new node |

## 4. Delivery plan

Each step is a release, with its own differential tests against a RabbitMQ
4.3 cluster, and each leaves a usable broker:

1. **v2.0 — cluster foundation**: inter-node transport and cookie auth, the
   Raft library with its simulation tests, the replicated metadata store
   (with the v1.x data migration), peer discovery and the membership CLI,
   classic queues on any node with publish and consume forwarding,
   cluster-wide management API and limits. Quorum queues and streams keep
   working with a single member, on the node that declared them.
2. **v2.1 — replicated quorum queues**: the `rabbit_fifo`-style state
   machine, member management commands, leader locators, rebalance and
   drain.
3. **v2.3 — replicated streams** (v2.2 moved quorum queue backlogs to disk, see [v2.1-quorum-backlog.md](v2.1-quorum-backlog.md)): replicas, the stream coordinator, the
   stream protocol's metadata and consumers on replicas.

## 5. Testing

- **Unit and simulation tests** for Raft and every state machine.
- **Differential tests** against a 3-node RabbitMQ 4.3 cluster in Docker
  (the same compose approach, with an Erlang cookie): cluster status, the
  API's node fields, errors when a node or a majority is down, forwarding
  semantics (ordering, confirms, returns), quorum queue and stream
  behaviour.
- **Fault injection** in Docker: `docker network disconnect`, `docker kill
  -s KILL`, `tc` delays inside test containers (not on the host), with
  workloads that check that no confirmed message is lost, that messages are
  not duplicated beyond at-least-once, and that metadata converges. This is
  the Jepsen-style suite RabbitMQ itself is tested with.
- The whole v1.x suite keeps passing on a single node, and runs again with
  each client connected to a non-leader node of a 3-node cluster.
- Benchmarks (`test/perf`) against a 3-node RabbitMQ cluster: quorum queue
  publish/confirm throughput and latency, memory per queue.

## 6. Risks

- **Size.** This is the largest change since v1.0: roughly the Raft library,
  three state machines, a transport and forwarding layer. Rough size:
  10-15k lines with tests, over the three releases.
- **Correctness of Raft and the queue state machines** is where data can be
  lost; the simulation and fault-injection suites are a requirement, not an
  extra.
- **Performance of forwarding**: a client on the wrong node pays an extra
  hop, as with RabbitMQ; batching keeps it close to RabbitMQ's cost.
- **Behaviour that is hard to observe**: some RabbitMQ texts and timings
  under partitions only appear under faults; the differential suite will
  need fault-aware scenarios.

## 7. Decisions (approved)

1. **A BunnyMQ-only cluster** (no mixing with RabbitMQ nodes, no Erlang
   distribution) is acceptable.
2. **An in-house Raft library**, keeping zero dependencies.
3. **The order v2.0 (metadata and classic queues) → v2.1 (quorum queues) →
   v2.2 (streams)**, or another order (for example quorum queues first, if
   that is what you need most).
4. **Inter-node port 25672** and the **Erlang cookie** as the shared secret,
   so existing compose files and Kubernetes manifests carry over.

## 8. Implementation notes (v2.0)

v2.0 implements sections 3 to 6 for metadata and classic queues:

- `internal/raft`: the deterministic core (`Tick`/`Step`/`Ready`/`Advance`),
  simulation tests (election and state machine safety under faults,
  figure 8), the shared WAL `Storage` and the `Group` driver.
- `internal/cluster`: the cookie-authenticated `Transport` (Raft messages,
  calls, ordered casts, peer up/down events) and `Node`, which forms or
  joins the cluster, promotes learners and removes forgotten nodes. A
  bootstrapping node snapshots at once, so joiners start from a snapshot.
- `internal/broker`: every metadata mutation is split into a front
  (validation, passive declares, equivalent redeclares, generated names,
  the queue's home) and a JSON command, applied directly on a single node
  or proposed through Raft. Events and statistics are counted on the
  command's origin node only. The snapshot holds every vhost, exchange,
  queue (with its home and incarnation), binding and user; restoring it
  diffs against the current state. Users and permissions are `auth`
  mutations in the same log.
- Remote queues: a queue held by another node is a stand-in that forwards
  publishes (ordered casts confirmed by casts), consumers (proxies with a
  credit window of 256 or the prefetch), settlements, `basic.get`, purge
  and statistics (one bulk call per node, cached for 500 ms). A queue's
  incarnation tells a redeclared queue's messages from the old one's.
- Management and CLI: listings merged across nodes, forwarding to the
  owning node, `/api/nodes` with down nodes, `cluster_status`,
  `join_cluster`, `forget_cluster_node`.
- Shovels and federation links run on the first running member.
- `test/cluster`: the differential suite against RabbitMQ 4.3.8.

Left for later: `reset`/`force_reset`, remote stream consumers, queue
leader locators, then quorum queues (v2.1) and streams (v2.2).

## 9. Implementation notes (v2.1)

v2.1 replicates quorum queues:

- `internal/raft`: `GroupConfig.SnapshotAfter` and `OnStatus` (role, leader
  and term changes), `ProposeAsync` with a completion callback, the
  snapshot index in `Status`. The leader sends `MsgApp` before its own
  write, and a hard state that only moves the commit index is not synced,
  which brings a confirmed publish to about RabbitMQ's latency.
- `internal/cluster`: `Node.StartGroup` and `StopGroup` run any number of
  groups over the same transport and WAL.
- `internal/broker/quorum.go`: each quorum queue is the group
  `qq/vhost/name/incarnation` on its members. The state machine on every
  member holds the messages by id (`index<<16 | position`), and the log
  carries enqueues, settles, returns and delivery marks; snapshots hold the
  messages. On the leader an ordinary queue, the engine, is built from that
  state and every change it makes is proposed (settles, returns and
  deliveries in batches); a publish is confirmed when its entry is
  applied. Other nodes reach the leader through the classic queue
  forwarding of v2.0, and the front of the queue moves local consumers
  between the engine and that stand-in as the leadership moves. A fresh
  group hands the leadership to the declaring node.
- `internal/broker/quorum_admin.go`: members are part of the replicated
  queue definition. Adding a member writes the definition, then changes
  the group on its leader; removing one does the reverse, and a leader that
  is removed hands over first. Members added later start empty and catch
  up from the leader. `rabbitmq-queues` and the health checks use these.
- `test/cluster` compares quorum queue behaviour (failover, a lost
  majority, a returning member) and `rabbitmq-queues` output with
  RabbitMQ 4.3.8.

Left for later: non-voting members that are promoted once caught up, and
paging of a quorum queue's backlog out of memory.

## Appendix: RabbitMQ 4.3.8 cluster behaviour observed

Probed on a 3-node cluster (`classic_config` peer discovery, one shared
cookie). These are the behaviours v2.0 reproduces.

- `/api/nodes` lists every node; a node that is down has only `name`,
  `running` (false), `type` (`disc`), `being_drained` and `cluster_links`.
  Running nodes carry `cluster_links`: one entry per other node with
  `name`, `peer_addr`, `peer_port`, `sock_addr`, `sock_port`, `recv_bytes`,
  `send_bytes` and `stats` (byte rates).
- `/api/overview` `listeners` lists every node's listeners, including
  `clustering` on 25672. `cluster_name` defaults to the name of the node
  answering (it is not shared until set).
- Classic queues are placed on the declaring connection's node
  (`client-local`); `x-queue-leader-locator: balanced` may place them
  elsewhere. Queue objects carry `node`; quorum queues carry `leader`,
  `members` and `online`.
- Connections and channels of every node are listed by any node, each with
  its `node`.
- With the queue's node down: the queue is listed with `state: down`
  (`GET /api/queues/vhost/name` says `stopped`); passive or active declare,
  consume and `basic.get` answer `404 NOT_FOUND - queue 'q' in vhost '/'
  process is stopped by supervisor`; a publish with confirms is nacked;
  `queue.delete` closes the connection with `541 INTERNAL_ERROR`; binding to
  it still works. Exclusive queues of the lost node are gone
  (`NOT_FOUND - no queue 'ex2' in vhost '/'`). A quorum queue with a
  majority elects a new leader and keeps accepting publishes.
- With a minority (one node of three): metadata changes wait 30 s and then
  close the connection with `541 INTERNAL_ERROR`:
  - `failed to declare exchange 'x' in vhost '/' because the operation timed out`
  - `Could not declare queue 'q' in vhost '/' on node 'rabbit@n' because the metadata store operation timed out` (exclusive queues too)
  - `Could not add binding due to timeout`
  Redeclaring an existing queue with the same arguments, passive declares
  and publishes to local classic queues keep working; publishes to a quorum
  queue without a majority are nacked (after about 60 s). HTTP API writes
  hang past 30 s.
- `rabbitmqctl cluster_status --formatter json` has `alarms`,
  `cluster_name`, `cluster_tags`, `cpu_cores`, `disk_nodes`,
  `feature_flags`, `listeners`, `maintenance_status`, `partitions`,
  `running_nodes` and `versions`.
