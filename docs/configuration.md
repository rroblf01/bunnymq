# Configuration

BunnyMQ reads RabbitMQ's configuration files, an optional BunnyMQ JSON file
(`--config <file>`) and environment overrides. Every setting is optional; the
defaults below are used when a file or variable is absent.

Sources are applied in this order, later ones winning:

1. built-in defaults;
2. `rabbitmq.conf` and `conf.d/*.conf` (see below);
3. the BunnyMQ JSON file;
4. the enabled plugins;
5. `RABBITMQ_*` environment variables;
6. `BUNNYMQ_*` environment variables.

## RabbitMQ configuration

The main file is `RABBITMQ_CONFIG_FILE` (default `/etc/rabbitmq/rabbitmq.conf`),
followed by every `*.conf` in `RABBITMQ_CONFIG_FILES` (default
`/etc/rabbitmq/conf.d`) in name order. The sysctl-style format is the same as
RabbitMQ's. Supported keys:

| Keys | Effect |
| --- | --- |
| `listeners.tcp.*`, `listeners.ssl.*` | AMQP listeners |
| `ssl_options.certfile`, `keyfile`, `cacertfile`, `verify`, `fail_if_no_peer_cert` | TLS for every listener |
| `management.tcp.port`/`ip` (or `management.listener.*`), `management.load_definitions` | Management HTTP API |
| `prometheus.tcp.port`/`ip`, `prometheus.return_per_object_metrics` | Prometheus endpoint |
| `mqtt.listeners.tcp.*`, `mqtt.listeners.ssl.*`, `mqtt.vhost` | MQTT |
| `mqtt.prefetch` (default 10), `mqtt.max_session_expiry_interval_seconds` (default 86400, `infinity`) | Unacknowledged QoS 1 deliveries per MQTT connection and the session expiry cap |
| `tracing.dir` (default `/var/tmp/rabbitmq-tracing`), `tracing.username`, `tracing.password` (default `guest`) | Trace log directory of the `rabbitmq_tracing` plugin, and the user its tracers consume as |
| `mqtt.mailbox_soft_limit` (default 200, 0 disables) | QoS 0 messages waiting for a slow MQTT client beyond which the oldest are dropped |
| `stomp.listeners.tcp.*`, `stomp.listeners.ssl.*`, `stomp.default_vhost` | STOMP |
| `stream.listeners.tcp.*`, `stream.listeners.ssl.*` | Stream protocol (5552, 5551) |
| `stream.advertised_host`, `stream.advertised_port` | Address `Metadata` and `Open` advertise (default: the host name and listener port) |
| `stream.frame_max` (default 1048576), `stream.heartbeat` (seconds, default 60) | Stream protocol tuning |
| `web_stomp.tcp.port`/`ip`, `web_mqtt.tcp.port`/`ip` | WebSocket listeners |
| `default_user`, `default_pass`, `default_vhost`, `default_user_tags.*`, `default_permissions.*` | Bootstrap user and vhost |
| `loopback_users`, `loopback_users.*` | Users limited to loopback connections |
| `heartbeat`, `frame_max`, `channel_max`, `max_message_size` | Connection tuning |
| `password_hashing_module` | `rabbit_password_hashing_sha256`, `_sha512` or `_md5` |
| `cluster_name`, `load_definitions`, `log.console.level`, `log.default.level` | Node settings |
| `anonymous_login_user` (default `guest`, `none` disables), `anonymous_login_pass` | AMQP 1.0 and stream protocol SASL ANONYMOUS credentials |
| `deprecated_features.permit.amqp_address_v1` | Accept RabbitMQ 3 AMQP 1.0 addresses (`/queue/q`, `/exchange/x/key`, `/topic/key`) |
| `consumer_timeout` (ms, default 1800000), `consumer_timeout_response` (`notify_consumer` or `close_channel`) | Quorum queue consumer timeouts |
| `vm_memory_high_watermark.relative`/`.absolute`, `disk_free_limit.absolute`/`.relative` | Resource alarm thresholds (default 0.6 of the memory and 50 MB, as RabbitMQ; sizes accept `MB`, `GiB`, ... units) |

| `cluster_formation.peer_discovery_backend` (`classic_config` or `dns`), `cluster_formation.classic_config.nodes.N`, `cluster_formation.dns.hostname` | Cluster formation, see [Clustering](#clustering) |

Keys that only make sense for the Erlang VM or for other peer discovery
backends (other `cluster_formation.*` keys, `vm_memory_high_watermark_paging_ratio`,
`vm_memory_calculation_strategy`, other `log.*`, ...) are accepted and logged as ignored, so an existing file never
stops the broker from starting.

### Plugins

`enabled_plugins` (`RABBITMQ_ENABLED_PLUGINS_FILE`, default
`/etc/rabbitmq/enabled_plugins`) or `RABBITMQ_ENABLED_PLUGINS` select the
protocols, exactly like RabbitMQ: without `rabbitmq_mqtt` the MQTT listener is
not started, and so on. When neither is present every implemented plugin is
enabled: `rabbitmq_management`, `rabbitmq_prometheus`, `rabbitmq_mqtt`,
`rabbitmq_stomp`, `rabbitmq_web_mqtt`, `rabbitmq_web_stomp` and `rabbitmq_stream`.
`rabbitmq_management_agent`, `rabbitmq_amqp1_0` and `rabbitmq_web_dispatch` are
built in. `rabbitmq_consistent_hash_exchange` (the `x-consistent-hash` exchange
type), `rabbitmq_event_exchange` (the `amq.rabbitmq.event` exchange),
`rabbitmq_tracing`, `rabbitmq_shovel`, `rabbitmq_shovel_management`,
`rabbitmq_federation` and `rabbitmq_federation_management` are built in too
but, as in RabbitMQ, only active when listed (`rabbitmq_shovel_management`
brings `rabbitmq_shovel` with it, and `rabbitmq_federation_management`
`rabbitmq_federation`). So are
`rabbitmq_auth_backend_http`, `rabbitmq_auth_backend_cache`,
`rabbitmq_auth_backend_oauth2` and `rabbitmq_auth_backend_ldap` (see
[Authentication backends](#authentication-backends)). Other plugins are
reported as unsupported and ignored.

### RabbitMQ environment variables

| Variable | Effect |
| --- | --- |
| `RABBITMQ_DEFAULT_USER`, `RABBITMQ_DEFAULT_PASS`, `RABBITMQ_DEFAULT_VHOST` | Bootstrap user and vhost; each also accepts a `_FILE` variant (Docker secrets) |
| `RABBITMQ_NODENAME` | Node name; `@<hostname>` is added when absent |
| `RABBITMQ_NODE_IP_ADDRESS`, `RABBITMQ_NODE_PORT` | AMQP listener address |
| `RABBITMQ_CONFIG_FILE`, `RABBITMQ_CONFIG_FILES` | Configuration files |
| `RABBITMQ_ENABLED_PLUGINS_FILE`, `RABBITMQ_ENABLED_PLUGINS` | Plugins |
| `RABBITMQ_DATA_DIR` | Parent of the data directory in the image |
| `RABBITMQ_ERLANG_COOKIE` (or `_FILE`) | Shared secret of the cluster's nodes |
| `RABBITMQ_DIST_PORT` | Port of the inter-node listener (default 25672) |

## Example

```json
{
  "amqp_listen": "0.0.0.0:5672",
  "amqp_tls_listen": "0.0.0.0:5671",
  "mqtt_listen": "0.0.0.0:1883",
  "mqtt_tls_listen": "0.0.0.0:8883",
  "stomp_listen": "0.0.0.0:61613",
  "stomp_tls_listen": "0.0.0.0:61614",
  "stream_listen": "0.0.0.0:5552",
  "stream_tls_listen": "0.0.0.0:5551",
  "mgmt_listen": "0.0.0.0:15672",
  "web_stomp_listen": "0.0.0.0:15674",
  "web_mqtt_listen": "0.0.0.0:15675",
  "data_dir": "/var/lib/rabbitmq/bunnymq",
  "log_level": "info",
  "default_user": "guest",
  "default_pass": "guest",
  "default_vhost": "/",
  "vhosts": ["/"],
  "loopback_users": [],
  "node_name": "bunnymq@localhost",
  "heartbeat": 60,
  "frame_max": 131072,
  "channel_max": 2047,
  "max_message_size": 134217728,
  "sync_writes": true,
  "tls_cert": "",
  "tls_key": "",
  "tls_client_ca": "",
  "users": [
    {"name": "app", "password": "change-me", "vhost": "/"}
  ]
}
```

Set a listener to `""` to disable it.

## Environment variables

| Variable | Default |
| --- | --- |
| `BUNNYMQ_AMQP_LISTEN` | `0.0.0.0:5672` |
| `BUNNYMQ_AMQP_TLS_LISTEN` | `0.0.0.0:5671` |
| `BUNNYMQ_MQTT_LISTEN` | `0.0.0.0:1883` |
| `BUNNYMQ_MQTT_TLS_LISTEN` | `0.0.0.0:8883` |
| `BUNNYMQ_STOMP_LISTEN` | `0.0.0.0:61613` |
| `BUNNYMQ_STOMP_TLS_LISTEN` | `0.0.0.0:61614` |
| `BUNNYMQ_STREAM_LISTEN` | `0.0.0.0:5552` |
| `BUNNYMQ_STREAM_TLS_LISTEN` | `0.0.0.0:5551` |
| `BUNNYMQ_MGMT_LISTEN` | `0.0.0.0:15672` |
| `BUNNYMQ_WEB_STOMP_LISTEN` | `0.0.0.0:15674` |
| `BUNNYMQ_WEB_MQTT_LISTEN` | `0.0.0.0:15675` |
| `BUNNYMQ_PROMETHEUS_LISTEN` | `0.0.0.0:15692` |
| `BUNNYMQ_DATA_DIR` | `./data` (`/var/lib/rabbitmq/bunnymq` in the image) |
| `BUNNYMQ_CONTROL_SOCKET` | `<data_dir>/bunnymq.sock` |
| `BUNNYMQ_LOG_LEVEL` | `info` |
| `BUNNYMQ_DEFAULT_USER` | `guest` |
| `BUNNYMQ_DEFAULT_PASS` | `guest` |
| `BUNNYMQ_DEFAULT_VHOST` | `/` |
| `BUNNYMQ_NODE_NAME` | `bunnymq@localhost` |
| `BUNNYMQ_HEARTBEAT` | `60` |
| `BUNNYMQ_FRAME_MAX` | `131072` |
| `BUNNYMQ_CHANNEL_MAX` | `2047` |
| `BUNNYMQ_MAX_MESSAGE_SIZE` | `134217728` |
| `BUNNYMQ_SYNC_WRITES` | `true` |
| `BUNNYMQ_LOOPBACK_USERS` | empty (comma-separated; `none` disables) |
| `BUNNYMQ_TLS_CERT` | empty |
| `BUNNYMQ_TLS_KEY` | empty |
| `BUNNYMQ_TLS_CLIENT_CA` | empty |

## TLS

Set `tls_cert` and `tls_key` to enable TLS for the AMQP listener on
`amqp_tls_listen` and for the WebSocket listeners. The plain AMQP listener
remains available unless it is disabled.

Certificates are read at startup. The current release does not reload them on
`SIGHUP`.

## Users and permissions

On first start, BunnyMQ seeds `default_user`/`default_pass` on
`default_vhost` with full configure/write/read permissions and the
`administrator` tag, like RabbitMQ's default user. When a data directory from
an earlier release has no administrator, the default user receives the tag on
startup. Additional users can
be listed in the `users` array or managed through the management API.

Passwords are stored as PBKDF2-HMAC-SHA256 hashes in `users.json` inside the
data directory. Set `loopback_users` to restrict named accounts to loopback
connections.

## Authentication backends

`auth_backends.N` lists the backends tried at login, in order, as in
RabbitMQ: `internal` (the default), `http`, `cache`, `oauth2` and `ldap`, or
their module names (`rabbit_auth_backend_http`, ...). `auth_backends.N.authn`
and `auth_backends.N.authz` split authentication and authorization between
two backends. A refusal or an error moves on to the next backend. Except for
`internal`, the backend's plugin must be enabled.

| Backend | Settings |
| --- | --- |
| `http` | `auth_http.http_method`, `user_path`, `vhost_path`, `resource_path`, `topic_path`, `request_timeout`, `connection_timeout` |
| `cache` | `auth_cache.cached_backend` (or `.authn`/`.authz`), `cache_ttl`, `cache_refusals` |
| `oauth2` | `auth_oauth2.resource_server_id`, `default_key`, `signing_keys.*`, `jwks_uri`, `issuer`, `algorithms.*`, `scope_prefix`, `additional_scopes_key`, `scope_aliases.*`, `preferred_username_claims.*`, `verify_aud`, `resource_servers.*`, `https.*` |
| `ldap` | `auth_ldap.servers.N`, `port`, `use_ssl`, `use_starttls`, `ssl_options.*`, `timeout`, `idle_timeout`, `user_bind_pattern`, `user_dn_pattern`, `dn_lookup_attribute`, `dn_lookup_base`, `dn_lookup_bind` (`as_user`, `anon` or `.user_dn`/`.password`), `other_bind`, `group_lookup_base`, `queries.tags`, `queries.vhost_access`, `queries.resource_access`, `queries.topic_access` |

The HTTP backend sends RabbitMQ's requests (`username`, `password`, `vhost`,
`resource`, `name`, `permission`, `routing_key`, `client_id`, ...) and reads
`allow`, `deny` and `allow [tags]` answers. With OAuth 2 the access token is the
password; its scopes give the permissions and tags, and an expired token
closes the connection. AMQP 0-9-1 clients renew it with `update-secret`, and the
management API accepts it as a `Bearer` token. LDAP queries use RabbitMQ's
query language, written as Erlang terms (`{in_group, "cn=admins,ou=groups,..."}`,
`{for, [...]}`, `{'or', [...]}`, ...). Like RabbitMQ, a query that is not
allowed at the top level stops the broker from starting.

Users from an external backend get a per-channel permission cache, as in
RabbitMQ, so a busy channel does not ask the backend for every publish.

## Data directory

The data directory contains:

- `meta.json` — vhosts, exchanges, queues and bindings.
- `users.json` — users and permissions.
- `queues/<hash>/*.seg` — the message store of each durable queue (segment
  files; data from releases up to 1.x, `queues/<hash>.log`, is migrated on
  start).

`sync_writes` controls whether persistent messages are fsynced before the
publisher confirm is sent. Fsyncs are batched across publishers and queues
(group commit), so keeping it enabled costs little throughput; disable it only
for disposable data. Streams are never fsynced before the confirm, as in RabbitMQ:
their data is handed to the operating system, which writes it out.

When the node is in a cluster, `raft/` holds the cluster's replicated log and
snapshots, which then replace `meta.json` and `users.json`.

## Clustering

BunnyMQ nodes form a cluster with each other (not with RabbitMQ nodes), set
up as a RabbitMQ cluster is:

```ini
cluster_formation.peer_discovery_backend = classic_config
cluster_formation.classic_config.nodes.1 = rabbit@n1
cluster_formation.classic_config.nodes.2 = rabbit@n2
cluster_formation.classic_config.nodes.3 = rabbit@n3
```

or with `cluster_formation.peer_discovery_backend = dns` and
`cluster_formation.dns.hostname`, whose addresses are resolved back to host
names. Every node needs the same Erlang cookie (`RABBITMQ_ERLANG_COOKIE`,
else `$HOME/.erlang.cookie`, generated when missing) and reaches the others
on port 25672 (`RABBITMQ_DIST_PORT`) of their host name. A node without
cluster state joins a cluster formed by any of the listed nodes; when none
is formed, the first node of the sorted list forms it and the others join.
A node that has been in a cluster rejoins it on restart, whatever the
configuration says. `rabbitmqctl join_cluster rabbit@n1` makes a standalone
node join a cluster and `forget_cluster_node` removes a node.

Vhosts, exchanges, bindings, queue definitions, users, permissions, policies,
parameters and limits are replicated with Raft: a change needs a majority of
the nodes, and waits 30 seconds for one before failing as RabbitMQ does.
A quorum queue is replicated too: it is a Raft group on
`x-quorum-initial-group-size` nodes (default 3), keeps working while a
majority of its members runs, and its members are managed with
`rabbitmq-queues` (`add_member`, `delete_member`, `grow`, `shrink`,
`rebalance`). Other messages are not replicated: a classic queue lives on
the node that declared it and the other nodes forward publishes, deliveries, acknowledgements and
`basic.get` to it. When that node is down its queues are reported `down`,
consuming from them fails with `404 NOT_FOUND`, publishes to them are nacked,
and its exclusive queues are deleted (its transient queues when it
restarts). Dynamic shovels and
federation links run on one node, and move when it goes down.

### TLS between nodes

The links between nodes carry the Raft logs, so the messages of quorum queues
and streams, and are protected only by the Erlang cookie unless they are
encrypted. Set `cluster_tls` to use mutual TLS 1.3 on them: every node
presents a certificate and accepts only nodes whose certificate your CA
signed.

```json
{
  "cluster_tls": true,
  "cluster_tls_ca": "/certs/ca.pem",
  "cluster_tls_cert": "/certs/node.pem",
  "cluster_tls_key": "/certs/node.key"
}
```

| Setting | Environment variable | Meaning |
| --- | --- | --- |
| `cluster_tls` | `BUNNYMQ_CLUSTER_TLS` (`1` or `true`) | Encrypt the links; all nodes must agree |
| `cluster_tls_ca` | `BUNNYMQ_CLUSTER_TLS_CA` | CA that signed every node's certificate (required) |
| `cluster_tls_cert`, `cluster_tls_key` | `BUNNYMQ_CLUSTER_TLS_CERT`, `BUNNYMQ_CLUSTER_TLS_KEY` | This node's certificate and key (`tls_cert` and `tls_key` by default) |

A node connects to another by its host name, taken from its node name
(`rabbit@n2` is `n2`), so each certificate must list that name as a subject
alternative name, and its extended key usage must allow both server and
client authentication. Turn it on for the whole cluster at once: a node with
TLS and one without cannot talk to each other, and a node refuses to start
with `cluster_tls` and no CA. The cookie is still checked on top.
[`test/tls/run.sh`](../test/tls/run.sh) forms such a cluster and checks that
a node with a certificate of another CA stays out.

## Docker

```sh
docker run -d --name bunnymq \
  -p 5672:5672 -p 15672:15672 -p 15692:15692 -p 1883:1883 -p 61613:61613 \
  -v rabbitmq-data:/var/lib/rabbitmq \
  -v ./rabbitmq.conf:/etc/rabbitmq/rabbitmq.conf:ro \
  ghcr.io/rroblf01/bunnymq:latest
```

The image uses `scratch` as its base and follows the layout of the official
`rabbitmq` image:

- the `rabbitmq` user and group are uid/gid 999, and `HOME` is
  `/var/lib/rabbitmq`;
- `/etc/rabbitmq` holds the configuration and `/var/lib/rabbitmq` is the
  volume; BunnyMQ keeps its data in `/var/lib/rabbitmq/bunnymq`;
- the entrypoint is `docker-entrypoint.sh` and the command `rabbitmq-server`.
  Started as root, it gives the data volume to `rabbitmq` and drops privileges,
  so named volumes and bind mounts work as with RabbitMQ; `--user` is honoured;
- `rabbitmqctl`, `rabbitmq-diagnostics`, `rabbitmq-plugins`, `rabbitmq-queues`,
  `rabbitmq-upgrade`, a minimal `sh` and `curl` are on `PATH`, so health checks
  and scripts written for the RabbitMQ image keep working.

To use TLS, mount the certificate and key read-only and set
`BUNNYMQ_TLS_CERT`/`BUNNYMQ_TLS_KEY` to their in-container paths. The container
filesystem is otherwise read-only friendly; only the data directory and the
WebSocket/HTTP sockets need to be writable.

## Health check

The image's `HEALTHCHECK` runs `rabbitmq-diagnostics -q ping`, which asks the
running broker over its control socket. The older check is still available:

```sh
bunnymq healthcheck
```

The command connects to the configured AMQP listener, sends the AMQP 0-9-1
protocol header and verifies that the broker answers with a protocol frame. It
exits `0` on success and `1` on failure. `0.0.0.0` and `::` listener addresses
are translated to `127.0.0.1` for the check.
