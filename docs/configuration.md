# Configuration

BunnyMQ reads JSON from `--config <file>` and applies environment overrides.
Every field is optional; the defaults below are used when a file or variable is
absent.

## Example

```json
{
  "amqp_listen": "0.0.0.0:5672",
  "amqp_tls_listen": "0.0.0.0:5671",
  "mqtt_listen": "0.0.0.0:1883",
  "mqtt_tls_listen": "0.0.0.0:8883",
  "stomp_listen": "0.0.0.0:61613",
  "stomp_tls_listen": "0.0.0.0:61614",
  "mgmt_listen": "0.0.0.0:15672",
  "web_stomp_listen": "0.0.0.0:15674",
  "web_mqtt_listen": "0.0.0.0:15675",
  "data_dir": "/var/lib/bunnymq",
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
| `BUNNYMQ_MGMT_LISTEN` | `0.0.0.0:15672` |
| `BUNNYMQ_WEB_STOMP_LISTEN` | `0.0.0.0:15674` |
| `BUNNYMQ_WEB_MQTT_LISTEN` | `0.0.0.0:15675` |
| `BUNNYMQ_DATA_DIR` | `./data` (`/var/lib/bunnymq` in the image) |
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

## Data directory

The data directory contains:

- `meta.json` — vhosts, exchanges, queues and bindings.
- `users.json` — users and permissions.
- `queues/*.log` — durable queue message logs.

`sync_writes` controls whether each durable publish is fsynced before the
publisher confirm is sent. Keep it enabled for the strongest durability; disable
it only for benchmarks or disposable data.

## Docker

```sh
docker run -d --name bunnymq \
  -p 5672:5672 -p 15672:15672 -p 1883:1883 -p 61613:61613 \
  -v bunnymq-data:/var/lib/bunnymq \
  ghcr.io/rroblf01/bunnymq:latest
```

The image runs as UID/GID `10001:10001`, uses `scratch` as its base and exposes
the standard AMQP, MQTT, STOMP, WebSocket and management ports. The default data
directory inside the image is `/var/lib/bunnymq`.

To use TLS, mount the certificate and key read-only and set
`BUNNYMQ_TLS_CERT`/`BUNNYMQ_TLS_KEY` to their in-container paths. The container
filesystem is otherwise read-only friendly; only the data directory and the
WebSocket/HTTP sockets need to be writable.

## Health check

```sh
bunnymq healthcheck
```

The command connects to the configured AMQP listener, sends the AMQP 0-9-1
protocol header and verifies that the broker answers with a protocol frame. It
exits `0` on success and `1` on failure. `0.0.0.0` and `::` listener addresses
are translated to `127.0.0.1` for the check.
