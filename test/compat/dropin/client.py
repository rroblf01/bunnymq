"""Exercise a broker started from compose.yaml and print what was observed.

run.sh runs this against RabbitMQ and against BunnyMQ and compares the JSON
printed on the last line, so every value here must be deterministic.
"""

import base64
import json
import os
import time
import urllib.error
import urllib.request

import pika

HOST = os.environ.get("BROKER_HOST", "broker")
USER, PASSWORD = "app", "app-secret"
result = {}


def amqp(vhost="orders", user=USER, password=PASSWORD):
    params = pika.ConnectionParameters(
        host=HOST, virtual_host=vhost, credentials=pika.PlainCredentials(user, password),
        connection_attempts=10, retry_delay=1,
    )
    return pika.BlockingConnection(params)


def http(method, path, body=None, port=15672, user=USER, password=PASSWORD):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"http://{HOST}:{port}{path}", data=data, method=method)
    req.add_header("Authorization", "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode())
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=10) as res:
            raw = res.read()
            return res.status, raw
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def http_json(method, path, body=None, **kw):
    status, raw = http(method, path, body, **kw)
    return status, (json.loads(raw) if raw else None)


# --- AMQP 0-9-1 with the definitions loaded at boot ---------------------------

conn = amqp()
ch = conn.channel()
ch.confirm_delivery()
for i in range(3):
    ch.basic_publish("orders", "order.created", f"order-{i}".encode(),
                     pika.BasicProperties(delivery_mode=2, content_type="text/plain"), mandatory=True)
try:
    ch.basic_publish("orders", "order.unknown", b"lost", mandatory=True)
    result["unroutable"] = "accepted"
except pika.exceptions.UnroutableError:
    result["unroutable"] = "returned"

method, props, body = ch.basic_get("orders.created", auto_ack=False)
result["first_message"] = {"body": body.decode(), "content_type": props.content_type,
                           "delivery_mode": props.delivery_mode, "redelivered": method.redelivered}
# Rejected without requeue: the orders-dlx policy dead-letters it.
ch.basic_reject(method.delivery_tag, requeue=False)
for _ in range(50):
    if ch.queue_declare("orders.dead", passive=True).method.message_count == 1:
        break
    time.sleep(0.1)
method, props, body = ch.basic_get("orders.dead", auto_ack=True)
death = (props.headers or {}).get("x-death", [{}])[0]
result["dead_lettered"] = {
    "body": body.decode() if body else None,
    "reason": death.get("reason"), "queue": death.get("queue"), "count": death.get("count"),
    "exchange": method.exchange if method else None,
}
result["queue_counts"] = {
    q: ch.queue_declare(q, passive=True).method.message_count for q in ("orders.created", "orders.dead")
}
try:
    ch.queue_declare("orders.created", durable=False, passive=False)
    result["inequivalent_redeclare"] = "accepted"
except pika.exceptions.ChannelClosedByBroker as e:
    result["inequivalent_redeclare"] = e.reply_code
conn.close()

# Definitions declare users, so the default guest user is not created.
try:
    amqp(vhost="/", user="guest", password="guest").close()
    result["guest_login"] = "accepted"
except pika.exceptions.ProbableAuthenticationError:
    result["guest_login"] = "refused"
except pika.exceptions.AMQPConnectionError:
    result["guest_login"] = "refused"

# --- Management API --------------------------------------------------------------

status, q = http_json("GET", "/api/queues/orders/orders.created")
result["mgmt_queue"] = {"status": status, "durable": q["durable"], "policy": q.get("policy"),
                        "arguments": q["arguments"], "vhost": q["vhost"]}
status, ex = http_json("GET", "/api/exchanges/orders/orders")
result["mgmt_exchange"] = {"status": status, "type": ex["type"], "durable": ex["durable"]}
status, bindings = http_json("GET", "/api/bindings/orders/e/orders/q/orders.created")
result["mgmt_bindings"] = {"status": status, "keys": [b["properties_key"] for b in bindings]}
status, me = http_json("GET", "/api/whoami")
result["mgmt_whoami"] = {"status": status, "name": me["name"], "tags": me["tags"]}
status, vhosts = http_json("GET", "/api/vhosts")
result["mgmt_vhosts"] = {"status": status, "names": sorted(v["name"] for v in vhosts)}
result["mgmt_alarms"] = http_json("GET", "/api/health/checks/alarms")[0]
result["mgmt_guest"] = http("GET", "/api/overview", user="guest", password="guest")[0]
status, _ = http("PUT", "/api/queues/orders/from-api", {"durable": True, "arguments": {"x-max-length": 10}})
result["mgmt_declare"] = [status, http("PUT", "/api/queues/orders/from-api", {"durable": True, "arguments": {"x-max-length": 10}})[0]]
status, routed = http_json("POST", "/api/exchanges/orders/amq.default/publish",
                           {"routing_key": "from-api", "payload": "via-http", "payload_encoding": "string", "properties": {}})
result["mgmt_publish"] = {"status": status, "routed": routed["routed"]}
status, msgs = http_json("POST", "/api/queues/orders/from-api/get",
                         {"count": 1, "ackmode": "ack_requeue_false", "encoding": "auto"})
result["mgmt_get"] = {"status": status, "payloads": [m["payload"] for m in msgs]}
result["mgmt_delete"] = http("DELETE", "/api/queues/orders/from-api")[0]
status, defs = http_json("GET", "/api/definitions")
result["mgmt_definitions"] = {
    "status": status,
    "queues": sorted(q["name"] for q in defs["queues"] if q["vhost"] == "orders"),
    "users": sorted(u["name"] for u in defs["users"]),
}
result["mgmt_definitions_post"] = http("POST", "/api/definitions", {"vhosts": [{"name": "imported"}]})[0]

# --- Prometheus ----------------------------------------------------------------

status, raw = http("GET", "/metrics", port=15692)
text = raw.decode()
result["prometheus"] = {
    "status": status,
    "families": {name: (f"# TYPE {name} " in text) for name in (
        "rabbitmq_identity_info", "rabbitmq_build_info", "rabbitmq_queue_messages_ready",
        "rabbitmq_queues", "rabbitmq_connections", "rabbitmq_global_messages_received_total",
        "rabbitmq_process_resident_memory_bytes")},
}

print(json.dumps(result, sort_keys=True))
