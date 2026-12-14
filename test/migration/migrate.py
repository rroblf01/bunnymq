"""Rehearses docs/migration.md against a real RabbitMQ and a new BunnyMQ.

1. Seed RabbitMQ with a vhost, users, permissions, policies, limits,
   exchanges, classic and quorum queues, bindings and messages.
2. Export its definitions and import them into BunnyMQ.
3. Check that BunnyMQ exports the same definitions and that the users can
   log in with their old passwords.
4. Move the messages with a dynamic shovel on RabbitMQ.
5. Check that every message arrived once, in order, with its properties,
   and that BunnyMQ routes new messages like RabbitMQ did.
"""
import base64
import json
import sys
import time
import urllib.error
import urllib.request

import pika

ADMIN = ("admin", "admin")
VHOST = "app"
APP_USER, APP_PASSWORD = "appuser", "s3cret"
ORDERS, PAYMENTS = 1000, 500
failures = []


def check(name, ok, detail=""):
    print(f"{'ok  ' if ok else 'FAIL'} {name}{': ' + detail if detail else ''}", flush=True)
    if not ok:
        failures.append(name)


def api(host, method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"http://{host}:15672/api/{path}", data=data, method=method)
    req.add_header("Authorization", "Basic " + base64.b64encode(":".join(ADMIN).encode()).decode())
    req.add_header("content-type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=30) as res:
            raw = res.read()
            return json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raise SystemExit(f"{method} {host} /api/{path}: {exc.code} {exc.read().decode()[:300]}")


def amqp(host, user=APP_USER, password=APP_PASSWORD):
    return pika.BlockingConnection(pika.ConnectionParameters(
        host, virtual_host=VHOST, credentials=pika.PlainCredentials(user, password)))


def depth(host, queue):
    return api(host, "GET", f"queues/{VHOST}/{queue}").get("messages")


def wait_depth(host, queue, want, timeout=60):
    deadline = time.monotonic() + timeout
    while True:
        got = depth(host, queue)
        if got == want or time.monotonic() > deadline:
            return got
        time.sleep(1)


def seed():
    r = "rabbitmq"
    api(r, "PUT", f"vhosts/{VHOST}", {})
    api(r, "PUT", f"users/{APP_USER}", {"password": APP_PASSWORD, "tags": "monitoring"})
    api(r, "PUT", f"permissions/{VHOST}/{APP_USER}", {"configure": ".*", "write": ".*", "read": ".*"})
    api(r, "PUT", f"vhost-limits/{VHOST}/max-queues", {"value": 100})
    api(r, "PUT", f"policies/{VHOST}/orders-limit",
        {"pattern": "^orders$", "apply-to": "queues", "priority": 1, "definition": {"max-length": 100000}})
    conn = amqp(r)
    ch = conn.channel()
    ch.exchange_declare("events", "topic", durable=True)
    api(r, "PUT", f"topic-permissions/{VHOST}/{APP_USER}", {"exchange": "events", "write": ".*", "read": ".*"})
    ch.queue_declare("orders", durable=True)
    ch.queue_declare("payments", durable=True, arguments={"x-queue-type": "quorum"})
    ch.queue_bind("orders", "events", "order.*")
    ch.queue_bind("payments", "events", "payment.#")
    ch.confirm_delivery()
    for i in range(ORDERS):
        ch.basic_publish("events", "order.created", json.dumps({"order": i}).encode(), expected_props("order", i))
    for i in range(PAYMENTS):
        ch.basic_publish("events", "payment.card.ok", json.dumps({"payment": i}).encode(), expected_props("payment", i))
    conn.close()
    check("RabbitMQ seeded", wait_depth(r, "orders", ORDERS) == ORDERS and wait_depth(r, "payments", PAYMENTS) == PAYMENTS,
          f"{ORDERS} orders and {PAYMENTS} payments queued")


def expected_props(kind, i):
    return pika.BasicProperties(
        content_type="application/json", delivery_mode=2, message_id=f"{kind}-{i}",
        correlation_id=f"c-{i}", priority=3, timestamp=1_700_000_000 + i,
        headers={"tenant": "acme", "n": i})


def normalize(defs):
    def rows(key, fields):
        # amq.rabbitmq.log is RabbitMQ's own log exchange: BunnyMQ has none.
        return sorted(json.dumps({f: item.get(f) for f in fields}, sort_keys=True) for item in defs.get(key, [])
                      if item.get("name") != "amq.rabbitmq.log")
    return {
        "vhosts": rows("vhosts", ["name"]),
        "users": rows("users", ["name", "password_hash", "hashing_algorithm", "tags"]),
        "permissions": rows("permissions", ["user", "vhost", "configure", "write", "read"]),
        "topic_permissions": rows("topic_permissions", ["user", "vhost", "exchange", "write", "read"]),
        "policies": rows("policies", ["vhost", "name", "pattern", "apply-to", "definition", "priority"]),
        "queues": rows("queues", ["vhost", "name", "durable", "auto_delete", "arguments"]),
        "exchanges": rows("exchanges", ["vhost", "name", "type", "durable", "auto_delete", "internal", "arguments"]),
        "bindings": rows("bindings", ["vhost", "source", "destination", "destination_type", "routing_key", "arguments"]),
        "vhost_limits": sorted(json.dumps(p, sort_keys=True) for p in defs.get("parameters", [])
                               if p.get("component") == "vhost-limits"),
    }


def migrate_definitions():
    exported = api("rabbitmq", "GET", "definitions")
    api("bunnymq", "POST", "definitions", exported)
    a, b = normalize(exported), normalize(api("bunnymq", "GET", "definitions"))
    for key in a:
        missing = sorted(set(a[key]) - set(b[key]))
        extra = sorted(set(b[key]) - set(a[key]))
        check(f"definitions: {key}", not missing and not extra,
              f"{len(a[key])} identical" if not missing and not extra
              else f"missing {missing[:3]}, extra {extra[:3]}")
    try:
        amqp("bunnymq").close()
        check("old password works on BunnyMQ", True, f"{APP_USER} logged in to vhost {VHOST}")
    except Exception as exc:
        check("old password works on BunnyMQ", False, repr(exc))


def shovel(queue, args):
    api("rabbitmq", "PUT", f"parameters/shovel/{VHOST}/move-{queue}", {"value": {
        "src-protocol": "amqp091", "src-uri": f"amqp:///{VHOST}", "src-queue": queue, "src-queue-args": args,
        "dest-protocol": "amqp091", "dest-uri": f"amqp://{APP_USER}:{APP_PASSWORD}@bunnymq/{VHOST}",
        "dest-queue": queue, "dest-queue-args": args,
        "ack-mode": "on-confirm", "src-delete-after": "never"}})


def move_messages():
    shovel("orders", {})
    shovel("payments", {"x-queue-type": "quorum"})
    # A publisher still pointed at the old broker during the switch-over.
    conn = amqp("rabbitmq")
    ch = conn.channel()
    ch.confirm_delivery()
    ch.basic_publish("events", "order.late", b"late", pika.BasicProperties(delivery_mode=2))
    conn.close()
    got_orders = wait_depth("bunnymq", "orders", ORDERS + 1, timeout=120)
    got_payments = wait_depth("bunnymq", "payments", PAYMENTS, timeout=120)
    left = (wait_depth("rabbitmq", "orders", 0), wait_depth("rabbitmq", "payments", 0))
    check("shovel moved the messages", (got_orders, got_payments) == (ORDERS + 1, PAYMENTS) and left == (0, 0),
          f"BunnyMQ has {got_orders} orders (one published late), {got_payments} payments, RabbitMQ {left[0]} and {left[1]}")
    # The shovels keep moving whatever still reaches the old broker; they are
    # deleted once the old queues stay empty.
    for queue in ("orders", "payments"):
        api("rabbitmq", "DELETE", f"parameters/shovel/{VHOST}/move-{queue}")
    check("shovels deleted", not api("rabbitmq", "GET", f"parameters/shovel/{VHOST}"))


def verify_messages(queue, kind, count, late=None):
    conn = amqp("bunnymq")
    ch = conn.channel()
    problems, got = [], 0
    for i in range(count):
        method, props, body = ch.basic_get(queue, auto_ack=True)
        if method is None:
            problems.append(f"only {i} messages")
            break
        got += 1
        want = expected_props(kind, i)
        seen = (props.content_type, props.delivery_mode, props.message_id, props.correlation_id,
                props.priority, props.timestamp, {k: props.headers.get(k) for k in ("tenant", "n")} if props.headers else None,
                json.loads(body))
        expected = (want.content_type, 2, want.message_id, want.correlation_id, want.priority, want.timestamp,
                    {"tenant": "acme", "n": i}, {kind: i})
        if seen != expected and len(problems) < 3:
            problems.append(f"#{i}: got {seen}, want {expected}")
    if late is not None:
        method, _, body = ch.basic_get(queue, auto_ack=True)
        if body != late:
            problems.append(f"the message published late is missing (got {body!r})")
    extra = ch.basic_get(queue, auto_ack=True)[0] is not None
    conn.close()
    check(f"{queue}: messages and properties intact, in order", not problems and not extra,
          f"{got} checked" if not problems and not extra else "; ".join(problems) + (", extra messages" if extra else ""))


def verify_routing():
    conn = amqp("bunnymq")
    ch = conn.channel()
    ch.confirm_delivery()
    ch.basic_publish("events", "order.paid", b"new", pika.BasicProperties(delivery_mode=2))
    ch.basic_publish("events", "payment.refund", b"new", pika.BasicProperties(delivery_mode=2))
    routed = all(ch.basic_get(q, auto_ack=True)[2] == b"new" for q in ("orders", "payments"))
    conn.close()
    policy = api("bunnymq", "GET", f"queues/{VHOST}/orders").get("policy")
    check("BunnyMQ routes new messages through the migrated bindings", routed)
    check("the migrated policy applies", policy == "orders-limit", f"orders has policy {policy!r}")


def main():
    seed()
    migrate_definitions()
    move_messages()
    verify_messages("orders", "order", ORDERS, late=b"late")
    verify_messages("payments", "payment", PAYMENTS)
    verify_routing()
    print("migration:", "ok" if not failures else f"FAIL ({', '.join(failures)})")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
