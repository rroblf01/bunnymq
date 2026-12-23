"""Exchange type, tracing and shovel differential scenarios: BunnyMQ versus
RabbitMQ 4.3 (consistent hash and local random exchanges, the event exchange,
the firehose tracer, the tracing plugin, dynamic shovels and federation)."""

import base64
import datetime
import json
import os
import re
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import paho.mqtt.client as mqtt
import pika
from rabbitmq_amqp_python_client.qpid.proton import Message
from rabbitmq_amqp_python_client.qpid.proton.utils import BlockingConnection
from pika.exceptions import ChannelClosedByBroker, ConnectionClosedByBroker, UnroutableError

VH = "exchanges-diff"


def api(host, method, path, body=None, user="guest", password="guest"):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(f"http://{host}:15672{path}", data=data, method=method)
    r.add_header("Authorization", "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode())
    r.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(r, timeout=10) as res:
            raw = res.read()
            return res.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw)
        except ValueError:
            return e.code, None


def connect(host, vhost=VH, user="guest", password="guest", name=None):
    props = {"connection_name": name} if name else None
    return pika.BlockingConnection(pika.ConnectionParameters(
        host=host, virtual_host=vhost, credentials=pika.PlainCredentials(user, password),
        client_properties=props))


def refused(fn):
    try:
        fn()
        return "ok"
    except ChannelClosedByBroker as e:
        return ["channel", e.reply_code, e.reply_text]
    except ConnectionClosedByBroker as e:
        return ["connection", e.reply_code, e.reply_text]


def setup(host):
    api(host, "DELETE", f"/api/vhosts/{VH}")
    api(host, "PUT", f"/api/vhosts/{VH}", {})
    api(host, "PUT", f"/api/permissions/{VH}/guest", {"configure": ".*", "write": ".*", "read": ".*"})


def drain(ch, queue):
    out = []
    while True:
        method, props, body = ch.basic_get(queue, auto_ack=True)
        if method is None:
            return out
        out.append((method, props, body))


def norm(value, host):
    """Makes broker-specific values (host names, pids, addresses, times)
    comparable."""
    if isinstance(value, dict) and "exchange_types" in value:
        # BunnyMQ always has the delayed message exchange; this RabbitMQ
        # runs without its plugin.
        value = dict(value, exchange_types=[t for t in value["exchange_types"] if t != "x-delayed-message"])
    if isinstance(value, dict):
        volatile = ("timestamp_in_ms", "connected_at", "peer_port", "container_id")
        return {norm(k, host): ("<n>" if k in volatile else norm(v, host)) for k, v in sorted(value.items())}
    if isinstance(value, (list, tuple)):
        return [norm(v, host) for v in value]
    if isinstance(value, bytes):
        try:
            value = value.decode()
        except UnicodeDecodeError:
            return "<binary>"
    if isinstance(value, datetime.datetime):
        return "<time>"
    if isinstance(value, str):
        value = re.sub(r"<[\w@.-]*\.\d+\.\d+>", "<pid>", value)
        value = value.replace(f"rabbit@{host}", "rabbit@<node>")
        value = re.sub(r"\d+\.\d+\.\d+\.\d+:\d+", "<addr>", value)
        value = re.sub(r"^\{\d+(,\d+){7}\}$", "<ip>", value)
        value = re.sub(r"amq\.gen-[\w-]+", "amq.gen-<id>", value)
        value = re.sub(r"amq\.ctag-[\w-]+", "amq.ctag-<id>", value)
    return value


# ---- x-consistent-hash -----------------------------------------------------

def hash_setup(host, name, args=None, weights=(1, 1, 2, 3)):
    c = connect(host)
    ch = c.channel()
    ch.exchange_declare(name, "x-consistent-hash", durable=True, arguments=args)
    queues = []
    for i, w in enumerate(weights):
        q = f"{name}.q{i}"
        ch.queue_declare(q, durable=True)
        ch.queue_bind(q, name, str(w))
        queues.append(q)
    return c, ch, queues


def assignment(ch, queues, field):
    """Which queue each message landed in, by the given body or header."""
    out = {}
    for q in queues:
        for _, props, body in drain(ch, q):
            out[field(props, body)] = q
    return out


def scenario_consistent_hash_routing_key(host):
    setup(host)
    c, ch, queues = hash_setup(host, "chx")
    for i in range(2000):
        ch.basic_publish("chx", f"key-{i}", f"key-{i}".encode())
    time.sleep(0.5)
    where = assignment(ch, queues, lambda p, b: b.decode())
    counts = {q: sum(1 for v in where.values() if v == q) for q in queues}
    # The same key always lands in the same queue.
    for i in range(50):
        ch.basic_publish("chx", f"key-{i}", f"again-{i}".encode())
    time.sleep(0.3)
    again = assignment(ch, queues, lambda p, b: b.decode().replace("again", "key"))
    stable = all(where[k] == q for k, q in again.items())
    c.close()
    return {"counts": counts, "first": [where[f"key-{i}"] for i in range(40)], "stable": stable}


def scenario_consistent_hash_header_and_property(host):
    setup(host)
    out = {}
    for label, args, publish in [
        ("header", {"hash-header": "user"},
         lambda i: pika.BasicProperties(headers={"user": f"u{i}"})),
        ("message_id", {"hash-property": "message_id"},
         lambda i: pika.BasicProperties(message_id=f"m{i}")),
        ("correlation_id", {"hash-property": "correlation_id"},
         lambda i: pika.BasicProperties(correlation_id=f"c{i}")),
        ("timestamp", {"hash-property": "timestamp"},
         lambda i: pika.BasicProperties(timestamp=1_700_000_000 + i)),
    ]:
        name = f"chx-{label}"
        c, ch, queues = hash_setup(host, name, args)
        for i in range(300):
            ch.basic_publish(name, "ignored", str(i).encode(), publish(i))
        # Without the header or property.
        ch.basic_publish(name, "ignored", b"missing")
        time.sleep(0.5)
        where = assignment(ch, queues, lambda p, b: b.decode())
        out[label] = {"first": [where.get(str(i)) for i in range(25)],
                      "missing": where.get("missing"), "total": len(where)}
        c.close()
    return out


def attempt(host, fn):
    """Runs fn(channel) on a new connection; returns 'ok' or the error."""
    c = connect(host)
    try:
        return refused(lambda: fn(c.channel()))
    finally:
        if c.is_open:
            c.close()


def scenario_consistent_hash_errors(host):
    setup(host)
    out = {}
    for label, args in [("both_args", {"hash-header": "h", "hash-property": "message_id"}),
                        ("bad_property", {"hash-property": "nope"}),
                        ("header_not_string", {"hash-header": 5}),
                        ("property_not_string", {"hash-property": 5})]:
        out[label] = attempt(host, lambda ch, a=args, l=label: ch.exchange_declare(
            f"chx-{l}", "x-consistent-hash", arguments=a))
    c = connect(host)
    ch = c.channel()
    ch.exchange_declare("chx-e", "x-consistent-hash")
    ch.queue_declare("chx-e.q", durable=True)
    ch.exchange_declare("chx-dst", "fanout")
    c.close()
    for label, key in [("weight_word", "abc"), ("weight_zero", "0"), ("weight_negative", "-1"),
                       ("weight_empty", ""), ("weight_max", "10000"), ("weight_too_big", "10001"),
                       ("weight_spaces", " 2")]:
        out[label] = attempt(host, lambda ch, k=key: ch.queue_bind("chx-e.q", "chx-e", k))
        attempt(host, lambda ch, k=key: ch.queue_unbind("chx-e.q", "chx-e", k))
    out["exchange_destination"] = attempt(host, lambda ch: ch.exchange_bind("chx-dst", "chx-e", "2"))
    c = connect(host)
    ch = c.channel()
    # Unbinding removes the queue from the ring; with no binding left the
    # message is unroutable.
    ch.queue_bind("chx-e.q", "chx-e", "3")
    ch.queue_unbind("chx-e.q", "chx-e", "3")
    ch.exchange_unbind("chx-dst", "chx-e", "2")
    ch.confirm_delivery()
    try:
        ch.basic_publish("chx-e", "k", b"x", mandatory=True)
        out["after_unbind"] = "routed"
    except UnroutableError:
        out["after_unbind"] = "unroutable"
    c.close()
    status, x = api(host, "GET", f"/api/exchanges/{VH}/chx-e")
    out["api"] = {k: x.get(k) for k in ("type", "durable", "auto_delete", "internal", "arguments")} if status == 200 else status
    status, overview = api(host, "GET", "/api/overview")
    out["exchange_types"] = sorted(t["name"] for t in overview.get("exchange_types", []))
    return out


def scenario_consistent_hash_rebinding(host):
    """Adding a queue moves only part of the keys; removing it moves them back."""
    setup(host)
    c, ch, queues = hash_setup(host, "chx-r", weights=(1, 1, 1))
    ch.queue_declare("chx-r.extra", durable=True)
    def route():
        for i in range(600):
            ch.basic_publish("chx-r", f"k{i}", f"k{i}".encode())
        time.sleep(0.5)
        return assignment(ch, queues + ["chx-r.extra"], lambda p, b: b.decode())
    before = route()
    ch.queue_bind("chx-r.extra", "chx-r", "1")
    added = route()
    ch.queue_unbind("chx-r.extra", "chx-r", "1")
    removed = route()
    c.close()
    return {"moved_when_added": sum(1 for k in before if before[k] != added[k]),
            "only_to_new_queue": all(added[k] in (before[k], "chx-r.extra") for k in before),
            "same_after_removal": before == removed,
            "first": [added[f"k{i}"] for i in range(30)]}


# ---- x-local-random ---------------------------------------------------------

def scenario_local_random(host):
    setup(host)
    out = {}
    out["declare"] = attempt(host, lambda ch: ch.exchange_declare("lr", "x-local-random"))
    out["declare_durable"] = attempt(host, lambda ch: ch.exchange_declare("lr-d", "x-local-random", durable=True))
    queues = [f"lr.q{i}" for i in range(3)]
    for i, q in enumerate(queues):
        attempt(host, lambda ch, q=q: ch.queue_declare(q, durable=True))
        out[f"bind_{i}"] = attempt(host, lambda ch, q=q: ch.queue_bind(q, "lr", ""))
    out["bind_with_key"] = attempt(host, lambda ch: ch.queue_bind(queues[0], "lr", "anything"))
    attempt(host, lambda ch: ch.exchange_declare("lr-dst", "fanout"))
    out["exchange_destination"] = attempt(host, lambda ch: ch.exchange_bind("lr-dst", "lr", ""))
    c = connect(host)
    ch = c.channel()
    for i in range(300):
        ch.basic_publish("lr", f"rk{i}", str(i).encode())
    time.sleep(0.5)
    got = {q: len(drain(ch, q)) for q in queues}
    out["total"] = sum(got.values())
    out["every_queue_used"] = all(n > 0 for n in got.values())
    ch.exchange_declare("lr-empty", "x-local-random")
    ch.confirm_delivery()
    try:
        ch.basic_publish("lr-empty", "k", b"x", mandatory=True)
        out["no_binding"] = "routed"
    except UnroutableError:
        out["no_binding"] = "unroutable"
    c.close()
    status, x = api(host, "GET", f"/api/exchanges/{VH}/lr")
    out["api"] = {k: x.get(k) for k in ("type", "durable", "auto_delete", "internal")} if status == 200 else status
    return out


# ---- x-modulus-hash and sender-selected distribution (CC/BCC) ------------

def scenario_modulus_hash(host):
    setup(host)
    c = connect(host)
    ch = c.channel()
    ch.exchange_declare("mx", "x-modulus-hash")
    queues = [f"mx.q{i}" for i in (3, 1, 2)]
    for q in queues:
        ch.queue_declare(q, durable=True)
        ch.queue_bind(q, "mx", "whatever")
    ch.exchange_declare("mx-dst", "fanout")
    ch.exchange_bind("mx-dst", "mx", "")
    ch.queue_declare("mx.via-exchange", durable=True)
    ch.queue_bind("mx.via-exchange", "mx-dst", "")
    for i in range(400):
        ch.basic_publish("mx", f"k{i}", f"k{i}".encode())
    ch.basic_publish("mx", "k0", b"cc", pika.BasicProperties(headers={"CC": ["k1", "k2"]}))
    time.sleep(0.5)
    where = {}
    for q in queues + ["mx.via-exchange"]:
        for _, _, body in drain(ch, q):
            where[body.decode()] = q
    c.close()
    return {"keys": [where.get(f"k{i}") for i in range(400)], "with_cc": where.get("cc")}


def scenario_sender_selected(host):
    setup(host)
    c = connect(host)
    ch = c.channel()
    ch.exchange_declare("ssd", "direct")
    ch.exchange_declare("sst", "topic")
    for q in ("ss.a", "ss.b", "ss.c", "ss.d"):
        ch.queue_declare(q, durable=True)
    ch.queue_bind("ss.a", "ssd", "a")
    ch.queue_bind("ss.b", "ssd", "b")
    ch.queue_bind("ss.c", "ssd", "c")
    ch.queue_bind("ss.d", "sst", "d.*")
    ch.basic_publish("ssd", "a", b"direct", pika.BasicProperties(headers={"CC": ["b"], "BCC": ["c", "a"], "x": 1}))
    ch.basic_publish("sst", "none", b"topic", pika.BasicProperties(headers={"CC": ["d.1", "d.2"]}))
    ch.basic_publish("", "ss.a", b"default", pika.BasicProperties(headers={"CC": ["ss.b"], "BCC": ["ss.c"]}))
    time.sleep(0.5)
    out = {}
    out["cc_not_list"] = refused(lambda: (ch.basic_publish("ssd", "z", b"x", pika.BasicProperties(headers={"CC": "a"})), ch.queue_declare("ss.a", passive=True)))
    ch = c.channel()
    for q in ("ss.a", "ss.b", "ss.c", "ss.d"):
        out[q] = [[b.decode(), m.routing_key, p.headers] for m, p, b in drain(ch, q)]
    c.close()
    return out


# ---- the event exchange (rabbitmq_event_exchange) --------------------------

def scenario_event_exchange(host):
    setup(host)
    out = {}
    status, x = api(host, "GET", "/api/exchanges/%2F/amq.rabbitmq.event")
    out["exchange"] = {k: x.get(k) for k in ("type", "durable", "auto_delete", "internal")} if status == 200 else status
    out["in_other_vhost"] = api(host, "GET", f"/api/exchanges/{VH}/amq.rabbitmq.event")[0]

    listener = connect(host, vhost="/")
    lch = listener.channel()
    q = lch.queue_declare("", exclusive=True).method.queue
    lch.queue_bind(q, "amq.rabbitmq.event", "#")
    time.sleep(0.5)
    drain(lch, q)

    # Actions whose events we expect, in this order.
    c = connect(host, name="events-actor")
    ch = c.channel()
    ch.exchange_declare("ev.x", "direct", durable=True)
    ch.queue_declare("ev.q", durable=True, arguments={"x-max-length": 10})
    ch.queue_bind("ev.q", "ev.x", "rk", arguments={"a": 1})
    tag = ch.basic_consume("ev.q", lambda *a: None, consumer_tag="ev-consumer")
    ch.basic_cancel(tag)
    ch.queue_unbind("ev.q", "ev.x", "rk", arguments={"a": 1})
    ch.queue_delete("ev.q")
    ch.exchange_delete("ev.x")
    c.close()
    api(host, "PUT", "/api/users/ev-user", {"password": "p", "tags": "monitoring"})
    api(host, "PUT", "/api/users/ev-user", {"password": "p2", "tags": "monitoring"})
    api(host, "PUT", f"/api/permissions/{VH}/ev-user", {"configure": ".*", "write": ".*", "read": ".*"})
    api(host, "DELETE", f"/api/permissions/{VH}/ev-user")
    api(host, "DELETE", "/api/users/ev-user")
    api(host, "PUT", f"/api/policies/{VH}/ev-policy", {"pattern": "^x", "definition": {"max-length": 5}})
    api(host, "DELETE", f"/api/policies/{VH}/ev-policy")
    api(host, "PUT", f"/api/vhost-limits/{VH}/max-queues", {"value": 10})
    api(host, "DELETE", f"/api/vhost-limits/{VH}/max-queues")
    api(host, "PUT", "/api/vhosts/ev-vhost", {})
    api(host, "DELETE", "/api/vhosts/ev-vhost")
    try:
        connect(host, password="wrong").close()
    except Exception:
        pass
    time.sleep(1)

    events = []
    for _, props, body in drain(lch, q):
        events.append({"key": _.routing_key, "headers": norm(props.headers or {}, host),
                       "body": body.decode(), "timestamp": props.timestamp is not None,
                       "content_type": props.content_type, "delivery_mode": props.delivery_mode})
    listener.close()
    out["events"] = events
    return out


# ---- the firehose tracer ---------------------------------------------------

def scenario_firehose(host):
    setup(host)
    out = {}
    status, x = api(host, "GET", f"/api/exchanges/{VH}/amq.rabbitmq.trace")
    out["exchange"] = {k: x.get(k) for k in ("type", "durable", "auto_delete", "internal")} if status == 200 else status
    out["tracing_before"] = api(host, "GET", f"/api/vhosts/{VH}")[1].get("tracing")
    out["trace_on"] = api(host, "PUT", f"/api/vhosts/{VH}", {"tracing": True})[0]
    out["tracing_after"] = api(host, "GET", f"/api/vhosts/{VH}")[1].get("tracing")

    c = connect(host, name="tracer")
    ch = c.channel()
    tq = ch.queue_declare("", exclusive=True).method.queue
    ch.queue_bind(tq, "amq.rabbitmq.trace", "#")
    ch.exchange_declare("fx", "direct")
    ch.queue_declare("fq", durable=True)
    ch.queue_bind("fq", "fx", "rk")
    ch.basic_publish("fx", "rk", b"traced body", pika.BasicProperties(
        content_type="text/plain", message_id="m1", headers={"h": "v"}, delivery_mode=2))
    ch.basic_publish("fx", "nowhere", b"unrouted")
    time.sleep(0.3)
    method, props, body = ch.basic_get("fq", auto_ack=False)
    ch.basic_nack(method.delivery_tag, requeue=True)
    method, props, body = ch.basic_get("fq", auto_ack=True)
    time.sleep(0.5)
    traces = []
    for m, p, b in drain(ch, tq):
        traces.append({"key": m.routing_key, "exchange": m.exchange, "headers": norm(p.headers or {}, host),
                       "body": b.decode(), "props": norm({k: v for k, v in vars(p).items() if v is not None and k != "headers"}, host)})
    out["traces"] = traces

    out["trace_off"] = api(host, "PUT", f"/api/vhosts/{VH}", {"tracing": False})[0]
    ch.basic_publish("fx", "rk", b"not traced")
    time.sleep(0.3)
    out["after_off"] = len(drain(ch, tq))
    c.close()
    return out


def raw_api(host, method, path):
    r = urllib.request.Request(f"http://{host}:15672{path}", method=method)
    r.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    try:
        with urllib.request.urlopen(r, timeout=10) as res:
            return res.status, res.headers.get("Content-Type"), res.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.headers.get("Content-Type"), e.read().decode()


def trace_text(text):
    """A text trace log without its times, addresses and node."""
    text = re.sub(r"\d{4}-\d\d-\d\dT[\d:.]+[+-]\d\d:\d\d", "<time>", text)
    return text


def scenario_tracing_plugin(host):
    """The rabbitmq_tracing plugin's /api/traces and /api/trace-files."""
    setup(host)
    out = {}
    for f in api(host, "GET", "/api/trace-files")[1]:
        api(host, "DELETE", "/api/trace-files/" + urllib.parse.quote(f["name"], safe=""))
    put = lambda name, body, vh=VH: api(host, "PUT", f"/api/traces/{vh}/{name}", body)[0:2]
    out["bad format"] = put("t", {"format": "xml", "pattern": "#"})
    out["missing"] = put("t", {"format": "json"})
    out["bad name"] = put("..%2Fx", {"format": "json", "pattern": "#"})
    out["bad payload"] = put("t", {"format": "json", "pattern": "#", "max_payload_bytes": "x"})
    out["no vhost"] = put("t", {"format": "json", "pattern": "#"}, "no-such-vhost")[0]
    out["json"] = put("tj", {"format": "json", "pattern": "#", "max_payload_bytes": 5})
    out["text"] = put("tt", {"format": "text", "pattern": "publish.#", "tracer_connection_username": "guest",
                             "tracer_connection_password": "guest"})
    # A refused PUT (bad credentials, or a name already tracing) leaves a
    # broken trace behind in RabbitMQ, so this scenario avoids them.
    out["tracing"] = api(host, "GET", f"/api/vhosts/{VH}")[1]["tracing"]
    out["list"] = api(host, "GET", "/api/traces")
    out["one"] = api(host, "GET", f"/api/traces/{VH}/tj")
    out["node"] = api(host, "GET", f"/api/traces/node/rabbit@{host}/{VH}/tj")[0]
    out["other node"] = api(host, "GET", "/api/traces/node/rabbit@nowhere")
    out["missing trace"] = api(host, "GET", f"/api/traces/{VH}/zz")

    c = connect(host)
    ch = c.channel()
    ch.queue_declare("tq", durable=True)
    ch.basic_publish("", "tq", b"hello world", pika.BasicProperties(
        content_type="text/plain", headers={"h": 1, "s": "v"}, delivery_mode=2, priority=3))
    ch.basic_get("tq", auto_ack=True)
    ch.basic_publish("", "tq", b"second", pika.BasicProperties(
        message_id="m-2", correlation_id="c" * 30, app_id="app",
        headers={"nested": {"a": [1, "x", {"deep": "y" * 40}], "b": True}, "long": "z" * 70, "n": 3}))
    time.sleep(1)
    c.close()

    out["delete"] = [api(host, "DELETE", f"/api/traces/{VH}/{n}")[0] for n in ("tj", "tt", "tt")]
    out["tracing after"] = api(host, "GET", f"/api/vhosts/{VH}")[1]["tracing"]
    files = api(host, "GET", "/api/trace-files")[1]
    out["files"] = sorted(f["name"] for f in files)
    status, ctype, body = raw_api(host, "GET", "/api/trace-files/tj.log")
    lines = [json.loads(l) for l in body.splitlines() if l]
    for l in lines:
        l["timestamp"] = "<time>"
    out["tj.log"] = [status, ctype, lines]
    status, ctype, body = raw_api(host, "GET", "/api/trace-files/tt.log")
    out["tt.log"] = [status, ctype, trace_text(body)]
    out["missing file"] = raw_api(host, "GET", "/api/trace-files/zz.log")[0]
    out["unsafe file"] = raw_api(host, "GET", "/api/trace-files/..%2Fx")[0]
    out["delete files"] = [raw_api(host, "DELETE", f"/api/trace-files/{n}")[0] for n in ("tj.log", "tt.log", "tt.log")]
    return out


def wait_for(fn, timeout=15):
    """Polls fn until it returns a true value."""
    deadline = time.time() + timeout
    while True:
        value = fn()
        if value or time.time() > deadline:
            return value
        time.sleep(0.2)


def stable(fn, hold, timeout):
    """Polls fn until it returns a true value that does not change for
    hold seconds; returns the last value if timeout passes first."""
    deadline = time.time() + timeout
    last, since = None, time.time()
    while True:
        value = fn()
        if value != last:
            last, since = value, time.time()
        if (value and time.time() - since >= hold) or time.time() > deadline:
            return last
        time.sleep(0.2)


def scenario_shovel_plugin(host):
    """Dynamic shovels: parameter validation, status, moved messages,
    direct connections, delete-after, restart and delete."""
    setup(host)
    out = {}
    path = f"/api/parameters/shovel/{VH}/"
    put = lambda name, value: api(host, "PUT", path + name, {"value": value})[0:2]
    direct, remote = f"amqp:///{VH}", f"amqp://guest:guest@{host}/{VH}"
    base = {"src-uri": direct, "src-queue": "a", "dest-uri": direct, "dest-queue": "b"}
    out["empty"] = put("s0", {})
    out["both sources"] = put("s0", dict(base, **{"src-exchange": "x"}))
    out["bad uri"] = put("s0", dict(base, **{"src-uri": "http://x"}))
    out["bad ack"] = put("s0", dict(base, **{"ack-mode": "foo"}))
    out["bad type"] = put("s0", dict(base, **{"src-queue": 5}))
    out["bad delete"] = put("s0", dict(base, **{"src-delete-after": "x"}))
    out["unknown key"] = put("s0", dict(base, zzz=1))
    # RabbitMQ lists the protocols of a bad src-protocol in no fixed order.
    out["uri lists"] = put("s0", dict(base, **{"src-uri": [], "dest-uri": [direct, 5]}))
    out["no vhost"] = api(host, "PUT", "/api/parameters/shovel/no-such-vhost/s0", {"value": base})[0]
    out["unknown component"] = api(host, "PUT", f"/api/parameters/foo/{VH}/x", {"value": {}})[0:2]
    out["no value"] = api(host, "PUT", path + "s0", {})[0:2]

    c = connect(host)
    ch = c.channel()
    for q in ("sq1", "sq4", "dqx"):
        ch.queue_declare(q, durable=True)
    ch.queue_bind("dqx", "amq.direct", "dk")
    for i in range(2):
        ch.basic_publish("", "sq4", b"x")
    for i in range(3):
        ch.basic_publish("", "sq1", b"m%d" % i, pika.BasicProperties(headers={"h": i}, message_id=f"id{i}"))

    status = lambda: {s["name"]: s for s in api(host, "GET", f"/api/shovels/{VH}")[1]}
    out["s1"] = put("s1", {"src-uri": direct, "src-queue": "sq1", "dest-uri": remote, "dest-queue": "dq1",
                           "dest-add-forward-headers": True, "dest-publish-properties": {"delivery_mode": 2, "app_id": "shov"}})
    out["s1 again"] = put("s1", {"src-uri": direct, "src-queue": "sq1", "dest-uri": remote, "dest-queue": "dq1",
                                 "dest-add-forward-headers": True, "dest-publish-properties": {"delivery_mode": 2, "app_id": "shov"}})
    out["s2"] = put("s2", {"src-uri": direct, "src-exchange": "amq.topic", "src-exchange-key": "k.#",
                           "dest-uri": direct, "dest-exchange": "amq.direct", "dest-exchange-key": "dk"})
    out["s3"] = put("s3", {"src-uri": "amqp://guest:guest@nowhere.invalid", "src-queue": "q", "dest-uri": direct,
                           "dest-queue": "q2", "reconnect-delay": 0})
    out["s4"] = put("s4", {"src-uri": direct, "src-queue": "sq4", "dest-uri": direct, "dest-queue": "dq4",
                           "src-delete-after": "queue-length"})
    wait_for(lambda: status().get("s1", {}).get("forwarded") == 3)
    wait_for(lambda: status().get("s2", {}).get("state") == "running")
    ch.basic_publish("amq.topic", "k.a", b"topic msg")
    wait_for(lambda: status().get("s2", {}).get("forwarded") == 1)
    wait_for(lambda: status().get("s3", {}).get("state") == "terminated")
    wait_for(lambda: "s4" not in status())
    out["parameters"] = sorted(p["name"] for p in api(host, "GET", f"/api/parameters/shovel/{VH}")[1])
    out["parameter"] = api(host, "GET", path + "s1")
    stat = []
    for s in sorted(status().values(), key=lambda s: s["name"]):
        stat.append(dict(s, timestamp=re.sub(r"\d+", "0", s["timestamp"])))
    out["status"] = stat
    out["definition"] = api(host, "GET", f"/api/shovels/vhost/{VH}/s1")
    out["moved"] = [[body, props.app_id, props.delivery_mode, props.message_id, props.headers]
                    for _, props, body in drain(ch, "dq1")]
    out["exchange moved"] = [[body, props.headers] for _, props, body in drain(ch, "dqx")]
    out["delete-after moved"] = len(drain(ch, "dq4"))
    # RabbitMQ lists connections once their first stats are emitted.
    shovel_conns = lambda: sorted([c["type"], c["protocol"], c["user"], c["client_properties"].get("connection_name")]
                                  for c in api(host, "GET", f"/api/vhosts/{VH}/connections")[1]
                                  if c["client_properties"].get("connection_name", "").startswith("Shovel"))
    out["connections"] = wait_for(lambda: len(shovel_conns()) >= 4 and shovel_conns())
    out["restart"] = [api(host, "DELETE", f"/api/shovels/vhost/{VH}/{n}/restart")[0] for n in ("s1", "zz")]
    out["delete"] = [api(host, "DELETE", f"/api/shovels/vhost/{VH}/{n}")[0] for n in ("s1", "zz")]
    out["after delete"] = sorted(p["name"] for p in api(host, "GET", f"/api/parameters/shovel/{VH}")[1])
    out["clear"] = [api(host, "DELETE", path + n)[0] for n in ("s2", "s3", "s3")]
    wait_for(lambda: not status())
    out["status after"] = status()
    c.close()
    return json.loads(json.dumps(out, default=str).replace(f"@{host}/", "@<host>/").replace(f"//{host}/", "//<host>/"))


def scenario_federation_plugin(host):
    """Federation: upstream and policy validation, exchange and queue links,
    the upstream's queue, exchange and bindings, forwarded messages and their
    headers, link status, restart and cleanup."""
    setup(host)
    up_vh = VH + "-up"
    api(host, "DELETE", f"/api/vhosts/{up_vh}")
    api(host, "PUT", f"/api/vhosts/{up_vh}", {})
    api(host, "PUT", f"/api/permissions/{up_vh}/guest", {"configure": ".*", "write": ".*", "read": ".*"})
    out = {}
    path = f"/api/parameters/federation-upstream/{VH}/"
    put = lambda name, value: api(host, "PUT", path + name, {"value": value})[0:2]
    pol = lambda name, d, apply_to="all", pattern="^f": api(
        host, "PUT", f"/api/policies/{VH}/{name}", {"pattern": pattern, "definition": d, "apply-to": apply_to})[0:2]
    out["empty"] = put("u0", {})
    out["bad"] = put("u0", {"uri": "http://x", "max-hops": 0.5, "ack-mode": "x", "zz": 1, "prefetch-count": "a"})
    out["set bad"] = api(host, "PUT", f"/api/parameters/federation-upstream-set/{VH}/s0", {"value": [{"uri": "amqp://"}]})[0:2]
    out["set not list"] = api(host, "PUT", f"/api/parameters/federation-upstream-set/{VH}/s0", {"value": {"a": 1}})[0]
    out["federation component"] = api(host, "PUT", f"/api/parameters/federation/{VH}/x", {"value": {"a": 1}})[0:2]
    out["policy two keys"] = pol("p0", {"federation-upstream": "a", "federation-upstream-set": "b"})
    out["policy bad upstream"] = pol("p0", {"federation-upstream": 5})
    out["policy bad set"] = pol("p0", {"federation-upstream-set": True})
    out["policy bad pattern"] = pol("p0", {"federation-upstream-pattern": "("})
    out["u1"] = put("u1", {"uri": f"amqp://guest:guest@{host}/{up_vh}", "expires": 3600000})
    out["u2"] = put("u2", {"uri": "amqp://guest:guest@nowhere.invalid", "reconnect-delay": 30})
    out["policy x"] = pol("px", {"federation-upstream-set": "all"}, "exchanges", "^fx")
    out["policy q"] = pol("pq", {"federation-upstream": "u1"}, "queues", "^fq")

    up = connect(host, up_vh)
    uch = up.channel()
    dn = connect(host)
    dch = dn.channel()
    uch.exchange_declare("fx", "topic")
    uch.queue_declare("fq", durable=True)
    dch.exchange_declare("fx", "topic")
    dch.queue_declare("dq", durable=True)
    dch.queue_bind("dq", "fx", "a.#")
    dch.queue_bind("dq", "fx", "b", {"h": 1})
    dch.queue_declare("fq", durable=True)

    links = lambda: sorted(api(host, "GET", f"/api/federation-links/{VH}")[1],
                           key=lambda l: (l.get("exchange", l.get("queue")), l["upstream"]))
    running = lambda: sum(l["status"] == "running" for l in links())
    up_bindings = lambda: sorted([b["source"], b["destination"], b["routing_key"], b["arguments"]]
                                 for b in api(host, "GET", f"/api/bindings/{up_vh}")[1] if b["source"])
    wait_for(lambda: running() == 2 and len(up_bindings()) == 3)
    out["upstream queues"] = sorted([q["name"], q["durable"], q["arguments"]] for q in api(host, "GET", f"/api/queues/{up_vh}")[1])
    out["upstream exchanges"] = sorted([x["name"], x["type"], x["durable"], x["internal"], x["auto_delete"], x["arguments"]]
                                       for x in api(host, "GET", f"/api/exchanges/{up_vh}")[1] if x["name"] in ("fx",) or x["name"].startswith("federation"))
    out["upstream bindings"] = up_bindings()
    out["xfu declare"] = refused(lambda: uch.exchange_declare("xf1", "x-federation-upstream"))
    uch = up.channel()
    uch.basic_publish("fx", "a.b", b"hello", pika.BasicProperties(headers={"x": 1}, user_id="guest"))
    uch.basic_publish("fx", "zzz", b"nope")
    wait_for(lambda: api(host, "GET", f"/api/queues/{VH}/dq")[1].get("messages") == 1)
    out["exchange messages"] = [[body, props.user_id, props.headers] for _, props, body in drain(dch, "dq")]
    for i in range(3):
        uch.basic_publish("", "fq", b"q%d" % i, pika.BasicProperties(headers={"CC": ["c"]} if i == 0 else None))
    got = []
    dch.basic_consume("fq", lambda ch, m, p, b: (got.append([b, p.headers]), ch.basic_ack(m.delivery_tag)))
    deadline = time.time() + 15
    while len(got) < 3 and time.time() < deadline:
        dn.process_data_events(0.2)
    out["queue messages"] = got

    stat = []
    # RabbitMQ adds a channel's message_stats once its stats timer fires.
    for l in links():
        lc = l.pop("local_channel", None)
        stat.append(dict(l, id="<id>", timestamp=re.sub(r"\d+", "0", l["timestamp"]),
                         local_channel=lc and sorted(k for k in lc if k != "message_stats")))
    out["links"] = stat
    out["down"] = [l["upstream"] for l in api(host, "GET", "/api/federation-links/state/down")[1] if l["vhost"] == VH]
    out["down vhost"] = [l["upstream"] for l in api(host, "GET", f"/api/federation-links/{VH}/state/down")[1]]
    lid = [l for l in links() if l["upstream"] == "u1" and l.get("exchange") == "fx"][0]["id"]
    out["restart"] = [api(host, "DELETE", f"/api/federation-links/vhost/{VH}/{i}/rabbit@{host}/restart")[0] for i in (lid, "zz")]
    out["restart other node"] = api(host, "DELETE", f"/api/federation-links/vhost/{VH}/{lid}/rabbit@other/restart")[0]
    # RabbitMQ lists connections once their first stats are emitted.
    conns = lambda: sorted([c["type"], c["vhost"], c["user"], c["client_properties"].get("connection_name")]
                           for c in api(host, "GET", "/api/connections")[1]
                           if c["vhost"] in (VH, up_vh) and "Federation" in str(c["client_properties"].get("connection_name")))
    # RabbitMQ emits the stats of its connections every 5 seconds, so the list
    # can grow after four are visible: wait until it holds still for longer.
    out["connections"] = stable(lambda: len(conns()) >= 4 and conns(), hold=6.5, timeout=40)
    out["exchange types"] = sorted(t["name"] for t in api(host, "GET", "/api/overview")[1]["exchange_types"] if t["name"] != "x-delayed-message")
    dch.queue_delete("fq")
    wait_for(lambda: all(l.get("queue") != "fq" for l in links()))
    api(host, "DELETE", f"/api/policies/{VH}/px")
    wait_for(lambda: not links())
    wait_for(lambda: not [x for x in api(host, "GET", f"/api/exchanges/{up_vh}")[1] if x["name"].startswith("federation")])
    out["upstream queues after"] = sorted(q["name"] for q in api(host, "GET", f"/api/queues/{up_vh}")[1])
    for c in (up, dn):
        c.close()
    api(host, "DELETE", f"/api/vhosts/{up_vh}")
    return json.loads(json.dumps(out, default=str).replace(f"@{host}/", "@<host>/").replace(f"//{host}/", "//<host>/"))


def stomp_frames(sock):
    """Reads frames until the socket is quiet."""
    sock.settimeout(1)
    data = b""
    try:
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            data += chunk
    except socket.timeout:
        pass
    return [f.decode() for f in data.split(b"\0") if f.strip(b"\n")]


def scenario_firehose_protocols(host):
    """Publishes and deliveries over MQTT, STOMP and AMQP 1.0 are traced too."""
    setup(host)
    api(host, "PUT", f"/api/vhosts/{VH}", {"tracing": True})
    c = connect(host, name="tracer")
    ch = c.channel()
    tq = ch.queue_declare("", exclusive=True).method.queue
    ch.queue_bind(tq, "amq.rabbitmq.trace", "#")
    ch.queue_declare("mq", durable=True)
    ch.queue_bind("mq", "amq.topic", "m.in")
    ch.queue_declare("sq", durable=True)
    ch.queue_declare("aq", durable=True)

    # MQTT: a QoS 1 publish and a delivery to a QoS 1 subscription.
    got = []
    m = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="fh-client", protocol=mqtt.MQTTv311)
    m.username_pw_set(f"{VH}:guest", "guest")
    m.on_message = lambda cl, u, msg: got.append(msg.payload)
    m.connect(host, 1883)
    m.loop_start()
    m.subscribe("m/out", qos=1)[1]
    time.sleep(0.5)
    m.publish("m/in", b"from mqtt", qos=1).wait_for_publish(5)
    ch.basic_publish("amq.topic", "m.out", b"to mqtt")
    deadline = time.time() + 5
    while not got and time.time() < deadline:
        time.sleep(0.1)
    m.loop_stop()
    m.disconnect()

    # STOMP: a SEND and a MESSAGE.
    s = socket.create_connection((host, 61613))
    s.sendall(f"CONNECT\naccept-version:1.2\nhost:{VH}\nlogin:guest\npasscode:guest\n\n\0".encode())
    stomp_frames(s)
    s.sendall(b"SEND\ndestination:/amq/queue/sq\ncontent-type:text/plain\n\nfrom stomp\0")
    s.sendall(b"SUBSCRIBE\nid:0\ndestination:/amq/queue/sq\nack:auto\n\n\0")
    stomp_frames(s)
    s.sendall(b"DISCONNECT\n\n\0")
    s.close()

    # AMQP 1.0: a transfer in and a transfer out.
    a = BlockingConnection(f"amqp://guest:guest@{host}:5672/{VH}")
    snd = a.create_sender("/queues/aq")
    snd.send(Message(body="from amqp 1.0", durable=False, subject="s1"))
    snd.close()
    rcv = a.create_receiver("/queues/aq", credit=1)
    rcv.receive(timeout=5)
    rcv.accept()
    rcv.close()
    a.close()

    time.sleep(0.5)
    traces = []
    for mth, p, b in drain(ch, tq):
        traces.append({"key": mth.routing_key, "headers": norm(p.headers or {}, host), "body": b.decode(errors="replace"),
                       "props": norm({k: v for k, v in vars(p).items() if v is not None and k != "headers"}, host)})
    c.close()
    out = {"traces": sorted(traces, key=lambda t: (t["key"], t["body"]))}
    # RabbitMQ remembers tracing by vhost name: a vhost deleted while traced
    # comes back traced.
    api(host, "DELETE", f"/api/vhosts/{VH}")
    api(host, "PUT", f"/api/vhosts/{VH}", {})
    out["recreated_tracing"] = api(host, "GET", f"/api/vhosts/{VH}")[1].get("tracing")
    api(host, "PUT", f"/api/vhosts/{VH}", {"tracing": False})
    return out


def scenario_event_protocols(host):
    """Events of MQTT, STOMP and AMQP 1.0 connections, operator policies,
    user limits, topic permissions and the bindings of a deleted queue."""
    setup(host)
    listener = connect(host, vhost="/")
    lch = listener.channel()
    q = lch.queue_declare("", exclusive=True).method.queue
    lch.queue_bind(q, "amq.rabbitmq.event", "#")
    time.sleep(0.5)
    drain(lch, q)

    def mark(name):
        # A marker separating the protocols in the event stream.
        api(host, "PUT", f"/api/vhosts/ev-mark-{name}", {})
        api(host, "DELETE", f"/api/vhosts/ev-mark-{name}")
        time.sleep(0.5)

    m = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="ev-mqtt", protocol=mqtt.MQTTv311, clean_session=True)
    m.username_pw_set("guest", "guest")
    m.connect(host, 1883)
    m.loop_start()
    m.subscribe("ev/t", qos=1)
    time.sleep(0.5)
    m.disconnect()
    m.loop_stop()
    time.sleep(0.5)
    mark("stomp")

    s = socket.create_connection((host, 61613))
    s.sendall(b"CONNECT\naccept-version:1.2\nhost:/\nlogin:guest\npasscode:guest\n\n\0")
    stomp_frames(s)
    s.sendall(b"SUBSCRIBE\nid:0\ndestination:/queue/ev.stomp\nack:auto\n\n\0")
    stomp_frames(s)
    s.sendall(b"DISCONNECT\n\n\0")
    s.close()
    time.sleep(0.5)
    mark("amqp10")

    a = BlockingConnection(f"amqp://guest:guest@{host}:5672/")
    snd = a.create_sender("/queues/ev.stomp")
    snd.close()
    rcv = a.create_receiver("/queues/ev.stomp", credit=1)
    rcv.close()
    a.close()
    time.sleep(0.5)
    mark("objects")

    api(host, "PUT", f"/api/operator-policies/{VH}/ev-op", {"pattern": "^x", "definition": {"max-length": 5}})
    api(host, "DELETE", f"/api/operator-policies/{VH}/ev-op")
    api(host, "PUT", "/api/user-limits/guest/max-connections", {"value": 100})
    api(host, "DELETE", "/api/user-limits/guest/max-connections")
    api(host, "PUT", f"/api/topic-permissions/{VH}/guest", {"exchange": "amq.topic", "write": ".*", "read": ".*"})
    api(host, "DELETE", f"/api/topic-permissions/{VH}/guest")
    c = connect(host)
    ch = c.channel()
    ch.queue_declare("ev.bq", durable=True)
    ch.queue_bind("ev.bq", "amq.direct", "k1")
    ch.queue_delete("ev.bq")
    c.close()
    api(host, "DELETE", "/api/queues/%2F/ev.stomp")
    time.sleep(1)

    # Split at the marker vhosts; events of different processes may
    # interleave, so each section is compared in sorted order.
    sections, cur = {}, "mqtt"
    for mth, props, body in drain(lch, q):
        h = norm(props.headers or {}, host)
        name = h.get("name") if isinstance(h.get("name"), str) else ""
        if mth.routing_key == "vhost.created" and name.startswith("ev-mark-"):
            cur = name[len("ev-mark-"):]
        if name.startswith("ev-mark-") or str(h.get("vhost", "")).startswith("ev-mark-"):
            continue
        sections.setdefault(cur, []).append(json.dumps({"key": mth.routing_key, "headers": h}, sort_keys=True))
    listener.close()
    return {k: sorted(v) for k, v in sections.items()}


SCENARIOS = [v for k, v in sorted(globals().items()) if k.startswith("scenario_")]
if len(sys.argv) > 1:
    SCENARIOS = [s for s in SCENARIOS if any(a in s.__name__ for a in sys.argv[1:])]

hosts = [h for h in (os.environ.get("BROKER_A"), os.environ.get("BROKER_B")) if h]
failures = []
for scenario in SCENARIOS:
    results = []
    for host in hosts:
        try:
            results.append(norm(scenario(host), host))
        except Exception as e:  # report, keep going
            results.append(f"exception {type(e).__name__}: {e}")
        api(host, "DELETE", f"/api/vhosts/{VH}")
    if len(hosts) == 1:
        print(f"{scenario.__name__}: {json.dumps(results[0], indent=1)}", flush=True)
        continue
    status = "ok" if results[0] == results[1] else "MISMATCH"
    print(f"{status:8} {scenario.__name__}: A={json.dumps(results[0])}\n         B={json.dumps(results[1])}", flush=True)
    if results[0] != results[1]:
        failures.append(scenario.__name__)

if len(hosts) == 2:
    if failures:
        raise SystemExit(f"exchanges differential mismatches: {', '.join(failures)}")
    print(f"exchanges-diff: ok ({len(SCENARIOS)} scenarios)")
