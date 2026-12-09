"""Delayed message exchange differential scenarios: BunnyMQ versus RabbitMQ
4.2 with the rabbitmq_delayed_message_exchange plugin.

The plugin does not route topic delayed exchanges on RabbitMQ 4.2 (a plugin
bug), so these scenarios use direct, fanout and headers exchanges.
"""

import base64
import json
import os
import time
import urllib.error
import urllib.request
import uuid

import pika
from pika.exceptions import ChannelClosedByBroker, UnroutableError


def connect(host):
    return pika.BlockingConnection(pika.URLParameters(f"amqp://guest:guest@{host}:5672/%2F"))


def api(host, method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"http://{host}:15672{path}", data=data, method=method)
    req.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req) as res:
            text = res.read()
            return res.status, json.loads(text) if text else None
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")


def name(prefix):
    return f"diff.{prefix}.{uuid.uuid4().hex[:8]}"


def closed(fn):
    try:
        fn()
    except ChannelClosedByBroker as e:
        return [e.reply_code, e.reply_text]
    return None


def delayed(ch, typ="direct", **args):
    ex = name("dx")
    ch.exchange_declare(ex, "x-delayed-message", durable=True, arguments={"x-delayed-type": typ, **args})
    return ex


def queue(ch, ex, key="", arguments=None):
    q = ch.queue_declare(name("q"), durable=True).method.queue
    ch.queue_bind(q, ex, key, arguments=arguments)
    return q


def publish(ch, ex, key, body, delay=None, **props):
    headers = dict(props.pop("headers", {}))
    if delay is not None:
        headers["x-delay"] = delay
    ch.basic_publish(ex, key, body, pika.BasicProperties(headers=headers, **props), mandatory=props.pop("mandatory", False))


def drain(ch, q):
    out = []
    while True:
        m, p, b = ch.basic_get(q, auto_ack=True)
        if m is None:
            return out
        out.append([b.decode(), m.redelivered, m.exchange != "", m.routing_key, (p.headers or {}).get("x-delay")])


def cleanup(ch, exchanges=(), queues=()):
    for e in exchanges:
        ch.exchange_delete(e)
    for q in queues:
        ch.queue_delete(q)


def scenario_declare_validation(host):
    conn = connect(host)
    out = {}
    for label, args in [("none", {}), ("unknown", {"x-delayed-type": "foo"}),
                        ("itself", {"x-delayed-type": "x-delayed-message"}), ("int", {"x-delayed-type": 5})]:
        out[label] = closed(lambda: conn.channel().exchange_declare(name("dx"), "x-delayed-message", durable=True, arguments=args))
    ch = conn.channel()
    ex = delayed(ch)
    out["redeclare_unvalidated"] = closed(lambda: conn.channel().exchange_declare(ex, "x-delayed-message", durable=True, arguments={}))
    out["as_direct"] = closed(lambda: conn.channel().exchange_declare(ex, "direct", durable=True))
    out["as_direct"][1] = out["as_direct"][1].replace(ex, "<name>")
    out["passive"] = closed(lambda: conn.channel().exchange_declare(ex, "x-delayed-message", passive=True))
    status, body = api(host, "PUT", "/api/exchanges/%2F/" + name("dx"), {"type": "x-delayed-message", "durable": True, "arguments": {}})
    out["http_no_type"] = [status, body]
    hx = name("dx")
    out["http_ok"] = api(host, "PUT", "/api/exchanges/%2F/" + hx, {"type": "x-delayed-message", "durable": True, "arguments": {"x-delayed-type": "fanout"}})[0]
    status, info = api(host, "GET", "/api/exchanges/%2F/" + hx)
    out["http_info"] = [info["type"], info["arguments"], info["messages_delayed"]]
    _, types = api(host, "GET", "/api/overview")
    out["listed"] = "x-delayed-message" in [t["name"] for t in types["exchange_types"]]
    ch = conn.channel()
    cleanup(ch, [ex, hx])
    conn.close()
    return out


def scenario_delay_order_and_headers(host):
    conn = connect(host)
    ch = conn.channel()
    ex = delayed(ch)
    q = queue(ch, ex, "k")
    ch.confirm_delivery()
    for body, delay in [("late", 900), ("early", 300), ("now", None), ("zero", 0), ("negative", -50),
                        ("string", "600"), ("too_long", 2**32), ("bool", True)]:
        publish(ch, ex, "k", body, delay)
    _, info = api(host, "GET", f"/api/exchanges/%2F/{ex}")
    out = {"pending": info["messages_delayed"], "immediate": drain(ch, q)}
    time.sleep(1.3)
    out["delayed"] = drain(ch, q)
    _, info = api(host, "GET", f"/api/exchanges/%2F/{ex}")
    out["pending_after"] = info["messages_delayed"]
    cleanup(ch, [ex], [q])
    conn.close()
    return out


def scenario_consumer_order(host):
    conn = connect(host)
    ch = conn.channel()
    ex = delayed(ch, "fanout")
    q = queue(ch, ex)
    for body, delay in [("A", 1000), ("B", 200), ("C", 600)]:
        publish(ch, ex, "any", body, delay)
    got = []
    for m, p, b in ch.consume(q, auto_ack=True, inactivity_timeout=1.5):
        if m is None:
            break
        got.append(b.decode())
    ch.cancel()
    cleanup(ch, [ex], [q])
    conn.close()
    return got


def scenario_mandatory_and_alternate(host):
    conn = connect(host)
    ch = conn.channel()
    ch.confirm_delivery()
    ex = delayed(ch, "direct", **{"alternate-exchange": "amq.fanout"})
    q = queue(ch, ex, "k")
    aeq = queue(ch, "amq.fanout")
    out = {}
    for label, key, delay in [("routable_delayed", "k", 300), ("routable_now", "k", None), ("unroutable_delayed", "nobody", 300)]:
        try:
            ch.basic_publish(ex, key, label, pika.BasicProperties(headers={} if delay is None else {"x-delay": delay}), mandatory=True)
            out[label] = "confirmed"
        except UnroutableError:
            out[label] = "returned"
    time.sleep(0.8)
    out["queue"] = drain(ch, q)
    out["alternate"] = sorted(drain(ch, aeq), key=lambda m: str(m[4]))
    cleanup(ch, [ex], [q, aeq])
    conn.close()
    return out


def scenario_headers_and_properties(host):
    conn = connect(host)
    ch = conn.channel()
    ex = delayed(ch, "headers")
    q = queue(ch, ex, arguments={"x-match": "all", "color": "red"})
    publish(ch, ex, "", "red", 200, headers={"color": "red"}, priority=3, message_id="mid",
            content_type="text/plain", delivery_mode=2, expiration="60000", timestamp=12345)
    publish(ch, ex, "", "blue", 200, headers={"color": "blue"})
    time.sleep(0.6)
    m, p, b = ch.basic_get(q, auto_ack=True)
    out = [b.decode(), p.headers, p.priority, p.message_id, p.content_type, p.delivery_mode, p.expiration, p.timestamp,
           ch.queue_declare(q, passive=True).method.message_count]
    cleanup(ch, [ex], [q])
    conn.close()
    return out


def scenario_ttl_counts_from_routing(host):
    conn = connect(host)
    ch = conn.channel()
    ex = delayed(ch)
    q = queue(ch, ex, "k")
    publish(ch, ex, "k", "ttl500", 300, expiration="500")
    publish(ch, ex, "k", "ttl100", 300, expiration="100")
    time.sleep(0.55)
    out = [m[0] for m in drain(ch, q)]
    cleanup(ch, [ex], [q])
    conn.close()
    return out


def scenario_kept_by_exchange_name(host):
    conn = connect(host)
    ch = conn.channel()
    ex = delayed(ch)
    q = queue(ch, ex, "k")
    publish(ch, ex, "k", "survives-delete", 400)
    ch.exchange_delete(ex)
    ch.exchange_declare(ex, "x-delayed-message", durable=True, arguments={"x-delayed-type": "direct"})
    ch.queue_bind(q, ex, "k")
    gone = delayed(ch)
    publish(ch, gone, "k", "dropped", 200)
    ch.exchange_delete(gone)
    time.sleep(0.8)
    out = [m[0] for m in drain(ch, q)]
    cleanup(ch, [ex], [q])
    conn.close()
    return out


def scenario_exchange_to_exchange(host):
    conn = connect(host)
    ch = conn.channel()
    ex = delayed(ch, "fanout")
    dest = name("dest")
    ch.exchange_declare(dest, "fanout", durable=True)
    ch.exchange_bind(dest, ex)
    q = queue(ch, dest)
    publish(ch, ex, "x", "e2e", 200)
    out = [len(drain(ch, q))]
    time.sleep(0.5)
    out.append(drain(ch, q))
    cleanup(ch, [ex, dest], [q])
    conn.close()
    return out


SCENARIOS = [v for k, v in sorted(globals().items()) if k.startswith("scenario_")]

hosts = (os.environ["BROKER_A"], os.environ["BROKER_B"])
failures = []
for scenario in SCENARIOS:
    results = []
    for host in hosts:
        try:
            results.append(scenario(host))
        except Exception as e:  # report, keep going
            results.append(f"exception {type(e).__name__}: {e}")
    status = "ok" if results[0] == results[1] else "MISMATCH"
    print(f"{status:8} {scenario.__name__}: A={results[0]!r} B={results[1]!r}", flush=True)
    if results[0] != results[1]:
        failures.append(scenario.__name__)

if failures:
    raise SystemExit(f"delayed differential mismatches: {', '.join(failures)}")
print(f"delayed-diff: ok ({len(SCENARIOS)} scenarios)")
