"""Stream queue differential scenarios over AMQP 0-9-1: BunnyMQ versus
RabbitMQ 4.3."""

import datetime
import json
import os
import sys
import time
import uuid

import pika
from pika.exceptions import ChannelClosedByBroker, ConnectionClosedByBroker


def connect(host):
    return pika.BlockingConnection(pika.ConnectionParameters(host=host, credentials=pika.PlainCredentials("guest", "guest")))


def name(prefix):
    return f"diff.stream.{prefix}.{uuid.uuid4().hex[:8]}"


def refused(fn):
    try:
        r = fn()
        return ["ok", r] if r is not None else "ok"
    except ChannelClosedByBroker as e:
        return ["channel", e.reply_code, e.reply_text]
    except ConnectionClosedByBroker as e:
        return ["connection", e.reply_code, e.reply_text]


def norm(text, q):
    return text.replace(q, "<q>") if isinstance(text, str) else text


def declare_stream(ch, q, **args):
    a = {"x-queue-type": "stream"}
    a.update(args)
    return ch.queue_declare(q, durable=True, arguments=a)


def publish(ch, q, n, start=0, headers=None):
    for i in range(start, start + n):
        ch.basic_publish("", q, f"m{i}".encode(), pika.BasicProperties(delivery_mode=2, headers=headers))


def consume(conn, q, n, offset=None, prefetch=10, ack=True, extra=None, timeout=3):
    """Consumes up to n messages and returns [body, x-stream-offset, redelivered]."""
    ch = conn.channel()
    ch.basic_qos(prefetch_count=prefetch)
    args = {}
    if offset is not None:
        args["x-stream-offset"] = offset
    if extra:
        args.update(extra)
    got = []
    end = time.time() + timeout
    for method, props, body in ch.consume(q, arguments=args, inactivity_timeout=0.5):
        if method is None:
            if time.time() > end or len(got) >= n:
                break
            continue
        got.append([body.decode(), (props.headers or {}).get("x-stream-offset"), method.redelivered])
        if ack:
            ch.basic_ack(method.delivery_tag)
        if len(got) >= n:
            break
    ch.cancel()
    ch.close()
    return got


def attempt(host, fn, q):
    """Runs fn(channel) on a fresh connection; returns 'ok' or the error,
    with the queue name normalized."""
    c = connect(host)
    try:
        r = refused(lambda: fn(c.channel()))
    finally:
        if c.is_open:
            c.close()
    if isinstance(r, list) and len(r) == 3:
        r = [r[0], r[1], norm(r[2], q)]
    return r


def scenario_declare(host):
    out = {}
    q = name("decl")
    for label, kw in [
        ("ok", dict(durable=True)),
        ("redeclare", dict(durable=True)),
        ("redeclare_classic", None),
        ("exclusive", dict(durable=True, exclusive=True)),
        ("auto_delete", dict(durable=True, auto_delete=True)),
    ]:
        qq = q if label.startswith(("ok", "redeclare")) else name(label)
        if kw is None:
            out[label] = attempt(host, lambda ch: ch.queue_declare(qq, durable=True) and None, qq)
        else:
            out[label] = attempt(host, lambda ch: ch.queue_declare(qq, arguments={"x-queue-type": "stream"}, **kw).method.message_count, qq)
    for label, args in [
        ("max_age", {"x-max-age": "1D"}),
        ("max_age_bad", {"x-max-age": "1X"}),
        ("max_age_int", {"x-max-age": 10}),
        ("max_length_bytes", {"x-max-length-bytes": 1000000}),
        ("segment_size", {"x-stream-max-segment-size-bytes": 500000}),
        ("message_ttl", {"x-message-ttl": 1000}),
        ("max_length", {"x-max-length": 10}),
        ("dlx", {"x-dead-letter-exchange": "x"}),
        ("overflow", {"x-overflow": "reject-publish"}),
        ("expires", {"x-expires": 10000}),
        ("max_priority", {"x-max-priority": 5}),
        ("single_active", {"x-single-active-consumer": True}),
        ("initial_cluster", {"x-initial-cluster-size": 1}),
        ("filter_size", {"x-stream-filter-size-bytes": 32}),
        ("filter_size_bad", {"x-stream-filter-size-bytes": 300}),
        ("leader_locator", {"x-queue-leader-locator": "balanced"}),
    ]:
        qq = name(label)
        out[label] = attempt(host, lambda ch: declare_stream(ch, qq, **args) and None, qq)
        attempt(host, lambda ch: ch.queue_delete(qq) and None, qq)
    attempt(host, lambda ch: ch.queue_delete(q) and None, q)
    return out


def scenario_unsupported(host):
    q = name("unsup")
    c = connect(host)
    ch = c.channel()
    declare_stream(ch, q)
    publish(ch, q, 3)
    c.close()
    out = {
        "get": attempt(host, lambda ch: ch.basic_get(q) and None, q),
        "purge": attempt(host, lambda ch: ch.queue_purge(q) and None, q),
        "consume_no_prefetch": attempt(host, lambda ch: ch.basic_consume(q, lambda *a: None) and None, q),
    }

    def with_qos(fn, global_qos=False):
        def run(ch):
            ch.basic_qos(prefetch_count=5, global_qos=global_qos)
            return fn(ch)
        return run
    out["consume_no_ack"] = attempt(host, with_qos(lambda ch: ch.basic_consume(q, lambda *a: None, auto_ack=True) and None), q)
    out["consume_exclusive"] = attempt(host, with_qos(lambda ch: ch.basic_consume(q, lambda *a: None, exclusive=True) and None), q)
    out["consume_global_qos"] = attempt(host, with_qos(lambda ch: ch.basic_consume(q, lambda *a: None) and None, True), q)
    for label, off in [("offset_bad_string", "nope"), ("offset_negative", -1)]:  # a bool crashes RabbitMQ
        out[label] = attempt(host, with_qos(lambda ch: ch.basic_consume(q, lambda *a: None, arguments={"x-stream-offset": off}) and None), q)
    out["consume_sac"] = attempt(host, with_qos(lambda ch: ch.basic_consume(q, lambda *a: None, arguments={"x-priority": 3}) and None), q)
    out["delete"] = attempt(host, lambda ch: ch.queue_delete(q).method.message_count, q)
    return out


def scenario_offsets(host):
    c = connect(host)
    ch = c.channel()
    q = name("off")
    declare_stream(ch, q)
    publish(ch, q, 5)
    time.sleep(0.5)
    out = {}
    for label, off in [("default", None), ("first", "first"), ("next", "next"),
                       ("number_2", 2), ("number_big", 100), ("long", 3)]:
        out[label] = consume(c, q, 5, off, timeout=1.5)
    # "last" starts at the last chunk: a message published alone after a
    # pause is a chunk of its own.
    time.sleep(0.5)
    publish(ch, q, 1, start=100)
    time.sleep(0.5)
    out["last"] = consume(c, q, 5, "last", timeout=1.5)
    # next: only new messages.
    ch2 = c.channel()
    ch2.basic_qos(prefetch_count=10)
    got = []
    ch2.basic_consume(q, lambda chn, m, p, b: (got.append([b.decode(), p.headers.get("x-stream-offset")]), chn.basic_ack(m.delivery_tag)),
                      arguments={"x-stream-offset": "next"})
    c.process_data_events(0.5)
    publish(ch, q, 2, start=200)
    end = time.time() + 2
    while len(got) < 2 and time.time() < end:
        c.process_data_events(0.1)
    out["next_live"] = got
    ch2.close()
    ch = c.channel()
    ch.queue_delete(q)
    c.close()
    return out


def scenario_timestamp_offsets(host):
    c = connect(host)
    ch = c.channel()
    q = name("ts")
    declare_stream(ch, q)
    publish(ch, q, 3)
    time.sleep(2.2)
    mid = datetime.datetime.now(datetime.timezone.utc)
    time.sleep(1.2)
    publish(ch, q, 3, start=3)
    time.sleep(0.5)
    out = {
        "timestamp_mid": [b for b, _, _ in consume(c, q, 6, mid, timeout=1.5)],
        "timestamp_old": [b for b, _, _ in consume(c, q, 6, datetime.datetime(2000, 1, 1), timeout=1.5)],
        "interval_1h": [b for b, _, _ in consume(c, q, 6, "1h", timeout=1.5)],
    }
    ch = c.channel()
    ch.queue_delete(q)
    c.close()
    return out


def scenario_credit_and_ack(host):
    """Without acks a consumer gets prefetch messages only; nack and reject
    do not redeliver."""
    c = connect(host)
    ch = c.channel()
    q = name("credit")
    declare_stream(ch, q)
    publish(ch, q, 10)
    time.sleep(0.5)
    out = {"no_ack_prefetch_3": consume(c, q, 10, "first", prefetch=3, ack=False, timeout=1.5)}
    ch = c.channel()
    ch.basic_qos(prefetch_count=2)
    seen = []

    def cb(chn, m, p, b):
        seen.append([b.decode(), m.redelivered])
        if len(seen) == 1:
            chn.basic_nack(m.delivery_tag, requeue=True)
        elif len(seen) == 2:
            chn.basic_reject(m.delivery_tag, requeue=True)
        else:
            chn.basic_ack(m.delivery_tag)
    ch.basic_consume(q, cb, arguments={"x-stream-offset": "first"})
    end = time.time() + 2
    while len(seen) < 10 and time.time() < end:
        c.process_data_events(0.1)
    out["nack_reject"] = seen
    ch.close()
    ch = c.channel()
    ch.queue_delete(q)
    c.close()
    return out


def scenario_properties(host):
    c = connect(host)
    ch = c.channel()
    q = name("props")
    declare_stream(ch, q)
    ch.basic_publish("", q, b"x", pika.BasicProperties(content_type="text/plain", headers={"h": "v", "n": 5},
                                                         correlation_id="c", message_id="m", delivery_mode=2, priority=3, expiration="60000", timestamp=1700000000))
    time.sleep(0.3)
    ch = c.channel()
    ch.basic_qos(prefetch_count=1)
    out = None
    for m, p, b in ch.consume(q, arguments={"x-stream-offset": "first"}, inactivity_timeout=2):
        if m is None:
            break
        out = {"body": b, "content_type": p.content_type, "headers": p.headers, "correlation_id": p.correlation_id,
               "message_id": p.message_id, "delivery_mode": p.delivery_mode, "priority": p.priority,
               "expiration": p.expiration, "timestamp": p.timestamp, "exchange": m.exchange,
               "routing_key": norm(m.routing_key, q), "redelivered": m.redelivered, "consumer_tag_prefix": m.consumer_tag[:4]}
        ch.basic_ack(m.delivery_tag)
        break
    ch.cancel()
    ch = c.channel()
    ch.queue_delete(q)
    c.close()
    return out


def scenario_filtering(host):
    """Filtering is per chunk: confirmed publishes are one chunk each, so the
    filter is exact; a burst may share chunks, so only the matches are sure."""
    c = connect(host)
    ch = c.channel()
    ch.confirm_delivery()
    q = name("filter")
    declare_stream(ch, q)
    colors = ["red", "blue", "red", None, "green"]

    def put(color):
        h = {"x-stream-filter-value": color} if color else {}
        ch.basic_publish("", q, (color or "none").encode(), pika.BasicProperties(headers=h))

    for color in colors:
        put(color)  # waits for the confirm: one chunk per message
    time.sleep(0.5)
    out = {
        "red": [b for b, _, _ in consume(c, q, 5, "first", extra={"x-stream-filter": "red"}, timeout=1.5)],
        "red_blue": [b for b, _, _ in consume(c, q, 5, "first", extra={"x-stream-filter": ["red", "blue"]}, timeout=1.5)],
        "red_unfiltered": [b for b, _, _ in consume(c, q, 5, "first", extra={"x-stream-filter": "red", "x-stream-match-unfiltered": True}, timeout=1.5)],
    }
    ch = c.channel()
    ch.queue_delete(q)
    q2 = name("filterburst")
    declare_stream(ch, q2)
    for color in colors * 4:
        h = {"x-stream-filter-value": color} if color else {}
        ch.basic_publish("", q2, (color or "none").encode(), pika.BasicProperties(headers=h))
    time.sleep(0.5)
    got = [b for b, _, _ in consume(c, q2, 20, "first", prefetch=20, extra={"x-stream-filter": "red"}, timeout=1.5)]
    out["burst_all_red"] = got.count("red") == 8
    ch = c.channel()
    ch.queue_delete(q2)
    c.close()
    return out


def scenario_retention(host):
    """max-length-bytes discards whole segments from the start.

    How many messages survive depends on how the broker groups them into
    chunks and when it applies retention, and RabbitMQ's count varies from
    run to run (3 to 36 in twelve runs), so a result outside the expected
    range is retried before it is reported.
    """
    out = {}
    for _ in range(3):
        c = connect(host)
        ch = c.channel()
        q = name("ret")
        declare_stream(ch, q, **{"x-max-length-bytes": 20000, "x-stream-max-segment-size-bytes": 5000})
        for i in range(100):
            ch.basic_publish("", q, b"x" * 500)
        time.sleep(1)
        got = consume(c, q, 100, "first", prefetch=100, timeout=1.5)
        ch = c.channel()
        offs = [o for _, o, _ in got]
        out = {"first_offset_positive": bool(got) and got[0][1] > 0,
               "increasing": offs == sorted(offs),
               "kept_between": bool(got) and 15 <= len(got) <= 45}
        ch.queue_delete(q)
        c.close()
        if all(out.values()):
            break
    return out


def scenario_management(host):
    import base64
    import urllib.request
    c = connect(host)
    ch = c.channel()
    q = name("mgmt")
    declare_stream(ch, q, **{"x-max-age": "1h"})
    publish(ch, q, 4)
    # RabbitMQ reports the counts once its metrics are collected (5 to 10 s).
    end = time.time() + 25
    while True:
        time.sleep(1)
        r = urllib.request.Request(f"http://{host}:15672/api/queues/%2F/{q}")
        r.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
        with urllib.request.urlopen(r) as res:
            info = json.load(res)
        if info.get("messages") is not None or time.time() > end:
            break
    ch.queue_delete(q)
    c.close()
    out = {k: info.get(k) for k in ("type", "durable", "auto_delete", "exclusive", "arguments", "messages",
                                    "messages_ready", "messages_unacknowledged")}
    out["consumers"] = info.get("consumers") or 0  # RabbitMQ may not have the metric yet
    return out


def scenario_stomp(host):
    """STOMP subscriptions to a stream: prefetch, ack mode and offset headers."""
    import socket
    c = connect(host)
    ch = c.channel()
    ch.confirm_delivery()
    q = name("stomp")
    declare_stream(ch, q)
    for i in range(5):
        ch.basic_publish("", q, f"m{i}".encode(), pika.BasicProperties(headers={"x-stream-filter-value": "red" if i % 2 else "blue"}))

    def sub(headers):
        sock = socket.create_connection((host, 61613))
        sock.sendall(b"CONNECT\naccept-version:1.2\nhost:/\nlogin:guest\npasscode:guest\n\n\0")
        time.sleep(0.3)
        sock.recv(4096)
        hs = "".join(f"{k}:{v}\n" for k, v in headers.items())
        sock.sendall(f"SUBSCRIBE\nid:1\ndestination:/amq/queue/{q}\n{hs}\n\0".encode())
        sock.settimeout(1.5)
        buf = b""
        try:
            while True:
                d = sock.recv(65536)
                if not d:
                    break
                buf += d
        except socket.timeout:
            pass
        sock.close()
        out = []
        for f in buf.split(b"\0"):
            f = f.lstrip(b"\r\n")
            if not f:
                continue
            head, _, body = f.partition(b"\n\n")
            lines = head.decode().split("\n")
            h = dict(l.split(":", 1) for l in lines[1:] if ":" in l)
            if lines[0] == "MESSAGE":
                out.append([body.decode(), h.get("x-stream-offset")])
            else:
                out.append([lines[0], h.get("message"), body.decode().replace(q, "<q>")])
        return out

    client = {"ack": "client", "prefetch-count": "10"}
    out = {
        "auto_no_prefetch": sub({}),
        "client_no_prefetch": sub({"ack": "client"}),
        "auto_prefetch": sub({"prefetch-count": "10"}),
        "default": sub(client),
        "first": sub({**client, "x-stream-offset": "first"}),
        "prefetch_2": sub({**client, "prefetch-count": "2", "x-stream-offset": "first"}),
        "last": sub({**client, "x-stream-offset": "last"}),
        "offset_3": sub({**client, "x-stream-offset": "offset=3"}),
        "plain_3": sub({**client, "x-stream-offset": "3"}),
        "timestamp": sub({**client, "x-stream-offset": "timestamp=%d" % (time.time() - 3600)}),
        "interval": sub({**client, "x-stream-offset": "1h"}),
        "bad": sub({**client, "x-stream-offset": "nope"}),
        "filter": sub({**client, "x-stream-offset": "first", "x-stream-filter": "red"}),
        "filter_list": sub({**client, "x-stream-offset": "first", "x-stream-filter": "red,blue"}),
        "priority": sub({**client, "x-priority": "3"}),
    }
    ch = c.channel()
    ch.queue_delete(q)
    c.close()
    return out


SCENARIOS = [v for k, v in sorted(globals().items()) if k.startswith("scenario_")]
if len(sys.argv) > 1:
    SCENARIOS = [s for s in SCENARIOS if any(a in s.__name__ for a in sys.argv[1:])]

hosts = [h for h in (os.environ.get("BROKER_A"), os.environ.get("BROKER_B")) if h]
failures = []
for scenario in SCENARIOS:
    results = []
    for host in hosts:
        try:
            results.append(scenario(host))
        except Exception as e:  # report, keep going
            results.append(f"exception {type(e).__name__}: {e}")
    if len(hosts) == 1:
        print(f"{scenario.__name__}: {json.dumps(results[0], indent=1, default=str)}", flush=True)
        continue
    status = "ok" if results[0] == results[1] else "MISMATCH"
    print(f"{status:8} {scenario.__name__}: A={results[0]!r}\n         B={results[1]!r}", flush=True)
    if results[0] != results[1]:
        failures.append(scenario.__name__)

if len(hosts) == 2:
    if failures:
        raise SystemExit(f"streams differential mismatches: {', '.join(failures)}")
    print(f"streams-diff: ok ({len(SCENARIOS)} scenarios)")
