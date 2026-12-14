"""STOMP differential: the same frames against RabbitMQ and BunnyMQ.

Raw frames are used so that headers, errors and conversions to and from
AMQP 0-9-1 are compared exactly; stomp.py checks a regular client works.
"""
import datetime
import decimal
import os
import re
import base64
import json
import urllib.request
import urllib.error
import socket
import sys
import time
import uuid

import pika
import stomp


def name(prefix):
    return f"diff.{prefix}.{uuid.uuid4().hex[:8]}"


def norm(v):
    if isinstance(v, str):
        return re.sub(r"diff\.[a-z]+\.[0-9a-f]{8}", "<q>", v)
    if isinstance(v, list):
        return [norm(x) for x in v]
    if isinstance(v, dict):
        return {k: norm(x) for k, x in sorted(v.items())}
    return v


def read_frames(sock, wait=1.5):
    """Reads frames until the socket is quiet: [command, sorted headers, body]."""
    sock.settimeout(wait)
    buf = b""
    try:
        while True:
            d = sock.recv(65536)
            if not d:
                break
            buf += d
    except socket.timeout:
        pass
    out = []
    for f in buf.split(b"\0"):
        f = f.lstrip(b"\r\n")
        if not f:
            continue
        head, _, body = f.partition(b"\n\n")
        lines = head.decode().split("\n")
        headers = sorted(h for h in lines[1:] if not h.startswith(("message-id:", "ack:", "subscription:", "server:", "session:")))
        out.append([lines[0], headers, body.decode(errors="replace")])
    return out


def stomp_conn(host):
    s = socket.create_connection((host, 61613))
    s.sendall(b"CONNECT\naccept-version:1.2\nhost:/\nlogin:guest\npasscode:guest\n\n\0")
    read_frames(s, 0.5)
    return s


def frame(command, headers, body=""):
    hs = "".join(f"{k}:{v}\n" for k, v in headers)
    return f"{command}\n{hs}\n{body}\0".encode()


def amqp(host):
    c = pika.BlockingConnection(pika.ConnectionParameters(host))
    ch = c.channel()
    ch.confirm_delivery()
    return c, ch


def scenario_client(host):
    """A stomp.py client sends to and receives from a queue."""
    frames = []

    class Listener(stomp.ConnectionListener):
        def on_message(self, f):
            frames.append({"destination": f.headers.get("destination"), "body": f.body})

    q = name("client")
    conn = stomp.Connection([(host, 61613)], heartbeats=(0, 0))
    conn.set_listener("diff", Listener())
    conn.connect("guest", "guest", wait=True)
    conn.subscribe(destination="/queue/" + q, id="1", ack="auto")
    time.sleep(0.2)
    conn.send("/queue/" + q, "hello stomp diff")
    deadline = time.time() + 10
    while time.time() < deadline and not frames:
        time.sleep(0.05)
    conn.disconnect()
    c, ch = amqp(host)
    ch.queue_delete(q)
    c.close()
    return norm(frames)


def scenario_message_headers(host):
    """AMQP 0-9-1 properties and headers as MESSAGE headers."""
    q = name("hdr")
    c, ch = amqp(host)
    ch.queue_declare(q, durable=True)
    ch.basic_publish("", q, b"full", pika.BasicProperties(
        content_type="text/plain", content_encoding="gzip", delivery_mode=2, priority=4,
        correlation_id="cid", reply_to="rq", expiration="60000", message_id="mid",
        timestamp=1700000000, type="t", user_id="guest", app_id="app",
        headers={"s": "str", "i": 7, "neg": -3, "b": True, "l": [1, 2], "t": {"a": 1},
                 "big": 2**40, "dt": datetime.datetime(2020, 1, 1), "bin": b"\x01x",
                 "dec": decimal.Decimal("1.5"), "x-custom": "xc", "colon:key": "v:1", "nl": "a\nb"}))
    ch.basic_publish("", q, b"empty", pika.BasicProperties())
    ch.basic_publish("", q, b"transient", pika.BasicProperties(delivery_mode=1, reply_to="/queue/x"))
    s = stomp_conn(host)
    s.sendall(frame("SUBSCRIBE", [("id", "1"), ("destination", "/amq/queue/" + q), ("ack", "client")]))
    out = read_frames(s)
    s.close()
    ch.queue_delete(q)
    c.close()
    return norm(out)


def scenario_send_conversion(host):
    """SEND headers as AMQP 0-9-1 properties and headers."""
    q = name("send")
    c, ch = amqp(host)
    ch.queue_declare(q, durable=True)
    sends = [
        [("custom", "hello"), ("x-other", "v"), ("persistent", "true"), ("priority", "2"),
         ("correlation-id", "c2"), ("reply-to", "/queue/r"), ("expiration", "50000"),
         ("amqp-message-id", "m2"), ("content-type", "application/json"), ("content-encoding", "gzip"),
         ("timestamp", "1700000001"), ("type", "tt"), ("app-id", "a2"), ("user-id", "guest"),
         ("receipt", "r1"), ("redelivered", "true"), ("subscription", "ss"), ("ack", "aa"),
         ("esc\\ckey", "a\\nb"), ("dup", "one"), ("dup", "two")],
        [("persistent", "false")],
        [("persistent", "yes")],
        [("custom", "")],
    ]
    out = {"replies": []}
    for headers in sends:
        s = stomp_conn(host)
        s.sendall(frame("SEND", [("destination", "/amq/queue/" + q)] + headers, "b"))
        out["replies"].append([f[0] for f in read_frames(s, 0.8)])
        s.close()
    time.sleep(0.3)
    got = []
    for _ in sends:
        m, p, _ = ch.basic_get(q, auto_ack=True)
        if m is None:
            got.append(None)
            continue
        got.append({k: v for k, v in sorted(vars(p).items()) if v is not None})
    out["messages"] = got
    ch.queue_delete(q)
    c.close()
    return norm(out)


def scenario_send_errors(host):
    """SEND frames RabbitMQ refuses, each on its own connection."""
    q = name("err")
    c, ch = amqp(host)
    ch.queue_declare(q, durable=True)
    out = {}
    for label, headers in [
        ("message_id", [("message-id", "m")]),
        ("priority", [("priority", "x")]),
        ("timestamp", [("timestamp", "abc")]),
        ("expiration", [("expiration", "abc")]),
        ("expiration_negative", [("expiration", "-1")]),
        ("user_id", [("user-id", "bob")]),
    ]:
        s = stomp_conn(host)
        s.sendall(frame("SEND", [("destination", "/amq/queue/" + q)] + headers, "b"))
        out[label] = read_frames(s, 0.8)
        s.close()
    out["published"] = ch.queue_declare(q, durable=True, passive=True).method.message_count
    ch.queue_delete(q)
    c.close()
    return norm(out)


def scenario_destinations(host):
    """The destination of a MESSAGE comes from its exchange and routing key."""
    q = name("dest")
    c, ch = amqp(host)
    ch.queue_declare(q, durable=True)
    ch.exchange_declare("diff.dest.x", "direct")
    ch.queue_bind(q, "diff.dest.x", "a/b%")
    ch.queue_bind(q, "diff.dest.x", "")
    ch.queue_bind(q, "amq.topic", "t.k")
    ch.basic_publish("diff.dest.x", "a/b%", b"1")
    ch.basic_publish("diff.dest.x", "", b"2")
    ch.basic_publish("amq.topic", "t.k", b"3")
    ch.basic_publish("", q, b"4")
    s = stomp_conn(host)
    s.sendall(frame("SUBSCRIBE", [("id", "1"), ("destination", "/amq/queue/" + q), ("ack", "auto")]))
    out = [[f[2], [h for h in f[1] if h.startswith("destination:")]] for f in read_frames(s)]
    s.close()
    ch.queue_delete(q)
    ch.exchange_delete("diff.dest.x")
    c.close()
    return norm(out)


def mgmt(host, method, path, body=None):
    r = urllib.request.Request(f"http://{host}:15672/api{path}", method=method,
                               data=json.dumps(body).encode() if body is not None else None)
    r.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    r.add_header("content-type", "application/json")
    try:
        with urllib.request.urlopen(r) as res:
            data = res.read()
            return json.loads(data) if data else res.status
    except urllib.error.HTTPError as e:
        return e.code


def scenario_vhost_host_header(host):
    """The host header names the vhost; a missing or forbidden one, or an
    empty header, is refused."""
    mgmt(host, "PUT", "/vhosts/stomp-vh", {})
    mgmt(host, "PUT", "/vhosts/stomp-noperm", {})
    mgmt(host, "DELETE", "/permissions/stomp-noperm/guest")
    out = {}
    for vh in ("stomp-vh", "missing", "stomp-noperm", "", None):
        s = socket.create_connection((host, 61613))
        hdr = f"host:{vh}\n" if vh is not None else ""
        s.sendall(f"CONNECT\naccept-version:1.2\n{hdr}login:guest\npasscode:guest\n\n\0".encode())
        got = read_frames(s, 1)
        if got and got[0][0] == "CONNECTED":
            s.sendall(frame("SEND", [("destination", "/queue/vhq"), ("receipt", "r1")], "in vhost"))
            s.sendall(frame("SEND", [("destination", "/queue/vhargs"), ("x-max-length", "5"), ("x-message-ttl", " 60000"),
                                     ("x-queue-type", "classic"), ("receipt", "r2")], "args"))
            got += read_frames(s, 1)
        out[str(vh)] = got
        s.close()
    c = pika.BlockingConnection(pika.ConnectionParameters(host, virtual_host="stomp-vh"))
    try:
        m = c.channel().basic_get("vhq", auto_ack=True)
        out["received"] = m[2].decode() if m[0] else None
        c.close()
    except pika.exceptions.ChannelClosedByBroker as e:
        out["received"] = str(e)
    for q in ("vhq", "vhargs"):
        info = mgmt(host, "GET", f"/queues/stomp-vh/{q}")
        out[q] = {k: info.get(k) for k in ("durable", "auto_delete", "exclusive", "arguments", "type")} if isinstance(info, dict) else info
    mgmt(host, "DELETE", "/vhosts/stomp-vh")
    mgmt(host, "DELETE", "/vhosts/stomp-noperm")
    mgmt(host, "DELETE", "/queues/%2F/vhq")
    return out


SCENARIOS = [v for k, v in sorted(globals().items()) if k.startswith("scenario_")]
if len(sys.argv) > 1:
    SCENARIOS = [s for s in SCENARIOS if any(a in s.__name__ for a in sys.argv[1:])]

hosts = [h for h in (os.environ.get("BROKER_A"), os.environ.get("BROKER_B")) if h]
failures = []
for scenario in SCENARIOS:
    results = [scenario(h) for h in hosts]
    if len(results) == 1:
        print(f"         {scenario.__name__}: {results[0]}")
        continue
    a, b = results
    status = "ok      " if a == b else "MISMATCH"
    print(f"{status} {scenario.__name__}: A={a}")
    if a != b:
        print(f"         B={b}")
        failures.append(scenario.__name__)
if failures:
    raise SystemExit(f"stomp-diff: {len(failures)} mismatches: {failures}")
print(f"stomp-diff: ok ({len(SCENARIOS)} scenarios)")
