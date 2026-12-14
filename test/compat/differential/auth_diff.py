"""Authentication backend differential scenarios: BunnyMQ versus RabbitMQ 4.3
with auth_backends = [http, internal]. Both brokers use the same HTTP
authentication service (auth/authserver.py); the test compares what clients
observe and the requests each broker sent to the service."""

import base64
import json
import os
import re
import socket
import sys
import time
import urllib.error
import urllib.request

import pika
from pika.exceptions import (AMQPConnectionError, ChannelClosedByBroker,
                             ConnectionClosedByBroker, ProbableAccessDeniedError,
                             ProbableAuthenticationError)

AUTH = os.environ.get("AUTHSERVER", "authserver")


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


def auth_log(clear=False):
    method = "DELETE" if clear else "GET"
    with urllib.request.urlopen(urllib.request.Request(f"http://{AUTH}:8000/log", method=method), timeout=5) as r:
        raw = r.read()
    return json.loads(raw) if raw else None


def requests_seen():
    out = []
    for e in auth_log():
        p = dict(e["params"])
        if "ip" in p:
            p["ip"] = "<ip>" if re.match(r"^[\d.:a-f]+$", p["ip"]) else p["ip"]
        out.append({"method": e["method"], "path": e["path"], "keys": e["keys"], "params": p,
                    "content_type": e["content_type"]})
    return out


def connect(host, user, password, vhost="/"):
    return pika.BlockingConnection(pika.ConnectionParameters(
        host=host, virtual_host=vhost, credentials=pika.PlainCredentials(user, password),
        connection_attempts=1, retry_delay=0, blocked_connection_timeout=5))


def outcome(fn):
    try:
        r = fn()
        return "ok" if r is None else r
    except ChannelClosedByBroker as e:
        return ["channel", e.reply_code, e.reply_text]
    except ConnectionClosedByBroker as e:
        return ["connection", e.reply_code, e.reply_text]
    except ProbableAuthenticationError as e:
        return ["auth", str(e)]
    except ProbableAccessDeniedError as e:
        return ["access", str(e)]
    except AMQPConnectionError as e:
        return ["conn-error", type(e).__name__, str(e)]


def login(host, user, password, vhost="/"):
    def f():
        connect(host, user, password, vhost).close()
    return outcome(f)


def setup(host):
    for vh in ("denied", "other"):
        api(host, "PUT", f"/api/vhosts/{vh}", {})
        api(host, "PUT", f"/api/permissions/{vh}/guest", {"configure": ".*", "write": ".*", "read": ".*"})
    for q in ("q1", "forbidden-q", "error-q", "readonly-q"):
        api(host, "DELETE", f"/api/queues/%2F/{q}")
    auth_log(clear=True)


# ---- scenarios -------------------------------------------------------------

def scenario_login(host):
    out = {}
    for user, pw in [("alice", "alice"), ("bob", "bob"), ("carol", "carol"), ("alice", "wrong"),
                     ("broken", "x"), ("garbage", "x"), ("guest", "guest"), ("nobody", "x")]:
        auth_log(clear=True)
        out[f"{user}/{pw}"] = {"result": login(host, user, pw), "requests": requests_seen()}
    return out


def scenario_vhosts(host):
    out = {}
    for vh in ("/", "denied", "other", "missing"):
        auth_log(clear=True)
        out[vh] = {"result": login(host, "alice", "alice", vh), "requests": requests_seen()}
    return out


def scenario_resources(host):
    out = {}
    c = connect(host, "alice", "alice")
    steps = [
        ("declare", lambda ch: ch.queue_declare("q1", durable=True)),
        ("declare_forbidden", lambda ch: ch.queue_declare("forbidden-q", durable=True)),
        ("declare_error", lambda ch: ch.queue_declare("error-q", durable=True)),
        ("bind", lambda ch: ch.queue_bind("q1", "amq.direct", "k")),
        ("publish", lambda ch: ch.basic_publish("amq.direct", "k", b"x")),
        ("get", lambda ch: ch.basic_get("q1", auto_ack=True) and None),
        ("purge", lambda ch: ch.queue_purge("q1") and None),
        ("delete", lambda ch: ch.queue_delete("q1") and None),
    ]
    for name, fn in steps:
        auth_log(clear=True)
        if not c.is_open:
            c = connect(host, "alice", "alice")
        ch = c.channel()
        res = outcome(lambda: (fn(ch), ch.queue_declare("q1", passive=True) if name != "delete" else None) and None)
        time.sleep(0.2)
        out[name] = {"result": res, "requests": requests_seen()}
    if c.is_open:
        c.close()
    # bob may not configure readonly-*, a per-user rule.
    auth_log(clear=True)
    out["bob_configure"] = {"result": login_and(host, "bob", lambda ch: ch.queue_declare("readonly-q", durable=True)),
                            "requests": requests_seen()}
    return out


def login_and(host, user, fn):
    def f():
        c = connect(host, user, user)
        try:
            fn(c.channel())
        finally:
            if c.is_open:
                c.close()
    return outcome(f)


def scenario_topic(host):
    out = {}
    for rk in ("ok.1", "no.1"):
        auth_log(clear=True)

        def f():
            c = connect(host, "alice", "alice")
            ch = c.channel()
            ch.confirm_delivery()
            ch.basic_publish("amq.topic", rk, b"x")
            c.close()
        out[rk] = {"result": outcome(f), "requests": requests_seen()}
    return out


def scenario_management(host):
    out = {}
    for user in ("alice", "bob", "carol"):
        auth_log(clear=True)
        status, body = api(host, "GET", "/api/whoami", user=user, password=user)
        out[user] = {"whoami": [status, body], "requests": requests_seen()}
    auth_log(clear=True)
    # One vhost check per vhost, in no particular order.
    out["alice_queues"] = {"status": api(host, "GET", "/api/queues", user="alice", password="alice")[0],
                           "requests": sorted(requests_seen(), key=lambda r: json.dumps(r, sort_keys=True))}
    return out


def stomp_frame(cmd, headers, body=""):
    lines = [cmd] + [f"{k}:{v}" for k, v in headers.items()]
    return ("\n".join(lines) + "\n\n" + body + "\x00").encode()


def stomp_read(s):
    buf = b""
    s.settimeout(5)
    while b"\x00" not in buf:
        chunk = s.recv(4096)
        if not chunk:
            break
        buf += chunk
    head = buf.split(b"\x00")[0].decode(errors="replace")
    cmd, _, rest = head.partition("\n")
    headers = dict(l.split(":", 1) for l in rest.split("\n\n")[0].split("\n") if ":" in l)
    headers.pop("session", None)
    headers.pop("server", None)
    return cmd, headers


def scenario_channel_cache(host):
    """RabbitMQ caches successful checks per channel and checks passive
    declares too; refusals name the exchange or queue."""
    api(host, "PUT", "/api/queues/%2F/forbidden-q", {"durable": True})
    out = {}
    steps = [
        ("repeat", lambda ch: [ch.queue_declare("q1", durable=True) for _ in range(3)] and None),
        ("passive_after_configure", lambda ch: (ch.queue_declare("q1", durable=True), ch.queue_declare("q1", passive=True)) and None),
        ("passive_fresh", lambda ch: ch.queue_declare("q1", passive=True) and None),
        ("passive_forbidden", lambda ch: ch.queue_declare("forbidden-q", passive=True) and None),
        ("passive_missing", lambda ch: ch.queue_declare("missing-q", passive=True) and None),
        ("publish_forbidden", lambda ch: (ch.confirm_delivery(), ch.basic_publish("forbidden-x", "k", b"x")) and None),
        ("publish_default", lambda ch: (ch.confirm_delivery(), ch.basic_publish("", "q1", b"x")) and None),
        ("consume_forbidden", lambda ch: ch.basic_consume("forbidden-q", lambda *a: None) and None),
        ("exchange_passive", lambda ch: ch.exchange_declare("amq.direct", passive=True) and None),
        ("exchange_passive_forbidden", lambda ch: ch.exchange_declare("forbidden-x", passive=True) and None),
        ("exchange_declare", lambda ch: ch.exchange_declare("forbidden-x", "direct") and None),
        ("exchange_bind", lambda ch: ch.exchange_bind("forbidden-x", "amq.direct", "k") and None),
    ]
    for name, fn in steps:
        c = connect(host, "alice", "alice")
        ch = c.channel()
        auth_log(clear=True)
        res = outcome(lambda: fn(ch))
        time.sleep(0.2)
        out[name] = {"result": res, "requests": requests_seen()}
        if c.is_open:
            c.close()
    api(host, "DELETE", "/api/queues/%2F/forbidden-q")
    return out


def mqtt_connect(host, user, password, client_id="auth-diff"):
    def s(v):
        b = v.encode()
        return len(b).to_bytes(2, "big") + b
    var = s("MQTT") + bytes([4, 0xC2]) + (30).to_bytes(2, "big")
    payload = s(client_id) + s(user) + s(password)
    body = var + payload
    sock = socket.create_connection((host, 1883), timeout=5)
    sock.sendall(bytes([0x10, len(body)]) + body)
    try:
        ack = sock.recv(4)
    except OSError as e:
        ack = repr(e).encode()
    sock.close()
    return list(ack)


def scenario_mqtt(host):
    out = {}
    for user in ("alice", "nobody"):
        auth_log(clear=True)
        out[user] = {"connack": mqtt_connect(host, user, user), "requests": requests_seen()}
        time.sleep(0.2)
    return out


def scenario_stomp(host):
    out = {}
    for user in ("alice", "nobody"):
        auth_log(clear=True)
        s = socket.create_connection((host, 61613), timeout=5)
        s.sendall(stomp_frame("CONNECT", {"accept-version": "1.2", "host": "/", "login": user, "passcode": user}))
        out[user] = {"frame": stomp_read(s), "requests": requests_seen()}
        s.close()
    return out


SCENARIOS = [v for k, v in sorted(globals().items()) if k.startswith("scenario_")]
if len(sys.argv) > 1:
    SCENARIOS = [s for s in SCENARIOS if any(a in s.__name__ for a in sys.argv[1:])]

hosts = [h for h in (os.environ.get("BROKER_A"), os.environ.get("BROKER_B")) if h]
failures = []
for scenario in SCENARIOS:
    results = []
    for host in hosts:
        setup(host)
        try:
            results.append(scenario(host))
        except Exception as e:  # report, keep going
            results.append(f"exception {type(e).__name__}: {e}")
    if len(hosts) == 1:
        print(f"{scenario.__name__}: {json.dumps(results[0], indent=1)}", flush=True)
        continue
    status = "ok" if results[0] == results[1] else "MISMATCH"
    print(f"{status:8} {scenario.__name__}: A={json.dumps(results[0])}\n         B={json.dumps(results[1])}", flush=True)
    if results[0] != results[1]:
        failures.append(scenario.__name__)

if len(hosts) == 2:
    if failures:
        raise SystemExit(f"auth differential mismatches: {', '.join(failures)}")
    print(f"auth-diff: ok ({len(SCENARIOS)} scenarios)")
