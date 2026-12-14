"""LDAP backend differential scenarios: BunnyMQ versus RabbitMQ 4.3 with
auth_backends = [ldap, internal] against the same OpenLDAP directory
(ldap/bootstrap.ldif), with tag, vhost, resource and topic queries."""

import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request

import pika
from pika.exceptions import (AMQPConnectionError, ChannelClosedByBroker,
                             ConnectionClosedByBroker, ProbableAccessDeniedError,
                             ProbableAuthenticationError)


def api(host, path, user="guest", password="guest", method="GET", body=None):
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
        return ["conn-error", type(e).__name__]


def setup(host):
    for vh in ("dev", "other"):
        api(host, f"/api/vhosts/{vh}", method="PUT", body={})
    for q in ("alice-q", "bob-q", "secret", "q1"):
        api(host, f"/api/queues/%2F/{q}", method="DELETE")
    api(host, "/api/queues/%2F/secret", method="PUT", body={"durable": True})
    api(host, "/api/queues/%2F/q1", method="PUT", body={"durable": True})


def as_user(host, user, fn):
    def run():
        c = connect(host, user, user)
        try:
            fn(c.channel())
        finally:
            if c.is_open:
                c.close()
    return outcome(run)


def scenario_login(host):
    out = {}
    for user, pw in [("alice", "alice"), ("alice", "wrong"), ("bob", "bob"), ("carol", "carol"),
                     ("nobody", "x"), ("guest", "guest"), ("a,b", "x"), ("DOMAIN\\alice", "alice")]:
        out[f"{user}/{pw}"] = {"amqp": outcome(lambda: connect(host, user, pw).close()),
                               "whoami": api(host, "/api/whoami", user, pw)}
    return out


def scenario_vhosts(host):
    return {vh: outcome(lambda: connect(host, "bob", "bob", vh).close()) for vh in ("/", "dev", "other", "missing")}


def scenario_resources(host):
    steps = {
        "alice_configure": ("alice", lambda ch: ch.queue_declare("alice-q", durable=True)),
        "bob_configure": ("bob", lambda ch: ch.queue_declare("bob-q", durable=True)),
        "bob_passive": ("bob", lambda ch: ch.queue_declare("q1", passive=True)),
        "bob_passive_secret": ("bob", lambda ch: ch.queue_declare("secret", passive=True)),
        "bob_get_secret": ("bob", lambda ch: ch.basic_get("secret")),
        "bob_get": ("bob", lambda ch: ch.basic_get("q1")),
        "bob_publish_own": ("bob", lambda ch: (ch.confirm_delivery(), ch.basic_publish("", "bob-q", b"x"))),
        "bob_bind": ("bob", lambda ch: ch.queue_bind("q1", "amq.direct", "k")),
        "carol_publish_default": ("carol", lambda ch: (ch.confirm_delivery(), ch.basic_publish("", "q1", b"x"))),
    }
    return {name: as_user(host, user, lambda ch, fn=fn: fn(ch) and None) for name, (user, fn) in steps.items()}


def scenario_topic(host):
    out = {}
    for rk in ("bob.allowed", "bob.other"):
        out[rk] = as_user(host, "bob", lambda ch, rk=rk: (ch.confirm_delivery(),
                                                         ch.basic_publish("amq.topic", rk, b"x")) and None)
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
        raise SystemExit(f"ldap differential mismatches: {', '.join(failures)}")
    print(f"ldap-diff: ok ({len(SCENARIOS)} scenarios)")
