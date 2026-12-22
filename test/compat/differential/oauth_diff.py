"""OAuth 2 backend differential scenarios: BunnyMQ versus RabbitMQ 4.3 with
auth_backends = [oauth2, internal]. Both brokers trust the same signing
keys; the test signs tokens with them and compares what clients observe."""

import base64
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request

import jwt
import pika
from pika.exceptions import (AMQPConnectionError, ChannelClosedByBroker,
                             ConnectionClosedByBroker, ProbableAccessDeniedError,
                             ProbableAuthenticationError, StreamLostError)


def key(name):
    with open(f"/keys/{name}.key", "rb") as f:
        return f.read()


KEYS = {"rsa": key("rsa"), "rsa-other": key("rsa-other"), "ec": key("ec"), "ed": key("ed")}


def token(claims=None, kid="rsa-key", keyname="rsa", alg="RS256", exp=3600, aud="rabbitmq", **extra):
    c = {"sub": "subject-1", "user_name": "alice", "scope": []}
    if aud is not None:
        c["aud"] = aud
    if exp is not None:
        c["exp"] = int(time.time()) + exp
    c.update(claims or {})
    c.update(extra)
    headers = {"kid": kid} if kid else {}
    if not kid:
        headers = None
    return jwt.encode(c, KEYS[keyname], algorithm=alg, headers=headers)


def api(host, path, tok=None, basic=None, method="GET", body=None):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(f"http://{host}:15672{path}", data=data, method=method)
    if tok:
        r.add_header("Authorization", "Bearer " + tok)
    if basic:
        r.add_header("Authorization", "Basic " + base64.b64encode(f"{basic[0]}:{basic[1]}".encode()).decode())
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


def connect(host, tok, vhost="/", user="ignored"):
    return pika.BlockingConnection(pika.ConnectionParameters(
        host=host, virtual_host=vhost, credentials=pika.PlainCredentials(user, tok),
        connection_attempts=1, retry_delay=0, blocked_connection_timeout=5, heartbeat=0))


def normalise(v):
    """Timestamps in expiry messages differ between runs."""
    if isinstance(v, str):
        return re.sub(r"timestamp \d+ \(validated at \d+\)", "timestamp <exp> (validated at <now>)", v)
    if isinstance(v, list):
        return [normalise(x) for x in v]
    return v


def outcome(fn):
    try:
        r = fn()
        return "ok" if r is None else normalise(r)
    except ChannelClosedByBroker as e:
        return ["channel", e.reply_code, normalise(e.reply_text)]
    except ConnectionClosedByBroker as e:
        return ["connection", e.reply_code, normalise(e.reply_text)]
    except ProbableAuthenticationError as e:
        return ["auth", str(e)]
    except ProbableAccessDeniedError as e:
        return ["access", str(e)]
    except (AMQPConnectionError, StreamLostError) as e:
        return ["conn-error", type(e).__name__]


def setup(host):
    for vh in ("other", "team-a"):
        api(host, f"/api/vhosts/{vh}", basic=("guest", "guest"), method="PUT", body={})
    for q in ("q-alice", "q-bob", "roles-1", "alias-q", "readable"):
        api(host, f"/api/queues/%2F/{q}", basic=("guest", "guest"), method="DELETE")
    api(host, "/api/queues/%2F/readable", basic=("guest", "guest"), method="PUT", body={"durable": True})


# ---- scenarios -------------------------------------------------------------

LOGIN_TOKENS = {
    "valid": lambda: token(),
    "no_kid_default_key": lambda: token(kid=None),
    "ec_key": lambda: token(kid="ec-key", keyname="ec", alg="ES256"),
    "ed_key": lambda: token(kid="ed-key", keyname="ed", alg="EdDSA"),
    "wrong_key": lambda: token(keyname="rsa-other"),
    "alg_mismatch": lambda: token(kid="ec-key", keyname="rsa", alg="RS256"),
    "unknown_kid": lambda: token(kid="nope"),
    "expired": lambda: token(exp=-10),
    "no_exp": lambda: token(exp=None),
    "string_exp": lambda: token(exp=None, claims={"exp": "9999999999"}),
    "float_exp": lambda: token(exp=None, claims={"exp": time.time() + 3600.5}),
    "aud_mismatch": lambda: token(aud="someone-else"),
    "no_aud": lambda: token(aud=None),
    "aud_list": lambda: token(aud=["x", "rabbitmq"]),
    "aud_string_list": lambda: token(aud="x rabbitmq"),
    "aud_two_servers": lambda: token(aud=["rabbitmq", "other-api"]),
    "other_server": lambda: token(aud="other-api", claims={"scope": ["other:tag:monitoring", "rabbitmq.tag:administrator"]}),
    "email_claim": lambda: token(claims={"user_name": None, "email": "a@example.com"}),
    "sub_ignored": lambda: token(claims={"user_name": 42}),
    "garbage": lambda: "not-a-token",
    "empty": lambda: "",
    "tags": lambda: token(claims={"scope": "rabbitmq.tag:monitoring rabbitmq.tag:policymaker rabbitmq.tag:wizard tag:management"}),
    "alias": lambda: token(claims={"scope": ["admin-group"]}),
    "realm_roles": lambda: token(claims={"realm_access": {"roles": ["rabbitmq.tag:management"]}}),
    "extra_map": lambda: token(claims={"extra_scopes": {"rabbitmq": ["tag:monitoring"]}}),
}


def scenario_login(host):
    out = {}
    for name, make in LOGIN_TOKENS.items():
        tok = make()
        out[name] = {
            "amqp": outcome(lambda: connect(host, tok).close()),
            "whoami": api(host, "/api/whoami", tok=tok),
            "whoami_basic": api(host, "/api/whoami", basic=("anyone", tok))[0],
        }
    return out


PERM_SCOPES = [
    "rabbitmq.configure:*/q-{user_name}",
    "rabbitmq.read:*/q-*",
    "rabbitmq.read:%2F/readable",
    "rabbitmq.write:%2F/amq.topic/ok.*",
    "rabbitmq.read:%2F/amq.topic",
    "rabbitmq.write:team-*/*",
    "rabbitmq.configure:{vhost}/vh-{vhost}",
    "rabbitmq.read:bad{var.x}/x",
    "rabbitmq.configure:*/*ab",
]


def scenario_permissions(host):
    tok = token(claims={"scope": PERM_SCOPES, "realm_access": {"roles": ["rabbitmq.configure:*/roles-*"]}})
    steps = [
        ("declare_own", lambda ch: ch.queue_declare("q-alice", durable=True) and None),
        ("declare_other", lambda ch: ch.queue_declare("q-bob", durable=True) and None),
        ("declare_role", lambda ch: ch.queue_declare("roles-1", durable=True) and None),
        ("passive_readable", lambda ch: ch.queue_declare("readable", passive=True) and None),
        ("passive_missing", lambda ch: ch.queue_declare("nothing-here", passive=True) and None),
        ("get", lambda ch: ch.basic_get("readable") and None),
        ("publish_ok", lambda ch: (ch.confirm_delivery(), ch.basic_publish("amq.topic", "ok.1", b"x")) and None),
        ("publish_no", lambda ch: (ch.confirm_delivery(), ch.basic_publish("amq.topic", "no.1", b"x")) and None),
        ("publish_default", lambda ch: (ch.confirm_delivery(), ch.basic_publish("", "q-alice", b"x")) and None),
        ("bind", lambda ch: ch.queue_bind("q-alice", "amq.topic", "ok.#") and None),
        ("no_backtrack", lambda ch: ch.queue_declare("abab", durable=False, auto_delete=True) and None),
        ("delete_own", lambda ch: ch.queue_delete("q-alice") and None),
    ]
    out = {}
    for name, fn in steps:
        def run():
            c = connect(host, tok)
            try:
                fn(c.channel())
            finally:
                if c.is_open:
                    c.close()
        out[name] = outcome(run)
    for vh in ("other", "team-a", "missing"):
        out[f"vhost_{vh}"] = outcome(lambda: connect(host, tok, vh).close())
    out["vhosts_visible"] = sorted(v["name"] for v in api(host, "/api/vhosts", tok=token(
        claims={"scope": PERM_SCOPES + ["rabbitmq.tag:management"]}))[1] or [])
    return out


def scenario_update_secret(host):
    out = {}
    cases = {
        "same_user": lambda: token(claims={"scope": ["rabbitmq.configure:*/*"]}),
        "other_user": lambda: token(claims={"user_name": "bob"}),
        "invalid": lambda: "garbage",
        "wrong_key": lambda: token(keyname="rsa-other"),
        "expired": lambda: token(exp=-10),
        "vhost_lost": lambda: token(claims={"scope": ["rabbitmq.read:other/*"]}),
    }
    for name, make in cases.items():
        def run():
            c = connect(host, token(claims={"scope": ["rabbitmq.read:*/*"]}))
            try:
                c.update_secret(make(), "refresh")
                ch = c.channel()
                r = outcome(lambda: ch.queue_declare("q-alice", durable=True) and None)
                return ["after", r]
            finally:
                if c.is_open:
                    c.close()
        out[name] = outcome(run)
    return out


def scenario_expiry(host):
    c = connect(host, token(exp=3, claims={"scope": ["rabbitmq.read:*/*"]}))
    res = {}
    try:
        c.sleep(5)
        res["after_expiry"] = outcome(lambda: c.channel() and None)
    except ConnectionClosedByBroker as e:
        res["closed"] = [e.reply_code, e.reply_text]
    res["is_open"] = c.is_open
    return res


def scenario_resource_expiry(host):
    """The token expires while the connection is used: until it does checks
    pass, and once it has the connection is closed.

    In the moment after the expiry RabbitMQ still answers 403 for up to half
    a second before it closes the connection, where BunnyMQ closes it at
    once. That window is a timer's jitter, so the scenario stays clear of it.
    """
    # exp is whole seconds: start late in a second, so the token expires about
    # 1.2 s from now however slow the machine is to connect.
    time.sleep((0.8 - time.time() % 1) % 1)
    start = time.time()
    c = connect(host, token(exp=2, claims={"scope": ["rabbitmq.configure:*/*", "rabbitmq.read:*/*"]}))
    ch = c.channel()
    res = {"valid": outcome(lambda: ch.queue_declare("q-alice", durable=True) and None)}
    time.sleep(max(0, start + 2.6 - time.time()))
    res["expired"] = outcome(lambda: ch.queue_declare("q-alice", durable=True) and None)
    try:
        c.close()
    except Exception:
        pass
    return res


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
        raise SystemExit(f"oauth differential mismatches: {', '.join(failures)}")
    print(f"oauth-diff: ok ({len(SCENARIOS)} scenarios)")
