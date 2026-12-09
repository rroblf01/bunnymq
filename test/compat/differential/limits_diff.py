"""Limits and topic permissions differential scenarios: BunnyMQ versus
RabbitMQ 4.3 (vhost and user limits, topic permissions over AMQP 0-9-1,
MQTT and the management API)."""

import base64
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

import paho.mqtt.client as mqtt
import pika
from paho.mqtt.properties import Properties
from paho.mqtt.packettypes import PacketTypes
from pika.exceptions import ChannelClosedByBroker, ConnectionClosedByBroker, AMQPConnectionError

VH = "limits-diff"
USER = "limits-user"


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


def connect(host, user="guest", password="guest", vhost=VH):
    params = pika.ConnectionParameters(host=host, virtual_host=vhost,
                                       credentials=pika.PlainCredentials(user, password),
                                       connection_attempts=1, retry_delay=0)
    return pika.BlockingConnection(params)


def refused(fn):
    """Runs fn; returns 'ok' or the code and text of the error that closed
    the channel or connection."""
    try:
        fn()
        return "ok"
    except ChannelClosedByBroker as e:
        return ["channel", e.reply_code, re.sub(r"amq\.gen-[\w-]+", "amq.gen-<id>", e.reply_text)]
    except ConnectionClosedByBroker as e:
        return ["connection", e.reply_code, e.reply_text]
    except AMQPConnectionError as e:
        inner = e.args[0] if e.args else e
        if isinstance(inner, ConnectionClosedByBroker):
            return ["connection", inner.reply_code, inner.reply_text]
        return ["connection", str(inner)]


def setup(host):
    api(host, "DELETE", f"/api/vhosts/{VH}")
    api(host, "DELETE", f"/api/users/{USER}")
    api(host, "PUT", f"/api/vhosts/{VH}", {})
    api(host, "PUT", f"/api/users/{USER}", {"password": "secret", "tags": ""})
    for u in ("guest", USER):
        api(host, "PUT", f"/api/permissions/{VH}/{u}", {"configure": ".*", "write": ".*", "read": ".*"})


def teardown(host):
    api(host, "DELETE", f"/api/vhosts/{VH}")
    api(host, "DELETE", f"/api/users/{USER}")


def scenario_http_vhost_limits(host):
    setup(host)
    out = []
    for method, path, body in [
        ("GET", f"/api/vhost-limits/{VH}", None),
        ("PUT", f"/api/vhost-limits/{VH}/max-connections", {"value": 5}),
        ("PUT", f"/api/vhost-limits/{VH}/max-queues", {"value": 7}),
        ("PUT", f"/api/vhost-limits/{VH}/max-queues", {"value": 8}),
        ("GET", f"/api/vhost-limits/{VH}", None),
        ("PUT", f"/api/vhost-limits/{VH}/max-bogus", {"value": 1}),
        ("PUT", f"/api/vhost-limits/{VH}/max-queues", {"value": "x"}),
        ("PUT", f"/api/vhost-limits/{VH}/max-queues", {}),
        ("PUT", f"/api/vhost-limits/{VH}/max-queues", {"value": -1}),
        ("GET", f"/api/vhost-limits/{VH}", None),
        ("PUT", "/api/vhost-limits/missing-vhost/max-queues", {"value": 1}),
        ("GET", "/api/vhost-limits/missing-vhost", None),
        ("DELETE", f"/api/vhost-limits/{VH}/max-connections", None),
        ("DELETE", f"/api/vhost-limits/{VH}/max-connections", None),
        ("GET", f"/api/vhost-limits/{VH}", None),
        ("GET", f"/api/vhosts/{VH}", None),
    ]:
        status, res = api(host, method, path, body)
        if path == f"/api/vhosts/{VH}" and isinstance(res, dict):
            res = {k: res.get(k) for k in ("name", "limits")}
        out.append([method, path.replace(VH, "<vh>"), status, res])
    status, res = api(host, "GET", "/api/vhost-limits")
    out.append(["GET all", status, [r for r in (res or []) if r.get("vhost") == VH]])
    teardown(host)
    return out


def scenario_http_user_limits(host):
    setup(host)
    out = []
    for method, path, body in [
        ("GET", f"/api/user-limits/{USER}", None),
        ("PUT", f"/api/user-limits/{USER}/max-connections", {"value": 3}),
        ("PUT", f"/api/user-limits/{USER}/max-channels", {"value": 4}),
        ("GET", f"/api/user-limits/{USER}", None),
        ("PUT", f"/api/user-limits/{USER}/max-queues", {"value": 1}),
        ("PUT", f"/api/user-limits/{USER}/max-channels", {"value": "x"}),
        ("PUT", "/api/user-limits/missing-user/max-channels", {"value": 1}),
        ("GET", "/api/user-limits/missing-user", None),
        ("DELETE", f"/api/user-limits/{USER}/max-channels", None),
        ("DELETE", f"/api/user-limits/{USER}/max-channels", None),
        ("GET", f"/api/user-limits/{USER}", None),
        ("GET", f"/api/users/{USER}", None),
    ]:
        status, res = api(host, method, path, body)
        if path == f"/api/users/{USER}" and isinstance(res, dict):
            res = {k: res.get(k) for k in ("name", "limits")}
        out.append([method, path, status, res])
    status, res = api(host, "GET", "/api/user-limits")
    out.append(["GET all", status, [r for r in (res or []) if r.get("user") == USER]])
    teardown(host)
    return out


def scenario_vhost_max_connections(host):
    setup(host)
    api(host, "PUT", f"/api/vhost-limits/{VH}/max-connections", {"value": 1})
    c1 = connect(host)
    out = {"second": refused(lambda: connect(host).close())}
    c1.close()
    time.sleep(0.5)
    out["after_close"] = refused(lambda: connect(host).close())
    api(host, "PUT", f"/api/vhost-limits/{VH}/max-connections", {"value": 0})
    out["zero"] = refused(lambda: connect(host).close())
    teardown(host)
    return out


def scenario_vhost_max_queues(host):
    setup(host)
    api(host, "PUT", f"/api/vhost-limits/{VH}/max-queues", {"value": 2})
    c = connect(host)
    ch = c.channel()
    ch.queue_declare("q1", durable=True)
    out = {"redeclare_ok": None}
    ch.queue_declare("q2", exclusive=True)
    out["redeclare_ok"] = refused(lambda: ch.queue_declare("q1", durable=True))
    out["third"] = refused(lambda: ch.queue_declare("q3", durable=True))
    out["http"] = api(host, "PUT", f"/api/queues/{VH}/q4", {"durable": True})
    ch = c.channel()
    out["passive"] = refused(lambda: ch.queue_declare("q1", passive=True))
    out["server_named"] = refused(lambda: ch.queue_declare("", exclusive=True))
    ch = c.channel()
    ch.queue_delete("q1")
    out["after_delete"] = refused(lambda: ch.queue_declare("q5", durable=True))
    api(host, "PUT", f"/api/vhost-limits/{VH}/max-queues", {"value": 0})
    out["zero"] = refused(lambda: ch.queue_declare("q6", durable=True))
    c.close()
    teardown(host)
    return out


def scenario_user_max_connections(host):
    setup(host)
    api(host, "PUT", f"/api/user-limits/{USER}/max-connections", {"value": 1})
    c1 = connect(host, USER, "secret")
    out = {"second": refused(lambda: connect(host, USER, "secret").close()),
           "other_vhost": refused(lambda: connect(host, USER, "secret", vhost="/").close()),
           "other_user": refused(lambda: connect(host).close())}
    c1.close()
    api(host, "PUT", f"/api/user-limits/{USER}/max-connections", {"value": 0})
    out["zero"] = refused(lambda: connect(host, USER, "secret").close())
    teardown(host)
    return out


def scenario_user_max_channels(host):
    setup(host)
    api(host, "PUT", f"/api/user-limits/{USER}/max-channels", {"value": 2})
    c1 = connect(host, USER, "secret")
    c1.channel()
    c2 = connect(host, USER, "secret")
    c2.channel()
    out = {"third": refused(lambda: c2.channel())}
    out["c1_open"] = c1.is_open
    out["c2_open"] = c2.is_open
    for c in (c1, c2):
        if c.is_open:
            c.close()
    teardown(host)
    return out


def scenario_http_topic_permissions(host):
    setup(host)
    out = []
    for method, path, body in [
        ("GET", f"/api/topic-permissions/{VH}/{USER}", None),
        ("PUT", f"/api/topic-permissions/{VH}/{USER}", {"exchange": "amq.topic", "write": "^a", "read": "^r"}),
        ("PUT", f"/api/topic-permissions/{VH}/{USER}", {"exchange": "other", "write": ".*", "read": ".*"}),
        ("PUT", f"/api/topic-permissions/{VH}/{USER}", {"exchange": "amq.topic", "write": "^w", "read": "^r"}),
        ("PUT", f"/api/topic-permissions/{VH}/{USER}", {"write": "^a", "read": "^r"}),
        ("PUT", f"/api/topic-permissions/{VH}/{USER}", {"exchange": "x", "write": "(", "read": ".*"}),
        ("PUT", f"/api/topic-permissions/{VH}/{USER}", {"exchange": "y"}),
        ("PUT", f"/api/topic-permissions/{VH}/missing-user", {"exchange": "x", "write": ".*", "read": ".*"}),
        ("PUT", f"/api/topic-permissions/missing-vh/{USER}", {"exchange": "x", "write": ".*", "read": ".*"}),
        ("GET", f"/api/topic-permissions/{VH}/{USER}", None),
        ("GET", f"/api/vhosts/{VH}/topic-permissions", None),
        ("GET", f"/api/users/{USER}/topic-permissions", None),
        ("DELETE", f"/api/topic-permissions/{VH}/{USER}/other", None),
        ("GET", f"/api/topic-permissions/{VH}/{USER}", None),
        ("DELETE", f"/api/topic-permissions/{VH}/{USER}", None),
        ("GET", f"/api/topic-permissions/{VH}/{USER}", None),
        ("DELETE", f"/api/topic-permissions/{VH}/{USER}", None),
    ]:
        status, res = api(host, method, path, body)
        if isinstance(res, list):
            res = sorted(res, key=lambda r: r.get("exchange", ""))
        out.append([method, path, status, res])
    status, res = api(host, "GET", "/api/topic-permissions")
    out.append(["GET all", status, [r for r in (res or []) if r.get("vhost") == VH]])
    teardown(host)
    return out


def scenario_topic_permissions_amqp(host):
    setup(host)
    api(host, "PUT", f"/api/exchanges/{VH}/direct.x", {"type": "direct"})
    api(host, "PUT", f"/api/exchanges/{VH}/topic.x", {"type": "topic"})
    api(host, "PUT", f"/api/topic-permissions/{VH}/{USER}",
        {"exchange": "amq.topic", "write": "^(a\\.|{username}\\.)", "read": "^r\\.{vhost}"})
    api(host, "PUT", f"/api/topic-permissions/{VH}/{USER}",
        {"exchange": "direct.x", "write": "^$", "read": "^$"})
    c = connect(host, USER, "secret")
    ch = c.channel()
    ch.confirm_delivery()
    ch.queue_declare("tq", durable=True)
    out = {}

    def pub(ex, rk):
        ch.basic_publish(ex, rk, b"x")

    for ex, rk in [("amq.topic", "a.b"), ("amq.topic", USER + ".x"), ("direct.x", "z"),
                   ("topic.x", "z"), ("amq.topic", "xa.b"), ("amq.topic", "b.c")]:
        out[f"publish {ex} {rk}"] = refused(lambda: pub(ex, rk))
        if not ch.is_open:
            ch = c.channel()
            ch.confirm_delivery()
    for ex, rk in [("amq.topic", "r." + VH + ".x"), ("amq.topic", "r.other"), ("amq.topic", "r.#")]:
        out[f"bind {ex} {rk}"] = refused(lambda: ch.queue_bind("tq", ex, rk))
        if not ch.is_open:
            ch = c.channel()
    out["unbind denied"] = refused(lambda: ch.queue_unbind("tq", "amq.topic", "r.other"))
    if c.is_open:
        c.close()
    teardown(host)
    return out


def mqtt_client(host, cid, user, proto=mqtt.MQTTv5):
    events = {"puback": [], "suback": None, "messages": [], "disconnect": None}
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=cid, protocol=proto)
    c.username_pw_set(user, "secret" if user == USER else "guest")

    def on_publish(client, userdata, mid, rc, props):
        events["puback"].append(rc.value if hasattr(rc, "value") else rc)

    def on_subscribe(client, userdata, mid, rcs, props):
        events["suback"] = [r.value if hasattr(r, "value") else r for r in rcs]

    def on_message(client, userdata, msg):
        events["messages"].append(msg.topic)

    def on_disconnect(client, userdata, flags, rc, props):
        events["disconnect"] = rc.value if hasattr(rc, "value") else rc

    c.on_publish, c.on_subscribe, c.on_message, c.on_disconnect = on_publish, on_subscribe, on_message, on_disconnect
    c.connect(host, 1883)
    c.loop_start()
    return c, events


def wait(pred, timeout=3):
    end = time.time() + timeout
    while time.time() < end and not pred():
        time.sleep(0.05)


def scenario_topic_permissions_mqtt(host):
    api(host, "DELETE", f"/api/users/{USER}")
    api(host, "PUT", f"/api/users/{USER}", {"password": "secret", "tags": ""})
    api(host, "PUT", f"/api/permissions/%2F/{USER}", {"configure": ".*", "write": ".*", "read": ".*"})
    api(host, "PUT", f"/api/topic-permissions/%2F/{USER}",
        {"exchange": "amq.topic", "write": "^(ok\\.|{client_id}\\.)", "read": "^ok\\.|^star\\.\\*$|^plus\\.\\+$"})
    out = {}
    for proto, label in ((mqtt.MQTTv5, "v5"), (mqtt.MQTTv311, "v311")):
        cid = f"lim{label}"

        def session(subs=None, pubs=(), qos0=None):
            c, ev = mqtt_client(host, cid, USER, proto)
            wait(lambda: c.is_connected())
            res = {}
            if subs:
                c.subscribe([(t, 1) for t in subs])
                wait(lambda: ev["suback"] is not None)
                res["suback"] = ev["suback"]
                time.sleep(0.3)
            for t in pubs:
                c.publish(t, b"x", qos=1)
            if pubs:
                wait(lambda: len(ev["puback"]) >= len(pubs) or ev["disconnect"] is not None)
                res["puback"] = sorted(ev["puback"])
            if qos0:
                c.publish(qos0, b"x", qos=0)
            time.sleep(0.5)
            res["messages"] = sorted(ev["messages"])
            res["disconnect"] = ev["disconnect"]
            res["connected"] = c.is_connected()
            c.loop_stop()
            c.disconnect()
            return res

        out[f"{label} allowed"] = session(["ok/a"], ["ok/a", f"{cid}/x"])
        out[f"{label} sub denied last"] = session(["ok/a", "no/a"])
        out[f"{label} sub denied first"] = session(["no/a", "ok/a"])
        out[f"{label} wildcards"] = session(["star/+"])
        out[f"{label} wildcards plus"] = session(["plus/+"])
        out[f"{label} pub denied qos1"] = session(None, ["no/a"])
        out[f"{label} pub denied qos0"] = session(None, (), "no/a")
    api(host, "DELETE", f"/api/users/{USER}")
    return out


def scenario_definitions(host):
    setup(host)
    api(host, "PUT", f"/api/vhost-limits/{VH}/max-queues", {"value": 10})
    api(host, "PUT", f"/api/user-limits/{USER}/max-channels", {"value": 9})
    api(host, "PUT", f"/api/topic-permissions/{VH}/{USER}", {"exchange": "amq.topic", "write": "^a", "read": "^r"})
    status, d = api(host, "GET", "/api/definitions")
    out = {"status": status,
           "vhost": [v for v in d.get("vhosts", []) if v.get("name") == VH],
           "user": [{k: u.get(k) for k in ("name", "limits")} for u in d.get("users", []) if u.get("name") == USER],
           "topic_permissions": [t for t in d.get("topic_permissions", []) if t.get("vhost") == VH],
           "parameters": [p for p in d.get("parameters", []) if p.get("vhost") == VH]}
    for v in out["vhost"]:
        v.pop("metadata", None)
    teardown(host)
    # Import into a fresh vhost and user.
    defs = {"users": [{"name": USER, "password_hash": "", "hashing_algorithm": "rabbit_password_hashing_sha256",
                       "tags": [], "limits": {"max-connections": 4}}],
            "vhosts": [{"name": VH, "limits": [{"max-connections": 6}]}],
            "permissions": [],
            "topic_permissions": [{"user": USER, "vhost": VH, "exchange": "amq.topic", "write": "^w", "read": "^r"}],
            "parameters": [{"vhost": VH, "component": "vhost-limits", "name": "limits", "value": {"max-queues": 3}}]}
    out["import"] = api(host, "POST", "/api/definitions", defs)[0]
    out["after_import"] = [api(host, "GET", f"/api/vhost-limits/{VH}")[1], api(host, "GET", f"/api/user-limits/{USER}")[1],
                           api(host, "GET", f"/api/topic-permissions/{VH}/{USER}")[1]]
    teardown(host)
    return out


def scenario_mqtt_connection_limits(host):
    api(host, "DELETE", f"/api/users/{USER}")
    api(host, "PUT", f"/api/users/{USER}", {"password": "secret", "tags": ""})
    api(host, "PUT", f"/api/permissions/%2F/{USER}", {"configure": ".*", "write": ".*", "read": ".*"})
    api(host, "PUT", f"/api/user-limits/{USER}/max-connections", {"value": 0})
    out = {}
    for proto, label in ((mqtt.MQTTv5, "v5"), (mqtt.MQTTv311, "v311")):
        rc = []
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"limc{label}", protocol=proto)
        c.username_pw_set(USER, "secret")
        c.on_connect = lambda cl, u, f, r, p: rc.append(r.value if hasattr(r, "value") else r)
        try:
            c.connect(host, 1883)
            c.loop_start()
            wait(lambda: rc)
            c.loop_stop()
        except Exception as e:
            rc.append(type(e).__name__)
        out[label] = rc
    api(host, "DELETE", f"/api/users/{USER}")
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
        print(f"{scenario.__name__}: {json.dumps(results[0], indent=1)}", flush=True)
        continue
    status = "ok" if results[0] == results[1] else "MISMATCH"
    print(f"{status:8} {scenario.__name__}: A={results[0]!r}\n         B={results[1]!r}", flush=True)
    if results[0] != results[1]:
        failures.append(scenario.__name__)

if len(hosts) == 2:
    if failures:
        raise SystemExit(f"limits differential mismatches: {', '.join(failures)}")
    print(f"limits-diff: ok ({len(SCENARIOS)} scenarios)")
