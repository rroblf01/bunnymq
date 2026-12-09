"""MQTT differential scenarios (paho-mqtt and pika): BunnyMQ versus
RabbitMQ 4.3."""

import os
import sys
import time
import uuid

import paho.mqtt.client as mqtt
import pika
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties


def name(prefix):
    return f"diff/{prefix}/{uuid.uuid4().hex[:8]}"


class Client:
    def __init__(self, host, version=5, client_id=None):
        proto = mqtt.MQTTv5 if version == 5 else mqtt.MQTTv311
        self.got = []
        self.c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id or uuid.uuid4().hex[:12], protocol=proto)
        self.c.username_pw_set("guest", "guest")
        self.c.on_message = lambda c, u, m: self.got.append(m)
        self.c.connect(host, 1883, 30)
        self.c.loop_start()
        deadline = time.time() + 10
        while time.time() < deadline and not self.c.is_connected():
            time.sleep(0.02)

    def sub(self, topic, qos=1):
        _, mid = self.c.subscribe(topic, qos=qos)
        time.sleep(0.3)

    def pub(self, topic, payload, qos=1, retain=False, props=None):
        self.c.publish(topic, payload, qos=qos, retain=retain, properties=props).wait_for_publish(5)

    def wait(self, n=1, timeout=3):
        deadline = time.time() + timeout
        while time.time() < deadline and len(self.got) < n:
            time.sleep(0.02)
        return [describe(m) for m in self.got]

    def close(self):
        self.c.loop_stop()
        self.c.disconnect()


def describe(m):
    p = m.properties
    props = {}
    if p is not None:
        for k in ("ContentType", "PayloadFormatIndicator", "ResponseTopic", "CorrelationData", "UserProperty"):
            if hasattr(p, k):
                props[k] = getattr(p, k)
        if hasattr(p, "MessageExpiryInterval"):
            props["MessageExpiryInterval"] = "set" if p.MessageExpiryInterval > 0 else 0
    return {"payload": m.payload, "qos": m.qos, "retain": bool(m.retain), "props": props, "topic": "<t>"}


def full_props():
    p = Properties(PacketTypes.PUBLISH)
    p.ContentType = "application/json"
    p.PayloadFormatIndicator = 1
    p.MessageExpiryInterval = 60
    p.ResponseTopic = "diff/reply/x"
    p.CorrelationData = b"corr-1"
    p.UserProperty = [("k1", "v1"), ("k2", "v2"), ("k1", "v3")]
    return p


def scenario_v5_properties(host):
    sub = Client(host)
    t = name("props")
    sub.sub(t)
    pubc = Client(host)
    pubc.pub(t, b"x", props=full_props())
    out = sub.wait()
    sub.close(); pubc.close()
    return out


def scenario_v311_subscriber(host):
    sub = Client(host, version=3)
    t = name("v3")
    sub.sub(t)
    pubc = Client(host)
    pubc.pub(t, b"x", props=full_props())
    out = sub.wait()
    sub.close(); pubc.close()
    return out


def amqp(host):
    return pika.BlockingConnection(pika.URLParameters(f"amqp://guest:guest@{host}:5672/%2F"))


def scenario_mqtt_to_amqp091(host):
    conn = amqp(host)
    ch = conn.channel()
    q = "diff.mq." + uuid.uuid4().hex[:8]
    ch.queue_declare(q, durable=True)
    t = name("to091")
    ch.queue_bind(q, "amq.topic", t.replace("/", "."))
    pubc = Client(host)
    pubc.pub(t, b"x", props=full_props())
    pubc.pub(t + "/v3plain", b"y")
    time.sleep(0.3)
    m, props, body = ch.basic_get(q, auto_ack=True)
    out = [body, m.routing_key.replace(t.replace("/", "."), "<t>"), props.content_type, props.correlation_id,
           props.reply_to, "exp" if props.expiration else None, props.delivery_mode,
           {k: v for k, v in (props.headers or {}).items()}]
    ch.queue_delete(q)
    conn.close(); pubc.close()
    return str(out).replace(t.replace("/", "."), "<t>").replace(t, "<t>")


def scenario_amqp091_to_mqtt(host):
    sub = Client(host)
    t = name("from091")
    sub.sub(t)
    conn = amqp(host)
    ch = conn.channel()
    ch.basic_publish("amq.topic", t.replace("/", "."), b"z", pika.BasicProperties(
        content_type="text/plain", correlation_id="cid", reply_to="rq", expiration="60000", delivery_mode=2,
        headers={"h": "v", "n": 5}))
    out = sub.wait()
    conn.close(); sub.close()
    return out


def scenario_retained(host):
    t = name("ret")
    pubc = Client(host)
    pubc.pub(t, b"kept", qos=1, retain=True, props=full_props())
    pubc.pub(t + "/b", b"other", qos=0, retain=True)
    time.sleep(0.2)
    out = {}
    for label, filt, qos in [("exact", t, 1), ("exact_qos0", t, 0), ("qos0_msg", t + "/b", 1), ("wildcard", t + "/#", 1)]:
        sub = Client(host)
        sub.sub(filt, qos=qos)
        out[label] = sub.wait(1, timeout=1)
        sub.close()
    pubc.pub(t, b"", qos=1, retain=True)
    time.sleep(0.2)
    sub = Client(host)
    sub.sub(t, qos=1)
    out["after_clear"] = sub.wait(1, timeout=1)
    sub.close()
    pubc.pub(t + "/b", b"", qos=1, retain=True)
    pubc.close()
    return out


def scenario_retained_expiry(host):
    t = name("exp")
    pubc = Client(host)
    p = Properties(PacketTypes.PUBLISH)
    p.MessageExpiryInterval = 1
    pubc.pub(t, b"short", retain=True, props=p)
    pubc.close()
    time.sleep(2.2)
    sub = Client(host)
    sub.sub(t)
    out = sub.wait(1, timeout=1.5)
    sub.close()
    return out


def scenario_retained_v311(host):
    t = name("ret3")
    pubc = Client(host, version=3)
    pubc.pub(t, b"kept3", qos=0, retain=True)
    time.sleep(0.2)
    sub = Client(host, version=3)
    sub.sub(t, qos=1)
    out = sub.wait()
    sub.close()
    pubc.pub(t, b"", retain=True)
    pubc.close()
    return out


def scenario_topic_translation(host):
    """"/" becomes "." and "." stays on the way to AMQP; "." becomes "/" on
    the way back."""
    conn = amqp(host)
    ch = conn.channel()
    q = ch.queue_declare("", exclusive=True).method.queue
    for k in ("tt.x.y.z", "tt.x/y.z"):
        ch.queue_bind(q, "amq.topic", k)
    got = []
    m = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="tt-" + host, protocol=mqtt.MQTTv5)
    m.username_pw_set("guest", "guest")
    m.on_message = lambda cl, u, msg: got.append(msg.topic)
    m.connect(host, 1883)
    m.loop_start()
    time.sleep(0.5)
    m.subscribe("tt/a/b.c", 0)
    m.subscribe("tt/a.b/c", 0)
    time.sleep(0.5)
    m.publish("tt/x.y/z", b"1", qos=1)
    time.sleep(0.5)
    ch.basic_publish("amq.topic", "tt.a.b.c", b"2")
    ch.basic_publish("amq.topic", "tt.a/b.c", b"3")
    time.sleep(0.8)
    keys = []
    while True:
        mf, _, _ = ch.basic_get(q, auto_ack=True)
        if not mf:
            break
        keys.append(mf.routing_key)
    m.loop_stop()
    m.disconnect()
    conn.close()
    return {"amqp": keys, "mqtt": sorted(got)}


SCENARIOS = [v for k, v in sorted(globals().items()) if k.startswith("scenario_")]
if len(sys.argv) > 1:
    SCENARIOS = [v for v in SCENARIOS if any(a in v.__name__ for a in sys.argv[1:])]

hosts = (os.environ["BROKER_A"], os.environ["BROKER_B"])
failures = []
for scenario in SCENARIOS:
    results = []
    for host in hosts:
        try:
            results.append(scenario(host))
        except Exception as e:
            results.append(f"exception {type(e).__name__}: {e}")
    status = "ok" if results[0] == results[1] else "MISMATCH"
    print(f"{status:8} {scenario.__name__}:\n  A={results[0]!r}\n  B={results[1]!r}", flush=True)
    if results[0] != results[1]:
        failures.append(scenario.__name__)
if failures:
    raise SystemExit(f"mqtt differential mismatches: {', '.join(failures)}")
print(f"mqtt-diff: ok ({len(SCENARIOS)} scenarios)")
