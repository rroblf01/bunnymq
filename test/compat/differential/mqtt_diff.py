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


# Raw MQTT packets, to compare reason codes, CONNACK properties and closes
# byte for byte.
import base64
import json
import socket
import struct
import urllib.request


def _varint(n):
    out = b""
    while True:
        b, n = n % 128, n // 128
        out += bytes([b | (0x80 if n else 0)])
        if not n:
            return out


def _str(x):
    x = x.encode() if isinstance(x, str) else x
    return struct.pack(">H", len(x)) + x


def _packet(t, flags, body):
    return bytes([(t << 4) | flags]) + _varint(len(body)) + body


def raw_read(sock, wait=1.5):
    """Packets received until the socket is quiet: [type, flags, hex body]."""
    sock.settimeout(wait)
    buf, tail = b"", []
    try:
        while True:
            d = sock.recv(4096)
            if not d:
                tail.append("closed")
                break
            buf += d
    except socket.timeout:
        pass
    except ConnectionResetError:
        tail.append("closed")
    out, i = [], 0
    while i < len(buf):
        t = buf[i]
        i += 1
        n, m = 0, 1
        while True:
            b = buf[i]
            i += 1
            n += (b & 127) * m
            m *= 128
            if not b & 128:
                break
        out.append([t >> 4, t & 15, buf[i:i + n].hex()])
        i += n
    return out + tail


def raw_connect(host, v=5, cid=None, clean=True, user="guest", pw="guest", props=b"", will_qos=None, wait=1.5,
                name="MQTT"):
    sock = socket.create_connection((host, 1883))
    flags = 0xC0 | (0x02 if clean else 0)
    will = b""
    if will_qos is not None:
        flags |= 0x04 | (will_qos << 3)
        will = (b"\x00" if v == 5 else b"") + _str("will/t") + _str(b"bye")
    head = _str(name) + bytes([v, flags]) + struct.pack(">H", 60) + ((_varint(len(props)) + props) if v == 5 else b"")
    sock.sendall(_packet(1, 0, head + _str(cid if cid is not None else "c" + uuid.uuid4().hex[:8]) + will + _str(user) + _str(pw)))
    return sock, raw_read(sock, wait)


def raw_sub(sock, topic, qos, v=5):
    sock.sendall(_packet(8, 2, struct.pack(">H", 1) + (b"\x00" if v == 5 else b"") + _str(topic) + bytes([qos])))
    return raw_read(sock)


def raw_pub(sock, topic, qos, v=5):
    body = _str(topic) + (struct.pack(">H", 7) if qos else b"") + (b"\x00" if v == 5 else b"") + b"x"
    sock.sendall(_packet(3, qos << 1, body))
    return raw_read(sock)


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


def connack_props(pk):
    """A CONNACK as [flags, code, its properties sorted by identifier]; the
    assigned client identifier is reduced to its length. RabbitMQ's property
    order changes between boots."""
    if not pk or pk[0] == "closed" or pk[0][0] != 2:
        return pk
    body = bytes.fromhex(pk[0][2])
    out = [body[0], body[1]]
    if len(body) == 2:
        return out + pk[1:]
    n, i, m = 0, 2, 1
    while True:
        b = body[i]
        i += 1
        n += (b & 127) * m
        m *= 128
        if not b & 128:
            break
    props, end = [], i + n
    sizes = {0x11: 4, 0x21: 2, 0x22: 2, 0x24: 1, 0x25: 1, 0x27: 4, 0x28: 1, 0x29: 1, 0x2A: 1, 0x13: 2}
    while i < end:
        pid = body[i]
        i += 1
        if pid in (0x12, 0x1F, 0x1A, 0x1C):
            ln = struct.unpack(">H", body[i:i + 2])[0]
            props.append([pid, ln if pid == 0x12 else body[i + 2:i + 2 + ln].decode()])
            i += 2 + ln
        else:
            props.append([pid, body[i:i + sizes[pid]].hex()])
            i += sizes[pid]
    return out + [sorted(props)] + pk[1:] + [x for x in [body[end:].hex()] if x]


def scenario_qos2(host):
    """RabbitMQ supports QoS 1 at most: QoS 2 subscriptions are granted 1,
    MQTT 3.1.1 QoS 2 publishes are downgraded and MQTT 5 ones disconnect."""
    out = {}
    for v in (4, 5):
        t = name("qos2")
        c, _ = raw_connect(host, v)
        out[f"v{v}_suback"] = raw_sub(c, t, 2, v)
        p, _ = raw_connect(host, v)
        out[f"v{v}_publish"] = raw_pub(p, t, 2, v)
        out[f"v{v}_delivered"] = [[k[0], k[1]] for k in raw_read(c) if k != "closed"]
        out[f"v{v}_will"] = raw_connect(host, v, will_qos=2)[1]
        c.close()
        p.close()
    return out


def scenario_connack(host):
    """MQTT 5 CONNACK properties: assigned identifier, maximum QoS, session
    expiry (capped at a day), topic aliases and packet size."""
    out = {}
    out["assigned"] = connack_props(raw_connect(host, 5, cid="")[1])
    for label, props in [("default", b""), ("expiry_3600", b"\x11" + struct.pack(">I", 3600)),
                         ("expiry_max", b"\x11" + struct.pack(">I", 0xFFFFFFFF))]:
        cid = "diff-connack-" + uuid.uuid4().hex[:6]
        s, ack = raw_connect(host, 5, cid=cid, clean=False, props=props)
        out[label] = connack_props(ack)
        s.close()
        raw_connect(host, 5, cid=cid)[0].close()
    out["v4"] = raw_connect(host, 4)[1]
    return out


def scenario_session_queues(host):
    """Session queue names, flags and arguments as RabbitMQ declares them."""
    tag = uuid.uuid4().hex[:6]

    def queues():
        qs = mgmt(host, "GET", "/queues/%2F?columns=name,durable,auto_delete,exclusive,type,arguments")
        return sorted([q["name"].replace(tag, "<id>"), q["durable"], q["auto_delete"], q["exclusive"], q["type"],
                       q.get("arguments")] for q in qs if tag in q["name"])

    out = {}
    for v in (4, 5):
        c, _ = raw_connect(host, v, cid=f"clean-{tag}-{v}")
        for t, qos in (("a/b", 0), ("a/c", 1), ("a/d", 2)):
            raw_sub(c, t, qos, v)
        p, _ = raw_connect(host, v, cid=f"persist-{tag}-{v}", clean=False)
        raw_sub(p, "a/b", 0, v)
        raw_sub(p, "a/c", 1, v)
        out[f"v{v}_open"] = queues()
        c.close()
        p.close()
        time.sleep(0.5)
        out[f"v{v}_closed"] = queues()
        raw_connect(host, v, cid=f"persist-{tag}-{v}")[0].close()
    return out


def scenario_takeover(host):
    """A second connection with the same client identifier closes the first
    and resumes its persistent session."""
    out = {}
    for v in (4, 5):
        cid = "diff-take-" + uuid.uuid4().hex[:6]
        t = name("take")
        a, _ = raw_connect(host, v, cid=cid, clean=False)
        raw_sub(a, t, 1, v)
        b, ack = raw_connect(host, v, cid=cid, clean=False)
        out[f"v{v}_connack"] = connack_props(ack)
        out[f"v{v}_old"] = raw_read(a, 1.0)
        p, _ = raw_connect(host, v)
        raw_pub(p, t, 1, v)
        out[f"v{v}_resumed"] = [[k[0], k[1]] for k in raw_read(b) if k != "closed"]
        for s in (a, b, p):
            s.close()
        raw_connect(host, v, cid=cid)[0].close()
    return out


def scenario_resource_permissions(host):
    """Subscribing needs configure, write and read on the session queue and
    read on amq.topic; publishing needs write on amq.topic."""
    out = {}
    for user, perm in [("noconf", ["^$", ".*", ".*"]), ("nowrite", [".*", "^$", ".*"]),
                       ("noread", [".*", ".*", "^$"]),
                       ("queueonly", ["^mqtt-subscription-.*"] * 3),
                       ("exchonly", ["^amq\\.topic$"] * 3)]:
        user = f"diff-{user}"
        mgmt(host, "PUT", f"/users/{user}", {"password": "pw", "tags": ""})
        mgmt(host, "PUT", f"/permissions/%2F/{user}", {"configure": perm[0], "write": perm[1], "read": perm[2]})
        for v in (4, 5):
            c, _ = raw_connect(host, v, user=user, pw="pw")
            r = {"subscribe": raw_sub(c, "perm/t", 1, v)}
            c2, _ = raw_connect(host, v, user=user, pw="pw")
            r["publish"] = raw_pub(c2, "perm/t", 1, v)
            out[f"{user}_v{v}"] = r
            c.close()
            c2.close()
        mgmt(host, "DELETE", f"/users/{user}")
    return out


def scenario_subscription_options(host):
    """MQTT 5 subscription identifiers and options: their binding arguments,
    identifiers on deliveries, no-local, retain-as-published and retain
    handling; MQTT 3.1.1 bindings carry no arguments."""
    tag = uuid.uuid4().hex[:6]
    t = f"so{tag}"

    def subscribe(sock, topic, opts, props=b""):
        sock.sendall(_packet(8, 2, struct.pack(">H", 1) + _varint(len(props)) + props + _str(topic) + bytes([opts])))
        return raw_read(sock)

    def publish(sock, topic, retain=False, payload=b"x"):
        sock.sendall(_packet(3, 2 | (1 if retain else 0), _str(topic) + struct.pack(">H", 9) + b"\x00" + payload))
        raw_read(sock, 0.8)

    def sid(n):
        return b"\x0b" + _varint(n)

    def norm(pk):
        return [[k[0], k[1], k[2].replace(t.encode().hex(), "<t>")] if k != "closed" else k for k in pk]

    def bindings():
        bs = mgmt(host, "GET", "/bindings/%2F")
        return sorted([b["destination"].replace(tag, "<id>"), b["routing_key"].replace(tag, "<t>"),
                       json.loads(json.dumps(b["arguments"]).replace(tag, "<t>"))] for b in bs if tag in b["destination"])

    out = {}
    c, _ = raw_connect(host, 5, cid=f"so-{tag}")
    out["subacks"] = [subscribe(c, f"{t}/#", 1, sid(5)), subscribe(c, f"{t}/x", 1, sid(7)),
                      subscribe(c, f"{t}/+", 1), subscribe(c, f"{t}/q0", 0, sid(9)),
                      subscribe(c, f"{t}/zero", 1, sid(0))]
    out["bindings"] = bindings()
    p, _ = raw_connect(host, 5)
    publish(p, f"{t}/x")
    out["two_ids"] = norm(raw_read(c))
    publish(p, f"{t}/q0")
    out["per_queue"] = sorted(norm(raw_read(c)))
    subscribe(c, f"{t}/#", 1, sid(6))
    publish(p, f"{t}/y/z")
    out["changed_id"] = norm(raw_read(c))
    c.close()
    raw_connect(host, 5, cid=f"so-{tag}")[0].close()

    d, _ = raw_connect(host, 5)
    subscribe(d, f"{t}/nl", 1 | 0x04)
    publish(d, f"{t}/nl")
    out["no_local"] = norm(raw_read(d))
    subscribe(d, f"{t}/rap", 1 | 0x08)
    publish(p, f"{t}/rap", retain=True)
    out["retain_as_published"] = norm(raw_read(d))
    publish(p, f"{t}/rh", retain=True)
    out["retain_handling_2"] = norm(subscribe(d, f"{t}/rh", 1 | 0x20))
    out["retain_handling_1_changed"] = norm(subscribe(d, f"{t}/rh", 1 | 0x10))
    out["retain_handling_1_same"] = norm(subscribe(d, f"{t}/rh", 1 | 0x10))
    out["retain_handling_0"] = norm(subscribe(d, f"{t}/rh", 1))
    out["retain_handling_3"] = norm(subscribe(d, f"{t}/rh3", 1 | 0x30))
    for topic in ("rap", "rh"):
        publish(p, f"{t}/{topic}", retain=True, payload=b"")
    d.close()
    p.close()

    v4, _ = raw_connect(host, 4, cid=f"so4-{tag}")
    raw_sub(v4, f"{t}/a", 1, 4)
    raw_sub(v4, f"{t}/b", 0, 4)
    out["v311_bindings"] = bindings()
    v4.close()
    return out


def scenario_session_resume_redelivery(host):
    """Unacknowledged QoS 1 deliveries come back with DUP, in order, when a
    persistent session resumes; at most mqtt.prefetch (10) are in flight."""
    cid = "diff-dup-" + uuid.uuid4().hex[:6]
    t = name("dup")
    expiry = b"\x11" + struct.pack(">I", 600)
    a, _ = raw_connect(host, 5, cid=cid, clean=False, props=expiry)
    raw_sub(a, t, 1)
    p, _ = raw_connect(host, 5)
    for i in range(12):
        p.sendall(_packet(3, 2, _str(t) + struct.pack(">H", i + 1) + b"\x00x"))
    raw_read(p, 1.0)
    first = raw_read(a)
    a.close()
    time.sleep(0.3)
    b, ack = raw_connect(host, 5, cid=cid, clean=False, props=expiry)
    again = [x for x in ack[1:]] + raw_read(b, 1.0)
    out = {"in_flight": [[k[0], k[1]] for k in first], "connack": connack_props(ack[:1]),
           "resumed": [[k[0], k[1], bytes.fromhex(k[2])[len(t) + 2:len(t) + 4].hex()] for k in again if k != "closed"]}
    for s in (b, p):
        s.close()
    raw_connect(host, 5, cid=cid)[0].close()
    return out


def scenario_vhost_in_username(host):
    """"vhost:user" selects the vhost, split at the last colon."""
    mgmt(host, "DELETE", "/vhosts/mqtt-vh")
    mgmt(host, "PUT", "/vhosts/mqtt-vh", {})
    mgmt(host, "PUT", "/permissions/mqtt-vh/guest", {"configure": ".*", "write": ".*", "read": ".*"})
    mgmt(host, "PUT", "/vhosts/mqtt-noperm", {})
    mgmt(host, "DELETE", "/permissions/mqtt-noperm/guest")
    out = {}
    for v in (4, 5):
        for user in ("mqtt-vh:guest", "missing:guest", "mqtt-noperm:guest", "a:b:guest", ":guest", "mqtt-vh:guest:x"):
            sock, pk = raw_connect(host, v=v, cid=f"vh-{v}", user=user, wait=4)
            out[f"{v} {user}"] = connack_props(pk)
            sock.close()
    sock, pk = raw_connect(host, v=4, cid="vh-sub", user="mqtt-vh:guest", clean=False)
    raw_sub(sock, "vh/t", 1, v=4)
    sock.close()
    time.sleep(0.3)
    qs = mgmt(host, "GET", "/queues/mqtt-vh")
    out["queues"] = sorted(q["name"] for q in qs) if isinstance(qs, list) else qs
    mgmt(host, "DELETE", "/vhosts/mqtt-vh")
    mgmt(host, "DELETE", "/vhosts/mqtt-noperm")
    return out


def scenario_protocol_versions(host):
    """MQTT 3.1 (MQIsdp, level 3) next to 3.1.1, protocol names that do not
    match the level, and empty client identifiers without a clean session."""
    out = {}
    cid = "diff-v31-" + uuid.uuid4().hex[:6]
    s, out["v31"] = raw_connect(host, 3, cid=cid, name="MQIsdp")
    out["v31_sub"] = raw_sub(s, "v31/t", 1, v=3)
    out["v31_pub"] = raw_pub(s, "v31/t", 1, v=3)
    time.sleep(1)
    conns = [c for c in mgmt(host, "GET", "/connections") if c.get("client_properties", {}).get("client_id") == cid]
    out["v31_mgmt"] = [(c.get("protocol"), sorted(c.get("client_properties", {}))) for c in conns]
    s.close()
    out["mqtt_level3"] = raw_connect(host, 3, name="MQTT")[1]
    out["mqisdp_level4"] = raw_connect(host, 4, name="MQIsdp")[1]
    out["level6"] = raw_connect(host, 6)[1]
    out["empty_v3_persistent"] = raw_connect(host, 3, cid="", clean=False, name="MQIsdp")[1]
    out["empty_v4_persistent"] = raw_connect(host, 4, cid="", clean=False)[1]
    out["empty_v31_clean"] = raw_connect(host, 3, cid="", name="MQIsdp")[1]
    out["empty_v5_persistent"] = connack_props(raw_connect(host, 5, cid="", clean=False)[1])
    return out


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
