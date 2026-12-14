"""RabbitMQ stream protocol (port 5552) differential scenarios: BunnyMQ
versus RabbitMQ 4.3, over raw frames. Messages are compared decoded (AMQP
1.0 sections), chunk boundaries only where publishing makes them
deterministic (one confirmed message per chunk)."""

import base64
import json
import os
import socket
import struct
import sys
import time
import urllib.request
import uuid
import zlib

import pika


# --- frames -------------------------------------------------------------

def s16(x):
    x = x.encode() if isinstance(x, str) else x
    return struct.pack(">h", len(x)) + x


def b32(x):
    return struct.pack(">i", len(x)) + x


def smap(d):
    return struct.pack(">i", len(d)) + b"".join(s16(k) + s16(v) for k, v in d.items())


def arr(items):
    return struct.pack(">i", len(items)) + b"".join(items)


class R:
    def __init__(self, b):
        self.b, self.i = b, 0

    def _unpack(self, fmt, n):
        v = struct.unpack_from(fmt, self.b, self.i)[0]
        self.i += n
        return v

    def u8(self): return self._unpack(">B", 1)
    def u16(self): return self._unpack(">H", 2)
    def u32(self): return self._unpack(">I", 4)
    def i32(self): return self._unpack(">i", 4)
    def u64(self): return self._unpack(">Q", 8)
    def i64(self): return self._unpack(">q", 8)

    def str(self):
        n = self._unpack(">h", 2)
        if n < 0:
            return None
        v = self.b[self.i:self.i + n].decode()
        self.i += n
        return v

    def strs(self): return [self.str() for _ in range(self.i32())]
    def map(self): return {self.str(): self.str() for _ in range(self.i32())}
    def rest(self): return self.b[self.i:]


class Conn:
    def __init__(self, host):
        self.host = host
        self.sock = socket.create_connection((host, 5552))
        self.buf, self.corr, self.pending = b"", 0, []

    def send(self, key, ver, body):
        payload = struct.pack(">HH", key, ver) + body
        try:
            self.sock.sendall(struct.pack(">I", len(payload)) + payload)
        except OSError:
            pass

    def frame(self, timeout):
        self.sock.settimeout(timeout)
        try:
            while len(self.buf) < 4 or len(self.buf) < 4 + struct.unpack_from(">I", self.buf)[0]:
                d = self.sock.recv(65536)
                if not d:
                    return "closed"
                self.buf += d
        except socket.timeout:
            return None
        except OSError:
            return "closed"
        n = struct.unpack_from(">I", self.buf)[0]
        f, self.buf = self.buf[4:4 + n], self.buf[4 + n:]
        key, ver = struct.unpack_from(">HH", f)
        return key, ver, R(f[4:])

    def wait(self, key, timeout=5):
        for i, f in enumerate(self.pending):
            if f[0] == key:
                return self.pending.pop(i)
        while True:
            f = self.frame(timeout)
            if f is None or f == "closed":
                return f
            if f[0] == key:
                return f
            self.pending.append(f)

    def req(self, key, body=b"", timeout=5):
        self.corr += 1
        self.send(key, 1, struct.pack(">I", self.corr) + body)
        f = self.wait(key | 0x8000, timeout)
        if isinstance(f, tuple):
            f[2].u32()
        return f

    def code(self, key, body=b""):
        f = self.req(key, body)
        return f[2].u16() if isinstance(f, tuple) else f

    def others(self, timeout=1.0):
        out, self.pending = self.pending, []
        while True:
            f = self.frame(timeout)
            if f is None:
                return out
            out.append(f)
            if f == "closed":
                return out

    def close(self):
        self.sock.close()


def handshake(c, user="guest", pw="guest", vhost="/"):
    out = {}
    f = c.req(0x11, smap({"product": "diff"}))
    out["peer"] = f[2].u16()
    props = f[2].map()
    out["peer_props"] = sorted(props)
    out["product"] = props.get("product")
    out["sasl"] = c.req(0x12)[2].u16()
    f = c.req(0x13, s16("PLAIN") + b32(b"\0" + user.encode() + b"\0" + pw.encode()))
    out["auth"] = f[2].u16()
    if out["auth"] != 1:
        out["after"] = [x if not isinstance(x, tuple) else hex(x[0]) for x in c.others(1)]
        return out
    t = c.wait(0x14)
    out["tune"] = [t[1], t[2].u32(), t[2].u32()]
    c.send(0x14, 1, struct.pack(">II", out["tune"][1], out["tune"][2]))
    f = c.req(0x15, s16(vhost), timeout=8)
    out["open"] = f[2].u16()
    if out["open"] == 1:
        p = f[2].map()
        out["open_props"] = {"host": p["advertised_host"] == c.host, "port": p["advertised_port"]}
    return out


def connect(host):
    c = Conn(host)
    handshake(c)
    return c


def name(prefix):
    return f"diff.sp.{prefix}.{uuid.uuid4().hex[:8]}"


def api(host, path):
    r = urllib.request.Request(f"http://{host}:15672/api{path}",
                               headers={"Authorization": "Basic " + base64.b64encode(b"guest:guest").decode()})
    return json.loads(urllib.request.urlopen(r).read())


def qpath(q):
    return "/queues/%2F/" + urllib.request.quote(q, safe="")


# --- AMQP 1.0 ------------------------------------------------------------

SECTIONS = {0x70: "header", 0x71: "delivery_annotations", 0x72: "annotations", 0x73: "properties",
            0x74: "application_properties", 0x75: "data", 0x76: "sequence", 0x77: "value", 0x78: "footer"}


def amqp_decode(b, i=0):
    c = b[i]
    i += 1
    if c == 0x00:
        desc, i = amqp_decode(b, i)
        val, i = amqp_decode(b, i)
        return ("described", desc, val), i
    fixed = {0x40: None, 0x41: True, 0x42: False, 0x43: 0, 0x44: 0, 0x45: []}
    if c in fixed:
        return fixed[c], i
    if c in (0x50, 0x52, 0x53, 0x56):
        v = b[i]
        return (bool(v) if c == 0x56 else v), i + 1
    if c in (0x51, 0x54, 0x55):
        return struct.unpack_from(">b", b, i)[0], i + 1
    sizes = {0x60: ">H", 0x61: ">h", 0x70: ">I", 0x71: ">i", 0x72: ">f", 0x73: ">I",
             0x80: ">Q", 0x81: ">q", 0x82: ">d", 0x83: ">q"}
    if c in sizes:
        v = struct.unpack_from(sizes[c], b, i)[0]
        return (("timestamp", v) if c == 0x83 else v), i + struct.calcsize(sizes[c])
    if c == 0x98:
        return ("uuid", b[i:i + 16].hex()), i + 16
    if c in (0xa0, 0xa1, 0xa3, 0xb0, 0xb1, 0xb3):
        if c < 0xb0:
            n, i = b[i], i + 1
        else:
            n, i = struct.unpack_from(">I", b, i)[0], i + 4
        v = b[i:i + n]
        i += n
        if c in (0xa0, 0xb0):
            return ("binary", v.hex()), i
        return (("symbol", v.decode()) if c in (0xa3, 0xb3) else v.decode()), i
    if c in (0xc0, 0xc1, 0xd0, 0xd1):
        if c < 0xd0:
            i += 1
            n, i = b[i], i + 1
        else:
            i += 4
            n, i = struct.unpack_from(">I", b, i)[0], i + 4
        items = []
        for _ in range(n):
            v, i = amqp_decode(b, i)
            items.append(v)
        if c in (0xc1, 0xd1):
            return {json.dumps(items[k], default=str): items[k + 1] for k in range(0, n, 2)}, i
        return items, i
    if c in (0xe0, 0xf0):
        if c == 0xe0:
            i += 1
            n, i = b[i], i + 1
        else:
            i += 4
            n, i = struct.unpack_from(">I", b, i)[0], i + 4
        ctor = b[i]
        items = []
        j = i
        for _ in range(n):
            v, k = amqp_decode(bytes([ctor]) + b[j + 1:], 0)
            items.append(v)
            j += k - 1
        return items, j + 1
    raise ValueError(f"unknown constructor {c:#x}")


def amqp_message(b):
    """Decodes a message into its sections; lists padded, so that trailing
    nulls do not count."""
    out, i = {}, 0
    try:
        while i < len(b):
            v, i = amqp_decode(b, i)
            sec = SECTIONS.get(v[1], hex(v[1]))
            val = v[2]
            if sec in ("header", "properties") and isinstance(val, list):
                val = val + [None] * ((5 if sec == "header" else 13) - len(val))
            out[sec] = val
    except Exception:
        return {"raw": b.hex()}
    return out


def chunk(f):
    k, ver, r = f
    out = {"sub": r.u8()}
    if ver >= 2:
        out["committed"] = r.u64()
    out["magic"] = r.u8()
    out["type"] = r.u8()
    entries = r.u16()
    r.u32()
    r.i64()
    r.u64()
    out["first"] = r.u64()
    crc = r.u32() & 0xffffffff
    dl = r.u32()
    r.u32()
    r.u8()
    r.i += 3
    data = r.rest()[:dl]
    out["crc"] = zlib.crc32(data) & 0xffffffff == crc
    msgs, i = [], 0
    for _ in range(entries):
        n = struct.unpack_from(">I", data, i)[0]
        msgs.append(data[i + 4:i + 4 + n])
        i += 4 + n
    out["messages"] = msgs
    return out


def data(body):
    body = body.encode() if isinstance(body, str) else body
    return b"\x00\x53\x75\xa0" + bytes([len(body)]) + body


def bodies(msgs):
    out = []
    for m in msgs:
        sec = amqp_message(m)
        d = sec.get("data")
        out.append(bytes.fromhex(d[1]).decode() if d else sec)
    return out


# --- helpers ---------------------------------------------------------------

def create(c, stream, args=None):
    return c.code(0x0d, s16(stream) + smap(args or {}))


def declare_publisher(c, pid, ref, stream):
    return c.code(0x01, struct.pack(">B", pid) + s16(ref) + s16(stream))


def publish(c, pid, msgs, version=1):
    """msgs: (publishing id, message bytes[, filter value])."""
    body = struct.pack(">Bi", pid, len(msgs))
    for m in msgs:
        body += struct.pack(">Q", m[0])
        if version >= 2:
            body += s16(m[2])
        body += b32(m[1])
    c.send(0x02, version, body)


def confirms(c, n, timeout=5):
    """Reads PublishConfirm and PublishError frames until n ids are settled."""
    got, errors = [], []
    end = time.time() + timeout
    while len(got) + len(errors) < n and time.time() < end:
        f = c.frame(0.5)
        if f == "closed":
            break
        if not isinstance(f, tuple):
            continue
        k, v, r = f
        if k == 0x03:
            r.u8()
            got += [r.u64() for _ in range(r.i32())]
        elif k == 0x04:
            r.u8()
            errors += [[r.u64(), r.u16()] for _ in range(r.i32())]
        else:
            c.pending.append(f)
    return sorted(got), errors


def publish_each(c, pid, items, version=1):
    """Publishes messages one by one, each confirmed: one chunk each."""
    for m in items:
        publish(c, pid, [m], version)
        confirms(c, 1)


def subscribe(c, sid, stream, spec=(3,), credit=10, props=None):
    kind = spec[0]
    off = struct.pack(">H", kind)
    if kind == 4:
        off += struct.pack(">Q", spec[1])
    elif kind == 5:
        off += struct.pack(">q", spec[1])
    return c.code(0x07, struct.pack(">B", sid) + s16(stream) + off + struct.pack(">H", credit) + smap(props or {}))


def deliveries(c, timeout=1.5):
    out, rest = [], []
    for f in c.others(timeout):
        if isinstance(f, tuple) and f[0] == 0x08:
            out.append(chunk(f))
        else:
            rest.append(f if not isinstance(f, tuple) else [hex(f[0]), f[2].rest().hex()])
    return out, rest


def summary(chunks):
    """Subscription, first offset and bodies of each chunk."""
    return [[ch["sub"], ch["first"], bodies(ch["messages"])] for ch in chunks]


def flat(chunks):
    """(offset, body) of every message, chunk boundaries ignored."""
    out = []
    for ch in chunks:
        for i, b in enumerate(bodies(ch["messages"])):
            out.append([ch["first"] + i, b])
    return out


# --- scenarios -------------------------------------------------------------

def scenario_handshake(host):
    c = Conn(host)
    out = handshake(c)
    c.close()
    out["bad_password"] = handshake(Conn(host), pw="wrong")
    out["bad_vhost"] = handshake(Conn(host), vhost="nope")
    c = Conn(host)
    c.corr += 1
    c.send(0x0f, 1, struct.pack(">I", 1) + arr([s16("x")]))
    out["before_auth"] = [x if not isinstance(x, tuple) else hex(x[0]) for x in c.others(1)]
    c = connect(host)
    c.send(0x77, 1, struct.pack(">I", 1))
    frames = c.others(1)
    out["unknown_command"] = [[hex(f[0]), f[2].u32() and f[2].u16(), f[2].str()] if isinstance(f, tuple) else f for f in frames]
    c = connect(host)
    out["close"] = c.code(0x16, struct.pack(">H", 1) + s16("bye"))
    out["after_close"] = c.frame(1)
    c = connect(host)
    c.corr += 1
    c.send(0x1b, 1, struct.pack(">I", c.corr) + arr([struct.pack(">HHH", 8, 1, 2)]))
    f = c.wait(0x801b)
    f[2].u32()
    code = f[2].u16()
    versions = [(f[2].u16(), f[2].u16(), f[2].u16()) for _ in range(f[2].i32())]
    out["command_versions"] = [code, versions]
    c.close()
    return out


def scenario_create_delete(host):
    c = connect(host)
    s = name("create")
    out = {
        "create": create(c, s),
        "again": create(c, s),
        "amq": create(c, "amq.sp"),
        "empty": create(c, ""),
        "args": create(c, s + ".args", {"max-length-bytes": "100000", "max-age": "1h", "stream-max-segment-size-bytes": "50000",
                                        "initial-cluster-size": "1", "queue-leader-locator": "client-local",
                                        "stream-filter-size-bytes": "32", "unknown": "x"}),
    }
    for label, args in [("seg_small", {"stream-max-segment-size-bytes": "4095"}), ("seg_min", {"stream-max-segment-size-bytes": "4096"}),
                        ("seg_big", {"stream-max-segment-size-bytes": "3000000001"}), ("ics", {"initial-cluster-size": "-1"}),
                        ("filter_small", {"stream-filter-size-bytes": "8"}), ("filter_big", {"stream-filter-size-bytes": "300"}),
                        ("locator", {"queue-leader-locator": "zzz"})]:
        out[label] = create(c, s + "." + label, args)
    c2 = connect(host)
    out["not_a_number"] = [create(c2, s + ".nan", {"max-length-bytes": "abc"}), c2.others(0.5) and "closed"]
    out["arguments"] = {k: api(host, qpath(s + k))["arguments"] for k in ("", ".args", ".seg_min")}
    q = api(host, qpath(s))
    out["queue"] = {k: q[k] for k in ("durable", "auto_delete", "exclusive", "type")}
    md = c.req(0x0f, arr([s16(s), s16("nope")]))[2]
    brokers = [(md.u16(), md.str() == host, md.u32()) for _ in range(md.i32())]
    # The order of the entries varies in RabbitMQ.
    streams = sorted((md.str() == s, md.u16(), md.u16(), md.i32()) for _ in range(md.i32()))
    out["metadata"] = [brokers, streams]
    md = c.req(0x0f, arr([s16("nope")]))[2]
    out["metadata_missing"] = [md.i32(), [(md.str(), md.u16(), md.u16(), md.i32()) for _ in range(md.i32())]]
    out["delete"] = c.code(0x0e, s16(s))
    out["delete_again"] = c.code(0x0e, s16(s))
    ch = pika.BlockingConnection(pika.ConnectionParameters(host)).channel()
    classic = name("classic")
    ch.queue_declare(classic, durable=True)
    out["delete_classic"] = c.code(0x0e, s16(classic))
    out["create_over_classic"] = create(c, classic)
    ch.queue_delete(classic)
    for suffix in (".args", ".seg_min"):
        c.code(0x0e, s16(s + suffix))
    c.close()
    return out


def scenario_publish_dedup(host):
    c = connect(host)
    s = name("pub")
    create(c, s)
    out = {
        "declare": declare_publisher(c, 1, "app", s),
        "same_id": declare_publisher(c, 1, "other", s),
        "same_ref": declare_publisher(c, 2, "app", s),
        "missing": declare_publisher(c, 3, "", "nope"),
        "no_ref": declare_publisher(c, 4, "", s),
        "seq_before": [c.req(0x05, s16("app") + s16(s))[2].u16()],
    }
    publish(c, 1, [(1, data("one")), (2, data("two")), (3, data("three"))])
    out["confirm_1"] = confirms(c, 3)
    publish(c, 1, [(2, data("two-again")), (4, data("four"))])
    out["confirm_dup"] = confirms(c, 2)
    publish(c, 4, [(7, data("noref-a")), (7, data("noref-b"))])
    out["confirm_noref"] = confirms(c, 2)
    publish(c, 9, [(1, data("nobody"))])
    out["unknown_publisher"] = confirms(c, 1)
    publish(c, 1, [(5, b"not amqp")])
    out["confirm_raw"] = confirms(c, 1)
    r = c.req(0x05, s16("app") + s16(s))[2]
    out["sequence"] = [r.u16(), r.u64()]
    r = c.req(0x05, s16("nobody") + s16(s))[2]
    out["sequence_unknown"] = [r.u16(), r.u64()]
    r = c.req(0x05, s16("app") + s16("nope"))[2]
    out["sequence_missing_stream"] = [r.u16(), r.u64()]
    out["delete_publisher"] = [c.code(0x06, struct.pack(">B", 1)), c.code(0x06, struct.pack(">B", 1))]
    out["subscribe"] = subscribe(c, 1, s, (1,), credit=100)
    chunks, rest = deliveries(c)
    out["messages"] = flat(chunks)
    out["chunks_ok"] = all(ch["crc"] and ch["magic"] == 0x50 and ch["type"] == 0 for ch in chunks)
    c.code(0x0e, s16(s))
    c.close()
    return out


def scenario_subscribe(host):
    c = connect(host)
    s = name("sub")
    create(c, s)
    declare_publisher(c, 1, "", s)
    publish_each(c, 1, [(i, data(f"m{i}")) for i in range(5)])
    out = {}
    # RabbitMQ may hold back live chunks from a subscription that used much
    # of its credit: these have plenty.
    for sid, label, spec, credit in [(1, "first", (1,), 100), (2, "last", (2,), 100), (3, "next", (3,), 100),
                                     (4, "offset_2", (4, 2), 100), (5, "offset_beyond", (4, 100), 100),
                                     (6, "timestamp_past", (5, 0), 100), (7, "timestamp_future", (5, int(time.time() * 1000) + 3600000), 100),
                                     (8, "credit_1", (1,), 1), (9, "credit_0", (1,), 0)]:
        code = subscribe(c, sid, s, spec, credit)
        chunks, _ = deliveries(c, 0.8)
        out[label] = [code, summary(chunks)]
    out["same_id"] = subscribe(c, 1, s)
    out["missing"] = subscribe(c, 20, "nope")
    out["sac_without_name"] = subscribe(c, 21, s, props={"single-active-consumer": "true"})
    out["properties"] = subscribe(c, 22, s, (1,), 100, props={"foo": "bar", "name": "n", "single-active-consumer": "false"})
    deliveries(c, 0.5)
    # Credit: more chunks for subscription 8; an unknown one is refused.
    c.send(0x09, 1, struct.pack(">BH", 8, 2))
    c.send(0x09, 1, struct.pack(">BH", 77, 1))
    chunks, rest = deliveries(c)
    out["credit"] = [summary(chunks), rest]
    out["unsubscribe"] = [c.code(0x0c, struct.pack(">B", 8)), c.code(0x0c, struct.pack(">B", 8))]
    # New messages reach the live subscriptions.
    publish_each(c, 1, [(9, data("live"))])
    chunks, _ = deliveries(c)
    out["live"] = sorted(summary(chunks))
    c2 = connect(host)
    out["bad_offset_type"] = [c2.code(0x07, struct.pack(">B", 1) + s16(s) + struct.pack(">H", 9) + struct.pack(">H", 1) + smap({}))]
    # Deliver version 2 carries the committed chunk id.
    c3 = connect(host)
    c3.corr += 1
    c3.send(0x1b, 1, struct.pack(">I", c3.corr) + arr([struct.pack(">HHH", 8, 1, 2)]))
    c3.wait(0x801b)
    subscribe(c3, 1, s, (2,), 1)
    chunks, _ = deliveries(c3)
    out["deliver_v2"] = [[ch["sub"], ch["first"], ch["committed"], bodies(ch["messages"])] for ch in chunks]
    # Deleting the stream tells subscribers and publishers.
    out["delete"] = c3.code(0x0e, s16(s))
    _, rest = deliveries(c, 1)
    out["metadata_update"] = [[f[0], bytes.fromhex(f[1])[:2].hex()] for f in rest]
    c.close()
    c3.close()
    return out


def scenario_offsets(host):
    c = connect(host)
    s = name("offsets")
    create(c, s)
    declare_publisher(c, 1, "", s)
    publish_each(c, 1, [(i, data(f"m{i}")) for i in range(3)])
    r = c.req(0x1c, s16(s))[2]
    out = {"stats": [r.u16(), {r.str(): r.i64() for _ in range(r.i32())}]}
    c.send(0x0a, 1, s16("app") + s16(s) + struct.pack(">Q", 1))
    time.sleep(0.5)
    r = c.req(0x0b, s16("app") + s16(s))[2]
    out["query"] = [r.u16(), r.u64()]
    r = c.req(0x0b, s16("other") + s16(s))[2]
    out["query_unknown"] = [r.u16(), r.u64()]
    r = c.req(0x0b, s16("app") + s16("nope"))[2]
    out["query_missing"] = [r.u16(), r.u64()]
    # Storing an offset uses up one: the next message gets the one after.
    r = c.req(0x1c, s16(s))[2]
    out["stats_after_store"] = [r.u16(), {r.str(): r.i64() for _ in range(r.i32())}]
    publish_each(c, 1, [(9, data("after"))])
    subscribe(c, 1, s, (1,), 100)
    chunks, _ = deliveries(c)
    out["messages"] = summary(chunks)
    r = c.req(0x1c, s16("nope"))[2]
    out["stats_missing"] = [r.u16(), r.i32()]
    c.code(0x0e, s16(s))
    c.close()
    return out


def resolve(c, stream, spec, props=None):
    kind = spec[0]
    off = struct.pack(">H", kind)
    if kind == 4:
        off += struct.pack(">Q", spec[1])
    elif kind == 5:
        off += struct.pack(">q", spec[1])
    f = c.req(0x1f, s16(stream) + off + smap(props or {}))
    if not isinstance(f, tuple):
        return f
    r = f[2]
    return [r.u16(), r.u16(), r.u64()]


def scenario_resolve_offset_spec(host):
    """ResolveOffsetSpec (command 31) on an empty stream, on a stream of three
    chunks (three messages, then one, then one), and on a missing one."""
    c = connect(host)
    s = name("resolve")
    create(c, s)
    now = int(time.time() * 1000)
    specs = {"first": (1,), "last": (2,), "next": (3,), "offset_0": (4, 0), "offset_1": (4, 1),
             "offset_3": (4, 3), "offset_4": (4, 4), "offset_beyond": (4, 50),
             "timestamp_past": (5, now - 3600000), "timestamp_future": (5, now + 3600000)}
    out = {"empty": {k: resolve(c, s, v) for k, v in specs.items()}}
    declare_publisher(c, 1, "", s)
    publish(c, 1, [(i, data(f"m{i}")) for i in range(3)])
    confirms(c, 3)
    publish_each(c, 1, [(3, data("m3")), (4, data("m4"))])
    time.sleep(0.5)
    out["chunks"] = {k: resolve(c, s, v) for k, v in specs.items()}
    out["chunk_selector_all"] = resolve(c, s, (2,), {"chunk_selector": "all"})
    out["missing"] = resolve(c, "nope-" + s, (1,))
    c.code(0x0e, s16(s))
    c.close()
    c = connect(host)
    c.send(0x1f, 1, struct.pack(">I", 1) + s16(s) + struct.pack(">H", 9))
    out["bad_type"] = [[hex(f[0]), f[2].b.hex()] if isinstance(f, tuple) else f
                       for f in c.others(1.0)]
    c.close()
    return out


def scenario_interop(host):
    """Messages published over AMQP 0-9-1 read over the stream protocol, and
    the other way round."""
    s = name("interop")
    pc = pika.BlockingConnection(pika.ConnectionParameters(host))
    ch = pc.channel()
    ch.queue_declare(s, durable=True, arguments={"x-queue-type": "stream"})
    ch.confirm_delivery()
    ch.basic_publish("", s, b"from-091", pika.BasicProperties(
        content_type="text/plain", content_encoding="gzip", headers={"h": 1, "s": "x", "x-custom": "c"}, delivery_mode=2,
        correlation_id="c1", message_id="m1", priority=3, timestamp=1700000000, expiration="60000", type="t",
        app_id="a", user_id="guest", reply_to="r"))
    ch.basic_publish("", s, b"plain-091")
    ch.exchange_declare(s + ".x", "direct")
    ch.queue_bind(s, s + ".x", "rk")
    ch.basic_publish(s + ".x", "rk", b"via-exchange")
    c = connect(host)
    declare_publisher(c, 1, "", s)
    msg = (b"\x00\x53\x70\xc0\x04\x02\x41\x50\x07"  # header: durable, priority 7
           b"\x00\x53\x73\xc0\x14\x04\xa1\x03mid\xa0\x05guest\x40\xa1\x04subj"  # properties
           b"\x00\x53\x74\xc1\x0a\x02\xa1\x03app\xa1\x02vv"  # application properties
           + data("from-stream"))
    publish_each(c, 1, [(1, msg), (2, data("bare"))])
    subscribe(c, 1, s, (1,), 100)
    chunks, _ = deliveries(c)
    out = {"stream_view": [[ch["first"] + i, amqp_message(m)] for ch in chunks for i, m in enumerate(ch["messages"])]}
    got = []
    ch2 = pc.channel()
    ch2.basic_qos(prefetch_count=100)
    for method, props, body in ch2.consume(s, arguments={"x-stream-offset": "first"}, inactivity_timeout=1):
        if method is None:
            break
        got.append([method.exchange == "" or method.exchange.replace(s, "<s>"), method.routing_key.replace(s, "<s>"),
                    props.content_type, props.headers, props.delivery_mode, props.message_id, props.correlation_id,
                    props.priority, props.expiration, props.user_id, props.type, props.app_id, body.decode(errors="replace")])
        ch2.basic_ack(method.delivery_tag)
    out["amqp091_view"] = got
    for m in out["stream_view"]:
        ann = m[1].get("annotations", {})
        for k in list(ann):
            if isinstance(ann[k], str):
                ann[k] = ann[k].replace(s, "<s>")
    ch.exchange_delete(s + ".x")
    ch.queue_delete(s)
    pc.close()
    c.close()
    return out


def scenario_filtering(host):
    c = connect(host)
    s = name("filter")
    create(c, s)
    declare_publisher(c, 1, "", s)
    publish_each(c, 1, [(1, data("red-1"), "red"), (2, data("blue-1"), "blue"), (3, data("none-1"), ""),
                        (4, data("red-2"), "red")], version=2)
    out = {}
    for sid, label, props in [(1, "red", {"filter.0": "red"}), (2, "red_unfiltered", {"filter.0": "red", "match-unfiltered": "true"}),
                              (3, "red_blue", {"filter.0": "red", "filter.1": "blue"}), (4, "green", {"filter.0": "green"}),
                              (5, "unfiltered_only", {"match-unfiltered": "true"})]:
        code = subscribe(c, sid, s, (1,), 100, props)
        chunks, _ = deliveries(c, 0.8)
        out[label] = [code, summary(chunks)]
    # The filter value of a Publish v2 frame is not an annotation of the
    # message: AMQP 0-9-1 consumers do not see it.
    pc = pika.BlockingConnection(pika.ConnectionParameters(host))
    ch = pc.channel()
    ch.basic_qos(prefetch_count=10)
    got = []
    for method, props, body in ch.consume(s, arguments={"x-stream-offset": "first", "x-stream-filter": "red"}, inactivity_timeout=1):
        if method is None:
            break
        got.append([body.decode(), sorted(props.headers or {})])
        ch.basic_ack(method.delivery_tag)
    out["amqp091_filter"] = got
    pc.close()
    c.code(0x0e, s16(s))
    c.close()
    return out


def scenario_super_stream(host):
    c = connect(host)
    ss = name("super")
    parts = [ss + "-0", ss + "-1", ss + "-2"]
    out = {
        "create": c.code(0x1d, s16(ss) + arr([s16(p) for p in parts]) + arr([s16("a"), s16("b"), s16("c")]) + smap({"max-age": "1h"})),
        "again": c.code(0x1d, s16(ss) + arr([s16(ss + "-9")]) + arr([s16("x")]) + smap({})),
        "mismatch": c.code(0x1d, s16(ss + "m") + arr([s16(ss + "m-0")]) + arr([s16("a"), s16("b")]) + smap({})),
        "existing_partition": c.code(0x1d, s16(ss + "p") + arr([s16(parts[0])]) + arr([s16("a")]) + smap({})),
        "amq": c.code(0x1d, s16("amq.super") + arr([s16(ss + "q-0")]) + arr([s16("a")]) + smap({})),
    }
    ex = api(host, "/exchanges/%2F/" + urllib.request.quote(ss, safe=""))
    out["exchange"] = {k: ex[k] for k in ("type", "durable", "auto_delete", "internal", "arguments")}
    binds = api(host, "/exchanges/%2F/" + urllib.request.quote(ss, safe="") + "/bindings/source")
    out["bindings"] = sorted([b["destination"].replace(ss, "<ss>"), b["routing_key"], b["arguments"]] for b in binds)
    out["partition_arguments"] = api(host, qpath(parts[1]))["arguments"]
    r = c.req(0x19, s16(ss))[2]
    out["partitions"] = [r.u16(), [p.replace(ss, "<ss>") for p in r.strs()]]
    r = c.req(0x19, s16("nope"))[2]
    out["partitions_missing"] = [r.u16(), r.strs()]
    for key in ("b", "z"):
        r = c.req(0x18, s16(key) + s16(ss))[2]
        out["route_" + key] = [r.u16(), [p.replace(ss, "<ss>") for p in r.strs()]]
    r = c.req(0x18, s16("a") + s16("nope"))[2]
    out["route_missing"] = [r.u16(), r.strs()]
    # Publishing to partitions and consuming one.
    declare_publisher(c, 1, "", parts[2])
    publish_each(c, 1, [(1, data("p2"))])
    subscribe(c, 1, parts[2], (1,), 10)
    chunks, _ = deliveries(c)
    out["partition_messages"] = summary(chunks)
    out["delete"] = c.code(0x1e, s16(ss))
    _, rest = deliveries(c)
    out["after_delete"] = [[f[0], f[1][:8]] for f in rest]
    out["delete_again"] = c.code(0x1e, s16(ss))
    out["left"] = [q["name"] for q in api(host, "/queues/%2F") if q["name"].startswith(ss)]
    c.close()
    return out


def scenario_management(host):
    """The rabbitmq_stream_management endpoints: publishers, consumers and
    connections, and stream subscriptions as queue consumers."""
    pub, sub = connect(host), connect(host)
    s = name("mgmt")
    create(pub, s)
    declare_publisher(pub, 1, "ref-a", s)
    declare_publisher(pub, 2, "", s)
    publish_each(pub, 1, [(i, data(f"m{i}")) for i in range(3)])
    subscribe(sub, 3, s, (1,), 10, {"x": "y"})
    subscribe(sub, 4, s, (1,), 5, {"single-active-consumer": "true", "name": "g"})
    subscribe(sub, 5, s, (1,), 5, {"single-active-consumer": "true", "name": "g"})
    answer_all = updates(sub)
    respond_updates(sub, answer_all, (1,))
    deliveries(sub, 1)
    time.sleep(6)  # RabbitMQ's management database refreshes every 5 seconds
    pubs = [p for p in api(host, "/stream/publishers/%2F") if p["queue"]["name"] == s]
    cons = [c for c in api(host, "/stream/consumers/%2F") if c["queue"]["name"] == s]
    out = {
        "publishers": sorted([[p["publisher_id"], p["reference"], p["published"], p["confirmed"], p["errored"],
                               p["queue"]["vhost"], sorted(p["connection_details"])] for p in pubs]),
        "consumers": sorted([[c["subscription_id"], c["consumed"], c["offset"], c["offset_lag"], c["active"],
                              c["activity_status"], c["properties"], sorted(c["connection_details"])] for c in cons]),
        "by_stream": len(api(host, "/stream/publishers/%2F/" + urllib.request.quote(s, safe=""))),
    }
    conn = urllib.request.quote(pubs[0]["connection_details"]["name"], safe="") if pubs else "none"
    info = api(host, "/stream/connections/%2F/" + conn)
    out["connection"] = [info.get("protocol"), info.get("user"), info.get("vhost")]
    out["connection_publishers"] = len(api(host, f"/stream/connections/%2F/{conn}/publishers"))
    out["connection_consumers"] = len(api(host, f"/stream/connections/%2F/{conn}/consumers"))
    q = api(host, qpath(s))
    out["queue"] = [q["consumers"], sorted([[d["consumer_tag"], d["active"], d["activity_status"], d["ack_required"],
                                             d["prefetch_count"]] for d in q["consumer_details"]]),
                    q["leader"] == q["node"], q["members"] == [q["node"]], q["segments"]]
    out["listed"] = any(c["name"] == pubs[0]["connection_details"]["name"] for c in api(host, "/stream/connections")) if pubs else None
    pub.code(0x0e, s16(s))
    pub.close()
    sub.close()
    return out


def answer(c, f, active, spec=(3,)):
    corr = f[2].u32()
    off = struct.pack(">H", spec[0]) + (struct.pack(">Q", spec[1]) if spec[0] == 4 else b"")
    c.send(0x801a, 1, struct.pack(">IH", corr, 1) + off)


def updates(c, timeout=1):
    out = []
    for f in c.others(timeout):
        if isinstance(f, tuple) and f[0] == 0x1a:
            corr, sid, active = f[2].u32(), f[2].u8(), f[2].u8()
            out.append(["update", sid, active, corr])
        elif isinstance(f, tuple) and f[0] == 0x08:
            ch = chunk(f)
            out.append(["deliver", ch["sub"], ch["first"], bodies(ch["messages"])])
        else:
            out.append(f if not isinstance(f, tuple) else hex(f[0]))
    return out


def respond_updates(c, frames, spec=(1,)):
    for u in frames:
        if u[0] == "update":
            off = struct.pack(">H", spec[0]) + (struct.pack(">Q", spec[1]) if spec[0] == 4 else b"")
            c.send(0x801a, 1, struct.pack(">IH", u[3], 1) + off)


def strip(frames):
    return [f[:3] if f[0] == "update" else f for f in frames]


def scenario_single_active_consumer(host):
    c0 = connect(host)
    s = name("sac")
    create(c0, s)
    declare_publisher(c0, 1, "", s)
    publish_each(c0, 1, [(i, data(f"m{i}")) for i in range(3)])
    sac = {"single-active-consumer": "true", "name": "app"}
    c1, c2 = connect(host), connect(host)
    out = {"sub_1": subscribe(c1, 1, s, (1,), 10, sac)}
    u1 = updates(c1)
    out["c1_updates"] = strip(u1)
    out["sub_2"] = subscribe(c2, 5, s, (1,), 10, sac)
    out["c2_before"] = strip(updates(c2))
    respond_updates(c1, u1, (4, 1))
    out["c1_after_answer"] = strip(updates(c1))
    out["unsubscribe_1"] = c1.code(0x0c, struct.pack(">B", 1))
    u2 = updates(c2)
    out["c2_updates"] = strip(u2)
    respond_updates(c2, u2, (2,))
    out["c2_after_answer"] = strip(updates(c2))

    # Super stream: partitions spread over the group's consumers.
    ss = name("ssac")
    parts = [ss + "-0", ss + "-1"]
    c0.code(0x1d, s16(ss) + arr([s16(p) for p in parts]) + arr([s16("0"), s16("1")]) + smap({}))
    props = {"single-active-consumer": "true", "name": "g", "super-stream": ss}
    a, b = connect(host), connect(host)
    subscribe(a, 1, parts[0], (3,), 10, props)
    subscribe(a, 2, parts[1], (3,), 10, props)
    ua = updates(a)
    out["super_a"] = sorted(strip(ua))
    respond_updates(a, ua, (3,))
    updates(a, 0.5)
    subscribe(b, 1, parts[0], (3,), 10, props)
    subscribe(b, 2, parts[1], (3,), 10, props)
    ua = updates(a)
    out["super_a_rebalance"] = sorted(strip(ua))
    out["super_b_before"] = strip(updates(b, 0.5))
    respond_updates(a, ua, (3,))
    out["super_b_after"] = strip(updates(b))
    c0.code(0x1e, s16(ss))
    c0.code(0x0e, s16(s))
    for c in (c0, c1, c2, a, b):
        c.close()
    return out



def event_norm(v, host):
    import re
    if isinstance(v, dict):
        return {k: ("<n>" if k in ("timestamp_in_ms", "connected_at", "peer_port") else event_norm(x, host))
                for k, x in sorted(v.items())}
    if isinstance(v, list):
        return [event_norm(x, host) for x in v]
    if isinstance(v, bytes):
        v = v.decode(errors="replace")
    if isinstance(v, str):
        v = re.sub(r"<[\w@.-]*\.\d+\.\d+>", "<pid>", v)
        v = v.replace(f"rabbit@{host}", "rabbit@<node>")
        v = re.sub(r"\d+\.\d+\.\d+\.\d+:\d+", "<addr>", v)
        v = re.sub(r"^\{\d+(,\d+){7}\}$", "<ip>", v)
        v = re.sub(r"diff\.sp\.events\.[0-9a-f]{8}", "<stream>", v)
    return v


def scenario_events(host):
    """The event exchange's events about a stream protocol connection."""
    lc = pika.BlockingConnection(pika.ConnectionParameters(host))
    lch = lc.channel()
    q = lch.queue_declare("", exclusive=True).method.queue
    lch.queue_bind(q, "amq.rabbitmq.event", "#")
    time.sleep(0.5)
    while lch.basic_get(q, auto_ack=True)[0]:
        pass
    st = name("events")
    c = connect(host)
    create(c, st)
    subscribe(c, 1, st)
    c.code(0x0c, struct.pack(">B", 1))
    subscribe(c, 2, st, props={"name": "ref"})
    c.close()
    time.sleep(1)
    c = connect(host)
    c.code(0x0e, s16(st))
    c.close()
    time.sleep(1)
    events = []
    while True:
        m, p, b = lch.basic_get(q, auto_ack=True)
        if not m:
            break
        events.append(json.dumps({"key": m.routing_key, "headers": event_norm(p.headers or {}, host)}, sort_keys=True))
    lc.close()
    return sorted(events)


SCENARIOS = [v for k, v in sorted(globals().items()) if k.startswith("scenario_")]
if len(sys.argv) > 1:
    SCENARIOS = [s for s in SCENARIOS if any(a in s.__name__ for a in sys.argv[1:])]


def jsonable(v):
    return json.loads(json.dumps(v, default=str))


hosts = [h for h in (os.environ.get("BROKER_A"), os.environ.get("BROKER_B")) if h]
failures = []
for scenario in SCENARIOS:
    results = []
    for host in hosts:
        try:
            results.append(jsonable(scenario(host)))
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
        raise SystemExit(f"stream protocol differential mismatches: {', '.join(failures)}")
    print(f"stream-proto-diff: ok ({len(SCENARIOS)} scenarios)")
