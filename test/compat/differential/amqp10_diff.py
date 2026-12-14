"""AMQP 1.0 differential scenarios: BunnyMQ versus RabbitMQ 4.3 through
RabbitMQ's AMQP 1.0 Python client (rabbitmq-amqp-python-client)."""

import os
import sys
import time
import uuid

from rabbitmq_amqp_python_client import Environment
from rabbitmq_amqp_python_client.management import Management
from rabbitmq_amqp_python_client.qpid.proton import Message
from rabbitmq_amqp_python_client.qpid.proton._data import symbol
from rabbitmq_amqp_python_client.qpid.proton.utils import BlockingConnection, LinkDetached, SendException
from rabbitmq_amqp_python_client.qpid.proton._delivery import Delivery


def name(prefix):
    return f"diff.{prefix}.{uuid.uuid4().hex[:8]}"


def blocking(host, vhost=None):
    url = f"amqp://guest:guest@{host}:5672/"
    if vhost:
        return BlockingConnection(url, virtual_host=vhost)
    return BlockingConnection(url)


class Mgmt:
    def __init__(self, host):
        self.conn = blocking(host)
        self.m = Management(self.conn)
        self.m.open()

    def req(self, method, path, body=None):
        mid = str(uuid.uuid4())
        self.m._sender.send(Message(id=mid, body=body, inferred=False, reply_to="$me", address=path,
                                    subject=method, durable=False))
        msg = self.m._receiver.receive()
        assert msg.correlation_id == mid, (msg.correlation_id, mid)
        return [msg.subject, norm(msg.body), msg.application_properties]

    def close(self):
        self.m.close()
        self.conn.close()


def norm(v):
    """Normalizes node names and random names in a response body."""
    if isinstance(v, dict):
        out = {}
        for k, x in sorted(v.items(), key=lambda kv: str(kv[0])):
            if k in ("leader",):
                out[str(k)] = "<node>"
            elif k == "replicas":
                out[str(k)] = ["<node>" for _ in x]
            else:
                out[str(k)] = norm(x)
        return out
    if isinstance(v, list):
        out = [norm(x) for x in v]
        if out and all(isinstance(x, dict) and "location" in x for x in out):
            # RabbitMQ lists bindings in no particular order.
            out.sort(key=lambda x: x["location"] + str(x.get("arguments")))
        return out
    if isinstance(v, str):
        import re
        v = re.sub(r"diff\.[a-z0-9]+\.[0-9a-f]{8}", "<name>", v)
        # Binding argument hashes: RabbitMQ uses erlang:phash2, BunnyMQ
        # another 32-bit hash of the same shape.
        v = re.sub(r";args=[0-9A-Za-z_-]{6}$", ";args=<hash>", v)
        return re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>", v)
    if isinstance(v, (bytes, memoryview)):
        return bytes(v)
    if type(v).__name__ == "timestamp":
        return "<time>"
    if type(v).__name__ == "Array":
        return ["array", str(v.type), [norm(x) for x in v.elements]]
    return v


def scenario_open(host):
    c = blocking(host)
    pc = c.conn
    props = pc.remote_properties or {}
    out = {
        "keys": sorted(str(k) for k in props),
        "product": props.get(symbol("product")),
        "offered": sorted(str(x) for x in (pc.remote_offered_capabilities or [])),
        "max_frame": pc.transport.remote_max_frame_size,
        "channel_max": pc.transport.remote_channel_max,
        "idle": pc.transport.remote_idle_timeout,
    }
    c.close()
    return out


def scenario_client_connection(host):
    env = Environment(f"amqp://guest:guest@{host}:5672/")
    conn = env.connection()
    conn.dial()
    m = conn.management()
    q = name("cq")
    from rabbitmq_amqp_python_client import QuorumQueueSpecification, ClassicQueueSpecification
    m.declare_queue(ClassicQueueSpecification(name=q))
    info = m.queue_info(q)
    out = [info.name == q, info.is_durable, info.queue_type.value, info.message_count, info.consumer_count]
    m.delete_queue(q)
    m.close()
    conn.close()
    env.close()
    return out


def scenario_queue_management(host):
    m = Mgmt(host)
    q = name("q")
    p = "/queues/" + q
    out = {}
    out["declare"] = m.req("PUT", p, {"durable": True, "exclusive": False, "auto_delete": False, "arguments": {"x-queue-type": "classic", "x-max-length": 10}})
    out["redeclare"] = m.req("PUT", p, {"durable": True, "exclusive": False, "auto_delete": False, "arguments": {"x-queue-type": "classic", "x-max-length": 10}})
    out["inequivalent"] = m.req("PUT", p, {"durable": True, "arguments": {"x-queue-type": "classic", "x-max-length": 20}})
    out["defaults"] = m.req("PUT", "/queues/" + name("q"), {})
    out["get"] = m.req("GET", p)
    out["get_missing"] = m.req("GET", "/queues/" + name("missing"))
    out["purge"] = m.req("DELETE", p + "/messages")
    out["purge_missing"] = m.req("DELETE", "/queues/" + name("missing") + "/messages")
    out["delete"] = m.req("DELETE", p)
    out["delete_missing"] = m.req("DELETE", "/queues/" + name("missing"))
    out["reserved"] = m.req("PUT", "/queues/amq.foo", {})
    out["empty"] = m.req("PUT", "/queues/", {})
    out["bad_prop"] = m.req("PUT", "/queues/" + name("q"), {"durable": True, "foo": 1})
    qq = name("qq")
    out["quorum"] = m.req("PUT", "/queues/" + qq, {"arguments": {"x-queue-type": "quorum"}})
    m.req("DELETE", "/queues/" + qq)
    enc = "diff q/" + uuid.uuid4().hex[:6]
    from urllib.parse import quote
    out["encoded"] = m.req("PUT", "/queues/" + quote(enc, safe=""), {})[0]
    out["encoded_get"] = m.req("GET", "/queues/" + quote(enc, safe=""))[1]["name"] == enc
    m.req("DELETE", "/queues/" + quote(enc, safe=""))
    m.close()
    return out


def scenario_exchange_management(host):
    m = Mgmt(host)
    x = name("x")
    p = "/exchanges/" + x
    out = {}
    out["declare"] = m.req("PUT", p, {"type": "topic", "durable": True, "auto_delete": False, "internal": False, "arguments": {}})
    out["redeclare"] = m.req("PUT", p, {"type": "topic", "durable": True})
    out["inequivalent"] = m.req("PUT", p, {"type": "direct", "durable": True})
    out["bad_type"] = m.req("PUT", "/exchanges/" + name("x"), {"type": "foo"})
    out["default"] = m.req("PUT", "/exchanges/", {"type": "direct"})
    out["reserved"] = m.req("PUT", "/exchanges/amq.foo", {"type": "direct"})
    out["redeclare_builtin"] = m.req("PUT", "/exchanges/amq.direct", {"type": "direct"})
    out["delete"] = m.req("DELETE", p)
    out["delete_missing"] = m.req("DELETE", p)
    out["delete_builtin"] = m.req("DELETE", "/exchanges/amq.direct")
    m.close()
    return out


def scenario_binding_management(host):
    m = Mgmt(host)
    x, x2, q = name("x"), name("x"), name("q")
    m.req("PUT", "/exchanges/" + x, {"type": "direct"})
    m.req("PUT", "/exchanges/" + x2, {"type": "fanout"})
    m.req("PUT", "/queues/" + q, {})
    out = {}
    out["bind"] = m.req("POST", "/bindings", {"source": x, "destination_queue": q, "binding_key": "k", "arguments": {}})
    out["bind_args"] = m.req("POST", "/bindings", {"source": x, "destination_queue": q, "binding_key": "k", "arguments": {"a": 1}})
    out["bind_x"] = m.req("POST", "/bindings", {"source": x, "destination_exchange": x2, "binding_key": "", "arguments": {}})
    out["bind_missing"] = m.req("POST", "/bindings", {"source": x, "destination_queue": name("nope"), "binding_key": "k", "arguments": {}})
    out["bind_default"] = m.req("POST", "/bindings", {"source": "", "destination_queue": q, "binding_key": "k", "arguments": {}})
    out["list"] = m.req("GET", f"/bindings?src={x}&dstq={q}&key=k")
    out["list_x"] = m.req("GET", f"/bindings?src={x}&dste={x2}&key=")
    out["list_bad"] = m.req("GET", f"/bindings?src={x}&key=k")
    out["unbind"] = m.req("DELETE", f"/bindings/src={x};dstq={q};key=k;args=")
    out["unbind_again"] = m.req("DELETE", f"/bindings/src={x};dstq={q};key=k;args=")
    out["list_after"] = m.req("GET", f"/bindings?src={x}&dstq={q}&key=k")
    out["unbind_bad"] = m.req("DELETE", "/bindings/garbage")
    for p in ["/queues/" + q, "/exchanges/" + x, "/exchanges/" + x2]:
        m.req("DELETE", p)
    m.close()
    return out


def scenario_unknown_request(host):
    """An unknown management request ends the session, as in RabbitMQ."""
    c = BlockingConnection(f"amqp://guest:guest@{host}:5672/", timeout=3)
    m = Management(c)
    m.open()
    try:
        m._request(str(uuid.uuid4()), None, "/foo", "GET", [200])
        out = "answered"
    except Exception as e:
        out = type(e).__name__
    try:
        c.close()
    except Exception as e:
        out += "/" + type(e).__name__
    return out


def outcome(d):
    return {Delivery.ACCEPTED: "accepted", Delivery.RELEASED: "released", Delivery.REJECTED: "rejected",
            Delivery.MODIFIED: "modified"}.get(d.remote_state, str(d.remote_state))


def send(sender, msg):
    try:
        d = sender.send(msg, error_states=[])
        state = outcome(d)
        if d.remote_state == Delivery.REJECTED and d.remote.condition:
            return [state, d.remote.condition.name, norm(d.remote.condition.description)]
        return state
    except SendException as e:
        return "send-exception"
    except LinkDetached as e:
        return ["detached", e.condition, norm(str(e).split("closed due to: ")[-1])]


def scenario_publish_outcomes(host):
    m = Mgmt(host)
    q, x = name("q"), name("x")
    m.req("PUT", "/queues/" + q, {"arguments": {"x-max-length": 1, "x-overflow": "reject-publish"}})
    m.req("PUT", "/exchanges/" + x, {"type": "direct"})
    m.req("POST", "/bindings", {"source": x, "destination_queue": q, "binding_key": "k", "arguments": {}})
    c = blocking(host)
    out = {}
    s = c.create_sender("/queues/" + q)
    out["to_queue"] = send(s, Message(body=b"one"))
    out["queue_full"] = send(s, Message(body=b"two"))
    m.req("DELETE", f"/queues/{q}/messages")
    s2 = c.create_sender(f"/exchanges/{x}/k")
    out["to_exchange_key"] = send(s2, Message(body=b"three"))
    s3 = c.create_sender(f"/exchanges/{x}/nobody")
    out["unroutable"] = send(s3, Message(body=b"four"))
    s4 = c.create_sender(f"/exchanges/{x}")
    out["exchange_subject"] = send(s4, Message(body=b"five", subject="k"))
    anon = c.create_sender(None)
    m.req("DELETE", f"/queues/{q}/messages")
    out["anon_to_queue"] = send(anon, Message(body=b"six", address="/queues/" + q))
    out["anon_missing_exchange"] = send(anon, Message(body=b"seven", address="/exchanges/" + name("nope")))
    out["anon_no_to"] = send(anon, Message(body=b"eight"))
    out["anon_bad_to"] = send(anon, Message(body=b"nine", address="garbage"))
    out["count"] = m.req("GET", "/queues/" + q)[1]["message_count"]
    for label, addr in [("missing_queue", "/queues/" + name("nope")), ("missing_exchange", "/exchanges/" + name("nope")),
                        ("default_exchange", "/exchanges/amq.default"), ("bad_v2", "/exchanges/a/b/c")]:
        try:
            c.create_sender(addr)
            out[label] = "attached"
        except LinkDetached as e:
            out[label] = [e.condition, norm(str(e).split("closed due to: ")[-1])]
        except Exception as e:
            out[label] = [type(e).__name__, norm(str(e))]
    try:
        c.close()
    except Exception:
        pass
    for p in ["/queues/" + q, "/exchanges/" + x]:
        m.req("DELETE", p)
    m.close()
    return out


def describe(msg):
    return {
        "body": norm(msg.body), "user_id": norm(msg.user_id), "group_id": msg.group_id,
        "creation_time": msg.creation_time, "expiry_time": msg.expiry_time, "content_encoding": msg.content_encoding, "id": msg.id, "correlation_id": msg.correlation_id, "subject": msg.subject,
        "content_type": msg.content_type, "reply_to": msg.reply_to, "durable": msg.durable,
        "priority": msg.priority, "ttl": msg.ttl, "first_acquirer": msg.first_acquirer,
        "delivery_count": msg.delivery_count, "properties": msg.application_properties,
        "annotations": norm({str(k): v for k, v in (msg.annotations or {}).items()}),
        "address": norm(msg.address),
    }


def consume_once(host, settle, queue_args=None):
    """Publishes one message, settles its delivery with settle and returns
    what is delivered next and the dead-letter queue."""
    m = Mgmt(host)
    q, dlq = name("q"), name("dlq")
    m.req("PUT", "/queues/" + dlq, {})
    args = {"x-dead-letter-exchange": "", "x-dead-letter-routing-key": dlq}
    args.update(queue_args or {})
    m.req("PUT", "/queues/" + q, {"arguments": args})
    c = blocking(host)
    s = c.create_sender("/queues/" + q)
    send(s, Message(body=b"payload", id="id1", subject="subj", content_type="text/plain", durable=True,
                    priority=3, application_properties={"k": 1, "s": "v"}))
    r = c.create_receiver("/queues/" + q, credit=1)
    out = {"first": describe(r.receive(timeout=5))}
    settle(r)
    time.sleep(0.3)
    try:
        out["next"] = describe(r.receive(timeout=1))
        r.accept()
    except Exception as e:
        out["next"] = type(e).__name__
    r.close()
    r2 = c.create_receiver("/queues/" + dlq, credit=1)
    try:
        out["dead"] = describe(r2.receive(timeout=1))
        r2.accept()
    except Exception as e:
        out["dead"] = type(e).__name__
    r2.close()
    c.close()
    for p in ["/queues/" + q, "/queues/" + dlq]:
        m.req("DELETE", p)
    m.close()
    return out


def scenario_consume_released(host):
    return consume_once(host, lambda r: r.release())


def scenario_consume_modified(host):
    return consume_once(host, lambda r: r.release(delivered=True))


def scenario_consume_rejected(host):
    return consume_once(host, lambda r: r.reject())


def scenario_consume_quorum_modified(host):
    return consume_once(host, lambda r: r.release(delivered=True), {"x-queue-type": "quorum"})


def scenario_consume_quorum_released(host):
    return consume_once(host, lambda r: r.release(), {"x-queue-type": "quorum"})


def scenario_consume_errors(host):
    c = blocking(host)
    out = {}
    for label, addr in [("missing", "/queues/" + name("nope")), ("exchange_source", "/exchanges/amq.direct"),
                        ("v1_queue", "/queue/diff.v1.fixed")]:
        try:
            r = c.create_receiver(addr)
            out[label] = "attached"
            r.close()
        except LinkDetached as e:
            out[label] = [e.condition, norm(str(e).split("closed due to: ")[-1])]
        except Exception as e:
            out[label] = [type(e).__name__, norm(str(e))]
    try:
        c.close()
    except Exception:
        pass
    return out


def scenario_detach_requeues(host):
    m = Mgmt(host)
    q = name("q")
    m.req("PUT", "/queues/" + q, {})
    c = blocking(host)
    s = c.create_sender("/queues/" + q)
    for i in range(3):
        send(s, Message(body=f"m{i}".encode()))
    r = c.create_receiver("/queues/" + q, credit=3)
    got = len([r.receive(timeout=5) for _ in range(3)])
    info_while = m.req("GET", "/queues/" + q)[1]
    r.close()
    time.sleep(0.3)
    info_after = m.req("GET", "/queues/" + q)[1]
    c.close()
    m.req("DELETE", "/queues/" + q)
    m.close()
    return [got, info_while["message_count"], info_while["consumer_count"], info_after["message_count"], info_after["consumer_count"]]


def scenario_amqp091_interop(host):
    import pika
    m = Mgmt(host)
    q = name("q")
    m.req("PUT", "/queues/" + q, {})
    pc = pika.BlockingConnection(pika.URLParameters(f"amqp://guest:guest@{host}:5672/%2F"))
    ch = pc.channel()
    ch.basic_publish("", q, b"from091", pika.BasicProperties(
        content_type="application/json", message_id="mid", correlation_id="cid", delivery_mode=2,
        priority=2, headers={"h1": "v", "h2": 5, "h3": True}, reply_to="rt", type="tp", app_id="app", timestamp=1700000000))
    c = blocking(host)
    r = c.create_receiver("/queues/" + q, credit=1)
    out = {"to10": describe(r.receive(timeout=5))}
    r.accept()
    # The client grants new credit after receive(); detach the receiver so
    # the next message is left for basic.get.
    r.close()
    s = c.create_sender("/queues/" + q)
    send(s, Message(body=b"from10", id="mid10", correlation_id="cid10", subject="sub", content_type="text/plain",
                    reply_to="/queues/rt", durable=True, priority=4, application_properties={"a": "b", "n": 7, "f": 1.5, "t": True}))
    for _ in range(50):
        meth, props, body = ch.basic_get(q, auto_ack=True)
        if meth is not None:
            break
        time.sleep(0.1)
    out["to091"] = [body, props.content_type, props.message_id, props.correlation_id, props.delivery_mode,
                    props.priority, props.headers, props.reply_to, props.type, meth.exchange, norm(meth.routing_key)]
    pc.close()
    c.close()
    m.req("DELETE", "/queues/" + q)
    m.close()
    return out


def scenario_large_message(host):
    """A message larger than the max frame size travels in several frames."""
    m = Mgmt(host)
    q = name("q")
    m.req("PUT", "/queues/" + q, {})
    c = blocking(host)
    s = c.create_sender("/queues/" + q)
    body = bytes(range(256)) * 1200
    out = [send(s, Message(body=body))]
    r = c.create_receiver("/queues/" + q, credit=1)
    got = r.receive(timeout=5)
    r.accept()
    out.append(bytes(got.body) == body)
    c.close()
    m.req("DELETE", "/queues/" + q)
    m.close()
    return out


def scenario_settled(host):
    """Pre-settled publishing and consuming (at most once)."""
    from rabbitmq_amqp_python_client.qpid.proton.reactor import AtMostOnce
    m = Mgmt(host)
    q = name("q")
    m.req("PUT", "/queues/" + q, {})
    c = blocking(host)
    s = c.create_sender("/queues/" + q, options=AtMostOnce())
    for i in range(5):
        s.send(Message(body=f"m{i}".encode()))
    time.sleep(0.3)
    out = [m.req("GET", "/queues/" + q)[1]["message_count"]]
    r = c.create_receiver("/queues/" + q, credit=5, options=AtMostOnce())
    out.append(len([r.receive(timeout=5) for _ in range(5)]))
    time.sleep(0.3)
    info = m.req("GET", "/queues/" + q)[1]
    out += [info["message_count"], info["consumer_count"]]
    c.close()
    m.req("DELETE", "/queues/" + q)
    m.close()
    return out


def scenario_anonymous(host):
    """SASL ANONYMOUS logs in as anonymous_login_user (guest)."""
    try:
        c = BlockingConnection(f"amqp://{host}:5672/", allowed_mechs="ANONYMOUS")
        m = Management(c)
        m.open()
        q = name("q")
        out = m._request(str(uuid.uuid4()), {}, "/queues/" + q, "PUT", [201]).subject
        m._request(str(uuid.uuid4()), None, "/queues/" + q, "DELETE", [200])
        m.close()
        c.close()
    except Exception as e:
        out = type(e).__name__
    return out


def terminus_info(t):
    """A terminus as [address with its generated name masked, durability,
    expiry policy, timeout, dynamic, distribution mode, capabilities, dynamic
    node properties]."""
    import re
    addr = t.address
    if addr:
        addr = re.sub(r"amq\.dyn-.*", "amq.dyn-<name>", addr)
        addr = re.sub(r"amq\.rabbitmq\.reply-to\..*", "amq.rabbitmq.reply-to.<name>", addr)
    def obj(d):
        d.rewind()
        return norm(d.get_object()) if d.next() else None

    return [addr, t.durability, str(t.expiry_policy), t.timeout, t.dynamic, str(t.distribution_mode),
            obj(t.capabilities), obj(t.properties)]


def scenario_dynamic(host):
    """Dynamic sources and targets: temporary-queue and
    rabbitmq:volatile-queue capabilities, the generated address, the queue
    behind it and its deletion on detach."""
    from rabbitmq_amqp_python_client.qpid.proton.reactor import LinkOption

    from rabbitmq_amqp_python_client.qpid.proton import Terminus

    class Caps(LinkOption):
        def __init__(self, caps, settled=False, target=False, expiry=None):
            self.caps, self.settled, self.target, self.expiry = caps, settled, target, expiry

        def apply(self, link):
            t = link.target if self.target else link.source
            if self.target:
                t.address = None
                t.dynamic = True
            if self.expiry is not None:
                t.expiry_policy = self.expiry
            t.capabilities.put_array(False, 21)  # symbol array
            t.capabilities.enter()
            for c in self.caps:
                t.capabilities.put_symbol(c)
            t.capabilities.exit()
            if self.settled:
                link.snd_settle_mode = 1  # settled

    out = {}

    def queues():
        import base64, json, urllib.request
        req = urllib.request.Request(f"http://{host}:15672/api/queues")
        req.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
        time.sleep(6)  # the management API's statistics interval
        return sorted([q["name"].split("-")[0], q.get("exclusive"), q.get("durable"), q.get("auto_delete")]
                      for q in json.load(urllib.request.urlopen(req)) if q["name"].startswith("amq.dyn"))

    c = blocking(host)
    try:
        r = c.create_receiver(None, credit=10, dynamic=True, options=Caps(["temporary-queue"]))
        out["temporary_source"] = terminus_info(r.link.remote_source)
        addr = r.link.remote_source.address
        out["temporary_queues"] = queues()
        s = c.create_sender(addr)
        send(s, Message(body="to-temp"))
        out["temporary_received"] = norm(r.receive(timeout=5).body)
        r.accept()
        s.close()
        r.close()
        time.sleep(0.5)
        out["temporary_after_detach"] = queues()
    except Exception as e:
        out["temporary_error"] = norm(str(e))
    c.close()

    c = blocking(host)
    try:
        r = c.create_receiver(None, credit=10, dynamic=True, options=Caps(["rabbitmq:volatile-queue"], settled=True, expiry=Terminus.EXPIRE_WITH_LINK))
        out["volatile_source"] = terminus_info(r.link.remote_source)
        addr = r.link.remote_source.address
        s = c.create_sender(None)
        out["volatile_sent"] = send(s, Message(body="to-volatile", address=addr))
        out["volatile_received"] = norm(r.receive(timeout=5).body)
        try:
            s2 = c.create_sender(addr)
            out["volatile_attach_target"] = "attached"
            s2.close()
        except Exception as e:
            import re
            out["volatile_attach_target"] = re.sub(r"reply-to\.[^']*'", "reply-to.<name>'",
                                                   norm(str(e.args[0]).split("closed due to: ")[-1]))
        s.close()
        r.close()
    except Exception as e:
        out["volatile_error"] = norm(str(e))
    c.close()

    for label, opts in [("volatile_unsettled", Caps(["rabbitmq:volatile-queue"], expiry=Terminus.EXPIRE_WITH_LINK)),
                        ("volatile_session_end", Caps(["rabbitmq:volatile-queue"], settled=True)), ("no_caps", None)]:
        c = blocking(host)
        try:
            r = c.create_receiver(None, credit=10, dynamic=True, options=opts)
            out[label] = terminus_info(r.link.remote_source)
        except Exception as e:
            out[label] = ["refused", norm(str(e.args[0]).split("closed due to: ")[-1])]
        c.close()

    c = blocking(host)
    try:
        s = c.create_sender(None, options=Caps(["temporary-queue"], target=True))
        out["temporary_target"] = terminus_info(s.link.remote_target)
        addr = s.link.remote_target.address
        send(s, Message(body="via-dynamic-target"))
        r = c.create_receiver(addr, credit=10)
        out["target_received"] = norm(r.receive(timeout=5).body)
        r.accept()
        r.close()
        s.close()
        time.sleep(0.5)
        out["target_after_detach"] = queues()
    except Exception as e:
        out["target_error"] = norm(str(e))
    c.close()
    return out


def unview(v):
    """Replaces memoryviews by bytes, keeping the types of keys and values
    (symbols stay symbols) for a repr."""
    from rabbitmq_amqp_python_client.qpid.proton import Described
    if isinstance(v, memoryview):
        return bytes(v)
    if isinstance(v, dict):
        return {k: unview(x) for k, x in v.items()}
    if isinstance(v, Described):
        return Described(v.descriptor, unview(v.value))
    return v


def scenario_property_filters(host):
    """AMQP property filter expressions: properties and application
    properties of stream messages, string prefixes and suffixes, numbers of
    other types, invalid expressions, the filter set echoed at attach and a
    classic queue, which does not filter."""
    from rabbitmq_amqp_python_client.qpid.proton import Described
    from rabbitmq_amqp_python_client.qpid.proton._data import ulong, uint, timestamp
    from rabbitmq_amqp_python_client.qpid.proton.reactor import Filter
    import pika

    def prop(**kv):
        return Described(symbol("amqp:properties-filter"), {symbol(k.replace("_", "-")): v for k, v in kv.items()})

    def app(d):
        return Described(symbol("amqp:application-properties-filter"), d)

    def first():
        return Described(symbol("rabbitmq:stream-offset-spec"), "first")

    def take(q, filters, n=8):
        c = blocking(host)
        try:
            r = c.create_receiver("/queues/" + q, credit=20, options=Filter(filters))
        except Exception as e:
            c.close()
            return ["refused", norm(str(e.args[0]).split("closed due to: ")[-1])]
        src = r.link.remote_source
        src.filter.rewind()
        echo = repr(unview(src.filter.get_object())) if src.filter.next() else None
        got = []
        try:
            for _ in range(n):
                msg = r.receive(timeout=1.5)
                got.append(norm(msg.body))
                r.accept()
        except Exception as e:
            got.append(type(e).__name__)
        r.close()
        c.close()
        return {"echo": echo, "dist": str(src.distribution_mode), "got": got}

    m = Mgmt(host)
    q, cq = name("pf"), name("pfc")
    m.req("PUT", "/queues/" + q, {"arguments": {"x-queue-type": "stream"}})
    m.req("PUT", "/queues/" + cq, {"durable": True})
    m.close()
    c = blocking(host)
    for dest in (q, cq):
        s = c.create_sender("/queues/" + dest)
        send(s, Message(body="a", subject="order.created", id=ulong(7), correlation_id="c-1", content_type="text/plain",
                        group_id="g1", group_sequence=3, application_properties={"k": 1, "s": "red-apple", "b": True}))
        send(s, Message(body="b", subject="order.deleted", id="m-2", reply_to="/queues/x", user_id=b"guest",
                        creation_time=1700000000.0, application_properties={"k": 2.0, "s": "green-apple"}))
        send(s, Message(body="c", subject="invoice.created", application_properties={"k": 1, "s": "&weird"}))
        s.close()
    c.close()
    pc = pika.BlockingConnection(pika.ConnectionParameters(host))
    ch = pc.channel()
    ch.basic_publish("", q, b"d", pika.BasicProperties(message_id="m-4", correlation_id="c-1", type="t",
                                                       headers={"k": 1, "s": "red-cherry"}))
    pc.close()
    time.sleep(0.5)
    out = {
        "subject": take(q, {symbol("o"): first(), symbol("p"): prop(subject="order.created")}),
        "subject_prefix": take(q, {symbol("o"): first(), symbol("p"): prop(subject="&p:order.")}),
        "subject_suffix": take(q, {symbol("o"): first(), symbol("p"): prop(subject="&s:.created")}),
        "message_id_ulong": take(q, {symbol("o"): first(), symbol("p"): prop(message_id=ulong(7))}),
        "message_id_string": take(q, {symbol("o"): first(), symbol("p"): prop(message_id="m-4")}),
        "correlation_id": take(q, {symbol("o"): first(), symbol("p"): prop(correlation_id="c-1")}),
        "content_type": take(q, {symbol("o"): first(), symbol("p"): prop(content_type=symbol("text/plain"))}),
        "group": take(q, {symbol("o"): first(), symbol("p"): prop(group_id="g1", group_sequence=uint(3))}),
        "user_id": take(q, {symbol("o"): first(), symbol("p"): prop(user_id=b"guest")}),
        "creation_time": take(q, {symbol("o"): first(), symbol("p"): prop(creation_time=timestamp(1700000000000))}),
        "app_number": take(q, {symbol("o"): first(), symbol("a"): app({"k": 1})}),
        "app_float": take(q, {symbol("o"): first(), symbol("a"): app({"k": 2})}),
        "app_suffix": take(q, {symbol("o"): first(), symbol("a"): app({"s": "&s:apple"})}),
        "app_escape": take(q, {symbol("o"): first(), symbol("a"): app({"s": "&&weird"})}),
        "app_bool": take(q, {symbol("o"): first(), symbol("a"): app({"b": True})}),
        "app_null": take(q, {symbol("o"): first(), symbol("a"): app({"k": None})}),
        "both": take(q, {symbol("o"): first(), symbol("p"): prop(subject="&p:order."), symbol("a"): app({"k": 1})}),
        "invalid_modifier": take(q, {symbol("o"): first(), symbol("p"): prop(subject="&x:order")}),
        "unknown_property": take(q, {symbol("o"): first(), symbol("p"): prop(nope="x")}),
        "wrong_type": take(q, {symbol("o"): first(), symbol("p"): prop(subject=symbol("order.created"))}),
        "two_property_filters": take(q, {symbol("o"): first(), symbol("p"): prop(subject="&p:order."),
                                         symbol("p2"): prop(subject="invoice.created")}),
        "code_descriptor": take(q, {symbol("o"): first(), symbol("p"): Described(ulong(0x173), {symbol("subject"): "invoice.created"})}),
        "classic": take(cq, {symbol("p"): prop(subject="order.created")}),
    }
    m = Mgmt(host)
    m.req("DELETE", "/queues/" + q)
    m.req("DELETE", "/queues/" + cq)
    m.close()
    return out


def scenario_sql_filters(host):
    """SQL filter expressions on a stream: operators, three-valued logic,
    LIKE, IN, IS NULL, arithmetic, identifiers of each section, invalid
    expressions (left out of the filter set) and the exclusion of property
    filters."""
    from rabbitmq_amqp_python_client.qpid.proton import Described
    from rabbitmq_amqp_python_client.qpid.proton._data import ulong
    from rabbitmq_amqp_python_client.qpid.proton.reactor import Filter
    import pika

    def sql(expr, code=False):
        return Described(ulong(0x120) if code else symbol("amqp:sql-filter"), expr)

    first = Described(symbol("rabbitmq:stream-offset-spec"), "first")

    def take(q, filters, n=8):
        c = blocking(host)
        r = c.create_receiver("/queues/" + q, credit=20, options=Filter(filters))
        src = r.link.remote_source
        src.filter.rewind()
        echo = sorted(str(k) for k in src.filter.get_object()) if src.filter.next() else None
        got = []
        try:
            for _ in range(n):
                msg = r.receive(timeout=1.5)
                got.append(norm(msg.body))
                r.accept()
        except Exception as e:
            got.append(type(e).__name__)
        r.close()
        c.close()
        return [echo, got]

    m = Mgmt(host)
    q = name("sql")
    m.req("PUT", "/queues/" + q, {"arguments": {"x-queue-type": "stream"}})
    m.close()
    c = blocking(host)
    s = c.create_sender("/queues/" + q)
    send(s, Message(body="a", subject="order.created", id="m-1", priority=7, durable=True,
                    application_properties={"k": 1, "f": 2.5, "s": "red-apple", "b": True, "weird key": "w"}))
    send(s, Message(body="b", subject="order.deleted", id=ulong(2), creation_time=1700000000.0,
                    application_properties={"k": 2, "s": "green_apple", "b": False}))
    send(s, Message(body="c", subject="invoice.created", application_properties={"k": -3, "s": "100%"}))
    s.close()
    c.close()
    pc = pika.BlockingConnection(pika.ConnectionParameters(host))
    ch = pc.channel()
    ch.basic_publish("", q, b"d", pika.BasicProperties(message_id="m-4", priority=2, timestamp=1700000000,
                                                       headers={"k": 4, "s": "red-cherry"}))
    pc.close()
    time.sleep(0.5)
    exprs = [
        "k = 1", "k <> 1", "k > 1", "k >= 2 AND k < 4", "k = 1 OR s LIKE 'green%'", "NOT k = 1",
        "missing = 1", "NOT missing = 1", "missing = 1 OR k = 2", "missing IS NULL", "k IS NOT NULL",
        "s LIKE 'red%'", "s LIKE '%apple'", "s LIKE 'r_d%'", "s LIKE '%e%'", "s NOT LIKE 'red%'",
        "s LIKE 'green\\_%' ESCAPE '\\'", "s LIKE '100!%' ESCAPE '!'", "k IN (1, 4)", "k NOT IN (1, 4)",
        "f = 2.5", "f > 2", "k + 1 = 2", "k * 2 = 4", "k / 2 = 0.5", "k % 2 = 0", "-k = 3", "k / 0 = 1",
        "b = TRUE", "b", "NOT b", "p.subject = 'order.created'", "properties.subject LIKE 'order.%'",
        "p.message_id = 'm-4'", "p.message_id = 2", "h.priority > 4", "header.priority = 4",
        "p.creation_time = 1700000000000", "[weird key] = 'w'", "a.k = 1", "application_properties.s = 'red-apple'",
        "UTC() > 0", "k = '1'", "s > 'h'", "(k = 1) = TRUE", "0x6D2D31 = p.message_id",
        "k = 1 AND", "lower(s) = 'x'", "true = b", "p.nope = 1", "x.y = 1", "k LIKE 'a' ESCAPE 'ab'",
        "s LIKE 'a\\' ESCAPE '\\'", "k = 1 = 1",
    ]
    out = {e: take(q, {symbol("o"): first, symbol("sql-filter"): sql(e)}) for e in exprs}
    out["by_code"] = take(q, {symbol("o"): first, symbol("sql-filter"): sql("k = 2", code=True)})
    out["other_key"] = take(q, {symbol("o"): first, symbol("q"): sql("k = 2")})
    out["sql_then_property"] = take(q, {symbol("o"): first, symbol("sql-filter"): sql("k = 2"),
                                        symbol("p"): Described(symbol("amqp:properties-filter"), {symbol("subject"): "order.created"})})
    out["property_then_sql"] = take(q, {symbol("o"): first,
                                        symbol("p"): Described(symbol("amqp:properties-filter"), {symbol("subject"): "order.created"}),
                                        symbol("sql-filter"): sql("k = 2")})
    m = Mgmt(host)
    m.req("DELETE", "/queues/" + q)
    m.close()
    return out


def scenario_stream(host):
    """Consuming a stream: rabbitmq:stream-* filters, settlement and the
    x-stream-offset annotation."""
    from rabbitmq_amqp_python_client.qpid.proton import Described
    from rabbitmq_amqp_python_client.qpid.proton._data import timestamp, ulong
    from rabbitmq_amqp_python_client.qpid.proton.reactor import AtMostOnce, Filter

    def filters(**kv):
        d = {}
        for k, v in kv.items():
            sym = symbol("rabbitmq:" + k.replace("_", "-"))
            d[sym] = Described(sym, v)
        return d

    class Opts(Filter):
        def __init__(self, settled=False, **kv):
            super().__init__(filters(**kv))
            self.settled = settled

        def apply(self, link):
            if self.settled:
                AtMostOnce().apply(link)
            super().apply(link)

    def take(q, n, accept=True, settled=False, **kv):
        c = blocking(host)
        try:
            r = c.create_receiver("/queues/" + q, credit=10, options=Opts(settled, **kv))
        except Exception as e:
            c.close()
            return ["refused", norm(str(e.args[0]).split("closed due to: ")[-1])]
        got = []
        try:
            for _ in range(n):
                msg = r.receive(timeout=1.5)
                ann = {str(k): v for k, v in (msg.annotations or {}).items()}
                got.append([norm(msg.body), ann.get("x-stream-offset"), msg.delivery_count, msg.first_acquirer])
                if accept:
                    r.accept()
        except Exception as e:
            got.append(type(e).__name__)
        r.close()
        c.close()
        return got

    m = Mgmt(host)
    q = name("s")
    out = {"declare": m.req("PUT", "/queues/" + q, {"arguments": {"x-queue-type": "stream"}})}
    out["declare"][1].pop("message_count", None)  # RabbitMQ counts asynchronously
    c = blocking(host)
    s = c.create_sender("/queues/" + q)
    for i in range(5):
        send(s, Message(body=f"m{i}".encode(), annotations={symbol("x-stream-filter-value"): "red" if i % 2 else "blue"},
                        application_properties={"x-stream-filter-value": "green"}))
    c.close()
    time.sleep(0.5)
    out.update({
        "default": take(q, 1),
        "first": take(q, 5, stream_offset_spec="first"),
        "ulong_3": take(q, 5, stream_offset_spec=ulong(3)),
        "last": take(q, 5, stream_offset_spec="last"),
        "interval": take(q, 5, stream_offset_spec="1h"),
        "timestamp": take(q, 5, stream_offset_spec=timestamp(int(time.time() * 1000) - 3600000)),
        "bad_string": take(q, 5, stream_offset_spec="nope"),
        "bad_type": take(q, 1, stream_offset_spec=True),
        "negative": take(q, 1, stream_offset_spec=-1),
        "settled": take(q, 5, accept=False, settled=True, stream_offset_spec="first"),
        "filter_annotation": take(q, 5, stream_offset_spec="first", stream_filter="red"),
        "filter_app_property": take(q, 5, stream_offset_spec="first", stream_filter="green"),
        "filter_list": take(q, 5, stream_offset_spec="first", stream_filter=["red", "blue"]),
    })
    # Released and rejected messages are not delivered again.
    c = blocking(host)
    r = c.create_receiver("/queues/" + q, credit=2, options=Opts(stream_offset_spec="first"))
    r.receive(timeout=2)
    r.release()
    r.receive(timeout=2)
    r.reject()
    try:
        msg = r.receive(timeout=1.5)
        out["after_release"] = {str(k): v for k, v in (msg.annotations or {}).items()}.get("x-stream-offset")
        r.accept()
    except Exception as e:
        out["after_release"] = type(e).__name__
    r.close()
    c.close()
    m.req("DELETE", "/queues/" + q)
    m.close()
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
        except Exception as e:  # report, keep going
            results.append(f"exception {type(e).__name__}: {e}")
    status = "ok" if results[0] == results[1] else "MISMATCH"
    print(f"{status:8} {scenario.__name__}:\n  A={results[0]!r}\n  B={results[1]!r}", flush=True)
    if results[0] != results[1]:
        failures.append(scenario.__name__)

if failures:
    raise SystemExit(f"amqp10 differential mismatches: {', '.join(failures)}")
print(f"amqp10-diff: ok ({len(SCENARIOS)} scenarios)")
