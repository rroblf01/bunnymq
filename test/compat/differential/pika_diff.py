"""AMQP 0-9-1 differential scenarios: BunnyMQ versus RabbitMQ.

Every scenario runs against both brokers and returns a normalized value.
The suite reports every mismatch instead of stopping at the first one.
"""

import base64
import json
import os
import time
import urllib.request
import uuid

import pika
from pika.exceptions import ChannelClosedByBroker, NackError


def connect(host, user="guest", password="guest"):
    params = pika.URLParameters(f"amqp://{user}:{password}@{host}:5672/%2F")
    return pika.BlockingConnection(params)


def api(host, method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"http://{host}:15672{path}", data=data, method=method)
    req.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req) as res:
        return res.status


def closed_code(fn):
    """Runs fn and returns the reply code of a channel error, or None."""
    try:
        fn()
    except ChannelClosedByBroker as e:
        return e.reply_code
    return None


def name(prefix):
    return f"diff.{prefix}.{uuid.uuid4().hex[:8]}"


def scenario_basic(host):
    conn = connect(host)
    ch = conn.channel()
    q = name("basic")
    ch.queue_declare(queue=q, exclusive=True)
    ch.queue_bind(queue=q, exchange="amq.topic", routing_key="diff.#")
    ch.confirm_delivery()
    ch.basic_publish(
        exchange="amq.topic", routing_key="diff.hello", body=b"hello differential",
        properties=pika.BasicProperties(content_type="text/plain", correlation_id="corr-1",
                                        headers={"x-diff": "yes"}, delivery_mode=2),
        mandatory=True,
    )
    method, props, body = ch.basic_get(queue=q, auto_ack=True)
    conn.close()
    return {"exchange": method.exchange, "routing_key": method.routing_key,
            "content_type": props.content_type, "correlation_id": props.correlation_id,
            "x_diff": props.headers.get("x-diff"), "delivery_mode": props.delivery_mode,
            "body": body.decode()}


def scenario_delivery_tags(host):
    conn = connect(host)
    ch = conn.channel()
    q = name("tags")
    ch.queue_declare(queue=q, exclusive=True)
    for i in range(2):
        ch.basic_publish(exchange="", routing_key=q, body=str(i).encode())
    tags = []
    for method, _, _ in ch.consume(q, inactivity_timeout=2):
        if method is None:
            break
        tags.append(method.delivery_tag)
        if len(tags) == 2:
            break
    ch.cancel()
    conn.close()
    return tags


def scenario_channel_error_keeps_connection(host):
    conn = connect(host)
    ch = conn.channel()
    code = closed_code(lambda: ch.exchange_declare(exchange=name("missing"), passive=True))
    ch2 = conn.channel()
    ch2.queue_declare(queue="", exclusive=True)
    alive = conn.is_open
    conn.close()
    return {"code": code, "connection_open": alive}


def scenario_ttl_dead_letter_without_consumers(host):
    conn = connect(host)
    ch = conn.channel()
    target, delay = name("target"), name("delay")
    ch.queue_declare(queue=target, exclusive=True)
    ch.queue_declare(queue=delay, exclusive=True, arguments={
        "x-message-ttl": 200, "x-dead-letter-exchange": "", "x-dead-letter-routing-key": target})
    ch.basic_publish(exchange="", routing_key=delay, body=b"later",
                     properties=pika.BasicProperties(expiration="60000"))
    time.sleep(1.0)
    method, props, body = ch.basic_get(queue=target, auto_ack=True)
    conn.close()
    if method is None:
        return "not dead-lettered"
    death = props.headers["x-death"][0]
    return {"body": body.decode(), "exchange": method.exchange,
            "routing_key_is_target": method.routing_key == target,
            "reason": death["reason"], "count": death["count"],
            "original_expiration": death.get("original-expiration"),
            "expiration": props.expiration,
            "first_death_reason": props.headers.get("x-first-death-reason"),
            "last_death_reason": props.headers.get("x-last-death-reason")}


def scenario_x_death_count(host):
    conn = connect(host)
    ch = conn.channel()
    dlx, q = name("dlx"), name("work")
    ch.exchange_declare(exchange=dlx, exchange_type="direct", auto_delete=True)
    ch.queue_declare(queue=q, exclusive=True, arguments={
        "x-dead-letter-exchange": dlx, "x-dead-letter-routing-key": q})
    ch.queue_bind(queue=q, exchange=dlx, routing_key=q)
    ch.basic_publish(exchange="", routing_key=q, body=b"retry")
    for _ in range(3):
        method, _, _ = ch.basic_get(queue=q)
        ch.basic_reject(method.delivery_tag, requeue=False)
        time.sleep(0.1)
    method, props, _ = ch.basic_get(queue=q, auto_ack=True)
    conn.close()
    deaths = props.headers["x-death"]
    return {"entries": len(deaths), "count": deaths[0]["count"], "reason": deaths[0]["reason"],
            "exchange_is_dlx": method.exchange == dlx}


def scenario_dead_letter_cycle(host):
    conn = connect(host)
    ch = conn.channel()
    q = name("loop")
    ch.queue_declare(queue=q, exclusive=True, arguments={
        "x-message-ttl": 50, "x-dead-letter-exchange": "", "x-dead-letter-routing-key": q})
    ch.basic_publish(exchange="", routing_key=q, body=b"x")
    time.sleep(0.6)
    count = ch.queue_declare(queue=q, passive=True).method.message_count
    conn.close()
    return count


def scenario_reject_publish(host):
    conn = connect(host)
    ch = conn.channel()
    q = name("full")
    ch.queue_declare(queue=q, exclusive=True, arguments={"x-max-length": 1, "x-overflow": "reject-publish"})
    ch.confirm_delivery()
    outcomes = []
    for body in (b"first", b"second"):
        try:
            ch.basic_publish(exchange="", routing_key=q, body=body)
            outcomes.append("ack")
        except NackError:
            outcomes.append("nack")
    _, _, head = ch.basic_get(queue=q, auto_ack=True)
    conn.close()
    return {"outcomes": outcomes, "head": head.decode()}


def scenario_reject_publish_dlx(host):
    conn = connect(host)
    ch = conn.channel()
    dead, q = name("dead"), name("full")
    ch.queue_declare(queue=dead, exclusive=True)
    ch.queue_declare(queue=q, exclusive=True, arguments={
        "x-max-length": 1, "x-overflow": "reject-publish-dlx",
        "x-dead-letter-exchange": "", "x-dead-letter-routing-key": dead})
    ch.basic_publish(exchange="", routing_key=q, body=b"first")
    ch.basic_publish(exchange="", routing_key=q, body=b"second")
    time.sleep(0.3)
    method, props, body = ch.basic_get(queue=dead, auto_ack=True)
    conn.close()
    if method is None:
        return None
    return {"body": body.decode(), "reason": props.headers["x-death"][0]["reason"]}


def scenario_exclusive_from_other_connection(host):
    owner = connect(host)
    q = name("mine")
    owner.channel().queue_declare(queue=q, exclusive=True)
    other = connect(host)
    code = closed_code(lambda: other.channel().basic_get(queue=q))
    other.close()
    owner.close()
    return code


def scenario_server_named_queue_flags(host):
    conn = connect(host)
    ch = conn.channel()
    # RabbitMQ 4 refuses transient non-exclusive queues by default, so the
    # server-named queue is durable.
    q = ch.queue_declare(queue="", durable=True, exclusive=False, auto_delete=False).method.queue
    other = connect(host)
    code = closed_code(lambda: other.channel().queue_declare(queue=q, passive=True))
    other.close()
    ch.queue_delete(queue=q)
    conn.close()
    return {"prefix": q.startswith("amq.gen-"), "other_connection_error": code}


def scenario_delete_missing(host):
    conn = connect(host)
    ch = conn.channel()
    out = {"queue": closed_code(lambda: ch.queue_delete(queue=name("nope")))}
    ch = conn.channel()
    out["exchange"] = closed_code(lambda: ch.exchange_delete(exchange=name("nope")))
    conn.close()
    return out


def scenario_bind_default_exchange(host):
    conn = connect(host)
    ch = conn.channel()
    q = name("q")
    ch.queue_declare(queue=q, exclusive=True)
    code = closed_code(lambda: ch.queue_bind(queue=q, exchange="", routing_key=q))
    conn.close()
    return code


def scenario_requeue_on_channel_close(host):
    conn = connect(host)
    ch = conn.channel()
    q = name("requeue")
    ch.queue_declare(queue=q, exclusive=True)
    ch.basic_publish(exchange="", routing_key=q, body=b"x")
    ch.basic_get(queue=q)  # left unacked
    ch.close()
    ch2 = conn.channel()
    time.sleep(0.1)
    method, _, body = ch2.basic_get(queue=q, auto_ack=True)
    conn.close()
    return None if method is None else {"body": body.decode(), "redelivered": method.redelivered}


def scenario_ack_after_cancel(host):
    conn = connect(host)
    ch = conn.channel()
    q = name("cancel")
    ch.queue_declare(queue=q, exclusive=True)
    ch.basic_publish(exchange="", routing_key=q, body=b"x")
    tag = None
    for method, _, _ in ch.consume(q, inactivity_timeout=2):
        tag = method.delivery_tag
        break
    ch.cancel()
    code = closed_code(lambda: (ch.basic_ack(tag), ch.queue_declare(queue=q, passive=True)))
    remaining = conn.channel().queue_declare(queue=q, passive=True).method.message_count
    conn.close()
    return {"error": code, "remaining": remaining}


def scenario_tx_ack_rollback(host):
    conn = connect(host)
    ch = conn.channel()
    q = name("tx")
    ch.queue_declare(queue=q, exclusive=True)
    ch.basic_publish(exchange="", routing_key=q, body=b"x")
    ch.tx_select()
    method, _, _ = ch.basic_get(queue=q)
    ch.basic_ack(method.delivery_tag)
    ch.tx_rollback()
    ch.basic_ack(method.delivery_tag)
    ch.tx_commit()
    ch.close()
    count = conn.channel().queue_declare(queue=q, passive=True).method.message_count
    conn.close()
    return count


def scenario_policy_precedence(host):
    q = name("policy")
    pname = q.replace(".", "-")
    api(host, "PUT", f"/api/policies/%2F/{pname}", {
        "pattern": "^" + q.replace(".", "\\.") + "$", "apply-to": "queues", "priority": 1,
        "definition": {"max-length": 100}})
    try:
        conn = connect(host)
        ch = conn.channel()
        ch.queue_declare(queue=q, exclusive=True, arguments={"x-max-length": 3})
        for i in range(10):
            ch.basic_publish(exchange="", routing_key=q, body=str(i).encode())
        time.sleep(0.2)
        count = ch.queue_declare(queue=q, passive=True).method.message_count
        conn.close()
        return count
    finally:
        api(host, "DELETE", f"/api/policies/%2F/{pname}")


def scenario_priority_cap(host):
    conn = connect(host)
    ch = conn.channel()
    q = name("prio")
    ch.queue_declare(queue=q, exclusive=True, arguments={"x-max-priority": 5})
    ch.basic_publish(exchange="", routing_key=q, body=b"five", properties=pika.BasicProperties(priority=5))
    ch.basic_publish(exchange="", routing_key=q, body=b"nine", properties=pika.BasicProperties(priority=9))
    time.sleep(0.1)
    order = [ch.basic_get(queue=q, auto_ack=True)[2].decode() for _ in range(2)]
    conn.close()
    return order


def scenario_lower_ttl_wins(host):
    conn = connect(host)
    ch = conn.channel()
    q = name("ttl")
    ch.queue_declare(queue=q, exclusive=True, arguments={"x-message-ttl": 60000})
    ch.basic_publish(exchange="", routing_key=q, body=b"x", properties=pika.BasicProperties(expiration="50"))
    time.sleep(0.4)
    count = ch.queue_declare(queue=q, passive=True).method.message_count
    conn.close()
    return count


def scenario_headers_exchange(host):
    conn = connect(host)
    ch = conn.channel()
    ex = name("headers")
    ch.exchange_declare(exchange=ex, exchange_type="headers", auto_delete=True)
    queues = {}
    bindings = {
        "all_ignores_x": {"x-match": "all", "k": "v", "x-extra": "z"},
        "any_with_x": {"x-match": "any-with-x", "x-a": "1"},
        "all_plain": {"x-match": "all", "k": "other"},
    }
    for key, args in bindings.items():
        q = name(key)
        ch.queue_declare(queue=q, exclusive=True)
        ch.queue_bind(queue=q, exchange=ex, arguments=args)
        queues[key] = q
    ch.basic_publish(exchange=ex, routing_key="", body=b"x",
                     properties=pika.BasicProperties(headers={"k": "v", "x-a": "1"}))
    time.sleep(0.2)
    out = {key: ch.queue_declare(queue=q, passive=True).method.message_count for key, q in queues.items()}
    conn.close()
    return out


def scenario_auto_delete_exchange(host):
    conn = connect(host)
    ch = conn.channel()
    ex, q = name("auto"), name("q")
    ch.exchange_declare(exchange=ex, exchange_type="direct", auto_delete=True)
    ch.queue_declare(queue=q, durable=True)
    ch.queue_bind(queue=q, exchange=ex, routing_key="k")
    ch.queue_delete(queue=q)
    time.sleep(0.1)
    code = closed_code(lambda: ch.exchange_declare(exchange=ex, passive=True))
    conn.close()
    return code


def scenario_queue_expires_with_messages(host):
    conn = connect(host)
    ch = conn.channel()
    q = name("idle")
    ch.queue_declare(queue=q, durable=True, arguments={"x-expires": 300})
    ch.basic_publish(exchange="", routing_key=q, body=b"x")
    time.sleep(1.5)
    code = closed_code(lambda: ch.queue_declare(queue=q, passive=True))
    conn.close()
    return code


def scenario_permissions(host):
    user = "diff-app"
    api(host, "PUT", f"/api/users/{user}", {"password": "secret", "tags": ""})
    api(host, "PUT", f"/api/permissions/%2F/{user}", {
        "configure": "^$", "write": "^(amq\\.default|diff\\.perm.*)$", "read": "^(diff\\.perm.*|amq\\.direct)$"})
    admin = connect(host)
    q = name("perm")
    admin.channel().queue_declare(queue=q, durable=True)
    try:
        conn = connect(host, user, "secret")
        ch = conn.channel()
        out = {"bind": closed_code(lambda: ch.queue_bind(queue=q, exchange="amq.direct", routing_key="k"))}
        ch.basic_publish(exchange="", routing_key=q, body=b"x")
        out["purge"] = closed_code(lambda: ch.queue_purge(queue=q))
        ch = conn.channel()
        out["declare"] = closed_code(lambda: ch.queue_declare(queue=name("perm"), durable=True))
        conn.close()
        return out
    finally:
        admin.channel().queue_delete(queue=q)
        admin.close()
        api(host, "DELETE", f"/api/users/{user}")


def scenario_redeclare_equivalence(host):
    """Which redeclarations RabbitMQ accepts, and its exact reply texts."""
    x, ae, q = name("eqx"), name("eqae"), name("eqq")
    setup = connect(host)
    ch = setup.channel()
    ch.exchange_declare(x, "direct", durable=True)
    ch.exchange_declare(ae, "fanout", durable=True, arguments={"alternate-exchange": "a"})
    ch.queue_declare(q, durable=True, arguments={"x-message-ttl": 1000})
    ttl = {"x-message-ttl": 1000}
    cases = [
        lambda c: c.exchange_declare(x, "fanout", passive=True),
        lambda c: c.exchange_declare(x, "fanout", durable=True),
        lambda c: c.exchange_declare(x, "direct", durable=False),
        lambda c: c.exchange_declare(x, "direct", durable=True, auto_delete=True),
        lambda c: c.exchange_declare(x, "direct", durable=True, arguments={"x-foo": 1}),
        lambda c: c.exchange_declare(ae, "fanout", durable=True),
        lambda c: c.exchange_declare(ae, "fanout", durable=True, arguments={"alternate-exchange": "b"}),
        lambda c: c.exchange_declare("amq.direct", "fanout", passive=True),
        lambda c: c.exchange_declare("amq.direct", "direct", durable=False),
        lambda c: c.queue_declare(q, passive=True),
        lambda c: c.queue_declare(q, durable=False, arguments=ttl),
        lambda c: c.queue_declare(q, durable=True, exclusive=True, arguments=ttl),
        lambda c: c.queue_declare(q, durable=True, arguments={**ttl, "x-foo": "bar", "x-delivery-limit": 3}),
        lambda c: c.queue_declare(q, durable=True),
        lambda c: c.queue_declare(q, durable=True, arguments={"x-message-ttl": 2000}),
        lambda c: c.queue_declare(q, durable=True, arguments={"x-message-ttl": "1000"}),
        lambda c: c.queue_declare(q, durable=True, arguments={**ttl, "x-queue-type": "classic"}),
        lambda c: c.queue_declare(q, durable=True, arguments={**ttl, "x-queue-type": "quorum"}),
        lambda c: c.queue_declare(q, durable=True, arguments={**ttl, "x-max-length": 5}),
        lambda c: c.queue_declare(name("missing"), passive=True),
        lambda c: c.exchange_declare(name("missing"), "direct", passive=True),
    ]
    results = []
    for case in cases:
        conn = connect(host)
        try:
            case(conn.channel())
            results.append("ok")
        except ChannelClosedByBroker as e:
            text = e.reply_text.replace(x, "X").replace(ae, "AE").replace(q, "Q")
            results.append(f"{e.reply_code} {text.split('diff.missing.')[0]}")
        finally:
            if conn.is_open:
                conn.close()
    ch.exchange_delete(x)
    ch.exchange_delete(ae)
    ch.queue_delete(q)
    setup.close()
    return results


def scenario_topic_matching(host):
    """Topic routing on edge cases: empty keys and words, * and # anywhere."""
    patterns = ["#", "*", "a", "a.*", "a.#", "#.a", "*.a", "a.*.b", "a.#.b", "#.#", "*.*",
                "a.*.#", "#.*", "", ".", "a.", ".a", "a..b", "*.", "#.", "a.#.#.b", "*.#.*"]
    keys = ["", ".", "a", "b", "a.b", "b.a", "a.x.b", "a.b.b", "a..b", "a.", ".a", "a.x.y.b",
            "x.y", "x.y.z", "..", "a.b.c.d"]
    conn = connect(host)
    ch = conn.channel()
    ex = name("topic")
    ch.exchange_declare(ex, "topic", auto_delete=True)
    queues = {}
    for i, p in enumerate(patterns):
        q = ch.queue_declare("", exclusive=True).method.queue
        ch.queue_bind(q, ex, routing_key=p)
        queues[p] = q
    for k in keys:
        ch.basic_publish(ex, k, k.encode() or b"<empty>")
    time.sleep(0.5)
    result = {}
    for p, q in queues.items():
        got = []
        while True:
            m, _, body = ch.basic_get(q, auto_ack=True)
            if m is None:
                break
            got.append(body.decode())
        result[p or "<empty>"] = sorted(got)
    conn.close()
    return result


def scenario_direct_reply_to(host):
    """Direct reply-to: rewritten reply_to, replies, returns and errors."""
    rt = "amq.rabbitmq.reply-to"
    out = {}

    def fresh():
        return connect(host).channel()

    out["consume_with_ack"] = closed_code(lambda: fresh().basic_consume(rt, lambda *a: None, auto_ack=False))
    ch = fresh()
    out["publish_without_consumer"] = closed_code(lambda: (
        ch.basic_publish("", "nowhere", b"x", pika.BasicProperties(reply_to=rt)),
        ch.queue_declare("", exclusive=True)))
    out["get"] = closed_code(lambda: fresh().basic_get(rt))
    out["declare"] = vars(fresh().queue_declare(rt).method)

    conn = connect(host)
    client = conn.channel()
    replies = []
    tag = client.basic_consume(rt, lambda c, m, p, b: replies.append(
        {"exchange": m.exchange, "routing_key_ok": m.routing_key == addr[0], "redelivered": m.redelivered,
         "correlation_id": p.correlation_id, "body": b.decode()}), auto_ack=True)
    srv = connect(host)
    s = srv.channel()
    q = s.queue_declare("", exclusive=True).method.queue
    client.basic_publish("", q, b"req", pika.BasicProperties(reply_to=rt, correlation_id="c1"))
    client.basic_publish("", q, b"req", pika.BasicProperties(reply_to=rt + ".custom"))
    time.sleep(0.3)
    _, p1, _ = s.basic_get(q, auto_ack=True)
    _, p2, _ = s.basic_get(q, auto_ack=True)
    addr = [p1.reply_to]
    out["rewritten"] = p1.reply_to.startswith(rt + ".") and p1.reply_to != rt
    out["custom_kept"] = p2.reply_to
    out["passive_address"] = {k: v for k, v in vars(s.queue_declare(p1.reply_to, passive=True).method).items()
                              if k != "queue"}
    r = srv.channel()
    returns = []
    r.add_on_return_callback(lambda c, m, p, b: returns.append((m.reply_code, m.reply_text, b.decode())))
    r.confirm_delivery()

    def reply(key, body):
        try:
            r.basic_publish("", key, body, pika.BasicProperties(correlation_id="c1"), mandatory=True)
            return "ok"
        except Exception as e:
            return type(e).__name__

    out["reply"] = reply(p1.reply_to, b"response")
    out["reply_unknown"] = reply(rt + ".unknown.address", b"unknown")
    conn.process_data_events(0.5)
    client.basic_cancel(tag)
    out["reply_after_cancel"] = reply(p1.reply_to, b"late")
    out["second_consumer"] = closed_code(lambda: [client.basic_consume(rt, lambda *a: None, auto_ack=True)
                                                  for _ in range(2)])
    out["reply_after_close"] = reply(p1.reply_to, b"closed")
    srv.process_data_events(0.3)
    out["replies"] = replies
    out["returns"] = returns
    srv.close()
    return out


def scenario_consumer_timeout(host):
    """Quorum queue consumer timeouts (notify_consumer) and argument checks."""
    out = {}
    conn = connect(host)
    ch = conn.channel()
    q = name("ctimeout")
    ch.queue_declare(q, durable=True, arguments={"x-queue-type": "quorum", "x-consumer-timeout": 1000})
    for i in range(3):
        ch.basic_publish("", q, f"m{i}".encode())
    ch.basic_qos(prefetch_count=2)
    got, cancelled = [], []
    start = time.time()
    ch.add_on_cancel_callback(lambda m: cancelled.append(round(time.time() - start)))
    tag = ch.basic_consume(q, lambda c, m, p, b: got.append((b.decode(), m.delivery_tag)), auto_ack=False)
    while time.time() - start < 10 and not cancelled:
        conn.process_data_events(0.2)
    out["got"] = [g[0] for g in got]
    out["cancelled_after_s"] = cancelled
    ok = ch.queue_declare(q, passive=True).method
    # The timed-out consumer stays registered, without messages.
    out["ready_and_consumers"] = (ok.message_count, ok.consumer_count)
    ch.basic_ack(got[0][1])  # a late ack is harmless
    out["channel_open_after_late_ack"] = ch.queue_declare(q, passive=True).method.message_count
    m, _, body = ch.basic_get(q, auto_ack=True)
    out["next"] = (body.decode(), m.redelivered)
    # Deleting the queue cancels the timed-out consumer a second time, which
    # pika's BlockingChannel does not expect: delete it from another connection
    # once this one is closed.
    conn.close()
    conn = connect(host)
    conn.channel().queue_delete(q)
    out["classic_arg"] = closed_code(lambda: conn.channel().queue_declare(
        name("ct"), durable=True, arguments={"x-consumer-timeout": 1000}))
    c2 = conn.channel()
    q2 = c2.queue_declare(name("ct"), durable=True, arguments={"x-queue-type": "quorum"}).method.queue
    out["negative_consumer_arg"] = closed_code(lambda: c2.basic_consume(
        q2, lambda *a: None, arguments={"x-consumer-timeout": -1}))
    conn.channel().queue_delete(q2)
    conn.close()
    return out


def scenario_quorum_delivery_limit(host):
    """Quorum queue delivery counts, delivery limit and its dead-lettering."""
    conn = connect(host)
    ch = conn.channel()
    out = {}

    def quorum(args=None):
        q = ch.queue_declare(name("dlimit"), durable=True, arguments={"x-queue-type": "quorum", **(args or {})})
        return q.method.queue

    def counts(p):
        h = p.headers or {}
        return [h.get("x-delivery-count"), h.get("x-acquired-count")]

    def trace(q, settle, n=6):
        ch.basic_publish("", q, b"x")
        time.sleep(0.2)
        seen = []
        for _ in range(n):
            m, p, _ = ch.basic_get(q)
            if m is None:
                break
            seen.append([m.redelivered] + counts(p))
            settle(m.delivery_tag)
        return seen

    out["nack"] = trace(quorum({"x-delivery-limit": 1}), lambda t: ch.basic_nack(t, requeue=True), 4)
    out["reject"] = trace(quorum({"x-delivery-limit": 2}), lambda t: ch.basic_reject(t, requeue=True))
    out["recover"] = trace(quorum(), lambda t: ch.basic_recover(requeue=True), 3)
    dlq = ch.queue_declare("", exclusive=True).method.queue
    q = quorum({"x-delivery-limit": 0, "x-dead-letter-exchange": "", "x-dead-letter-routing-key": dlq})
    out["dead_lettered_after"] = len(trace(q, lambda t: ch.basic_reject(t, requeue=True)))
    time.sleep(0.3)
    m, p, _ = ch.basic_get(dlq, auto_ack=True)
    h = p.headers or {}
    out["dead"] = [m.redelivered, h.get("x-first-death-reason"), "x-delivery-count" in h]
    out["classic_limit_arg"] = closed_code(lambda: conn.channel().queue_declare(
        name("dl"), durable=True, arguments={"x-delivery-limit": 3}))
    out["quorum_negative_limit"] = closed_code(lambda: conn.channel().queue_declare(
        name("dl"), durable=True, arguments={"x-queue-type": "quorum", "x-delivery-limit": -2}))
    conn.close()
    return out


def scenario_publish_property_checks(host):
    """user_id must be the authenticated user and expiration a valid TTL."""
    out = {}
    for label, props in [
        ("expiration_ok", {"expiration": "60000"}),
        ("expiration_plus", {"expiration": "+5"}),
        ("expiration_text", {"expiration": "abc"}),
        ("expiration_negative", {"expiration": "-1"}),
        ("expiration_decimal", {"expiration": "1.5"}),
        ("expiration_space", {"expiration": " 10"}),
        ("expiration_too_large", {"expiration": "99999999999999999999"}),
        ("expiration_empty", {"expiration": ""}),
        ("user_id_other", {"user_id": "bob"}),
        ("user_id_same", {"user_id": "guest"}),
    ]:
        conn = connect(host)
        ch = conn.channel()
        ch.confirm_delivery()
        q = name("props")
        ch.queue_declare(queue=q, exclusive=True)
        try:
            ch.basic_publish("", q, b"x", pika.BasicProperties(**props))
            out[label] = "ok"
        except pika.exceptions.ChannelClosedByBroker as e:
            out[label] = [e.reply_code, e.reply_text.replace(q, "<q>")]
        try:
            conn.close()
        except Exception:
            pass
    return out


SCENARIOS = [v for k, v in sorted(globals().items()) if k.startswith("scenario_")]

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
    print(f"{status:8} {scenario.__name__}: A={results[0]!r} B={results[1]!r}", flush=True)
    if results[0] != results[1]:
        failures.append(scenario.__name__)

if failures:
    raise SystemExit(f"pika differential mismatches: {', '.join(failures)}")
print(f"pika-diff: ok ({len(SCENARIOS)} scenarios)")
