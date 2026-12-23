"""End-to-end check of a BunnyMQ node using a stock AMQP client (pika)."""
import base64
import json
import os
import sys
import urllib.request

import pika

AMQP_URL = os.environ["AMQP_URL"]
HTTP_URL = os.environ["HTTP_URL"]
METRICS_URL = os.environ["METRICS_URL"]
MODE = sys.argv[1] if len(sys.argv) > 1 else "full"

results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(("PASS" if ok else "FAIL"), name, detail)


def http(path):
    req = urllib.request.Request(HTTP_URL + path)
    req.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.load(r)


def connect():
    return pika.BlockingConnection(pika.URLParameters(AMQP_URL))


def drain(ch, queue, want):
    got = []
    for _ in range(want * 20):
        m, _, body = ch.basic_get(queue)
        if m:
            got.append(body.decode())
            ch.basic_ack(m.delivery_tag)
        if len(got) == want:
            break
    return got


if MODE == "fill":
    # Written before the node restarts; read back by "verify".
    c = connect()
    ch = c.channel()
    ch.queue_declare("durable-q", durable=True)
    ch.queue_declare("quorum-q", durable=True, arguments={"x-queue-type": "quorum"})
    ch.confirm_delivery()
    for i in range(50):
        for q in ("durable-q", "quorum-q"):
            ch.basic_publish("", q, f"persist-{i}".encode(),
                             pika.BasicProperties(delivery_mode=2), mandatory=True)
    check("50 persistent messages confirmed in each queue", True)
    c.close()

elif MODE == "verify":
    c = connect()
    ch = c.channel()
    for q in ("durable-q", "quorum-q"):
        got = drain(ch, q, 50)
        check(f"{q}: 50 messages survived the restart, in order",
              got == [f"persist-{i}" for i in range(50)], f"({len(got)} read)")
    c.close()

else:
    c = connect()
    ch = c.channel()
    props = c._impl.server_properties or {}
    check("AMQP handshake completes", bool(props), f"server: {props.get('product')} {props.get('version')}")

    # Direct publish / consume / ack with publisher confirms.
    ch.queue_declare("smoke-classic", durable=True)
    ch.confirm_delivery()
    for i in range(20):
        ch.basic_publish("", "smoke-classic", f"m{i}".encode(),
                         pika.BasicProperties(delivery_mode=2), mandatory=True)
    check("classic queue: 20 publishes confirmed", True)
    check("classic queue: messages read back in order",
          drain(ch, "smoke-classic", 20) == [f"m{i}" for i in range(20)])

    # Topic exchange routing.
    ch.exchange_declare("smoke-topic", "topic")
    ch.queue_declare("smoke-orders")
    ch.queue_declare("smoke-all")
    ch.queue_bind("smoke-orders", "smoke-topic", "orders.*")
    ch.queue_bind("smoke-all", "smoke-topic", "#")
    ch.basic_publish("smoke-topic", "orders.new", b"a")
    ch.basic_publish("smoke-topic", "billing.paid", b"b")
    check("topic exchange: orders.* receives 1, # receives 2",
          drain(ch, "smoke-orders", 1) == ["a"] and drain(ch, "smoke-all", 2) == ["a", "b"])

    # Dead-lettering and TTL.
    ch.queue_declare("smoke-dead")
    ch.queue_declare("smoke-ttl", arguments={"x-message-ttl": 200,
                                             "x-dead-letter-exchange": "",
                                             "x-dead-letter-routing-key": "smoke-dead"})
    ch.basic_publish("", "smoke-ttl", b"expires")
    import time
    time.sleep(1)
    check("TTL + dead-letter: expired message lands in the DLQ",
          drain(ch, "smoke-dead", 1) == ["expires"])

    # Quorum queue with redelivery after nack.
    ch.queue_declare("smoke-quorum", durable=True, arguments={"x-queue-type": "quorum"})
    ch.basic_publish("", "smoke-quorum", b"q1", pika.BasicProperties(delivery_mode=2))
    m, _, _ = ch.basic_get("smoke-quorum")
    ch.basic_nack(m.delivery_tag, requeue=True)
    m, _, body = ch.basic_get("smoke-quorum")
    check("quorum queue: nacked message is redelivered", m is not None and body == b"q1"
          and m.redelivered)
    ch.basic_ack(m.delivery_tag)

    # Push consumer with prefetch.
    ch.queue_declare("smoke-push")
    ch.basic_qos(prefetch_count=5)
    for i in range(30):
        ch.basic_publish("", "smoke-push", str(i).encode())
    seen = []
    def on_msg(chn, method, _p, body):
        seen.append(int(body))
        chn.basic_ack(method.delivery_tag)
        if len(seen) == 30:
            chn.stop_consuming()
    ch.basic_consume("smoke-push", on_msg)
    c.call_later(10, ch.stop_consuming)
    ch.start_consuming()
    check("push consumer: 30 messages with prefetch 5", seen == list(range(30)))

    # Management API and metrics.
    overview = http("/api/overview")
    check("management API answers", "rabbitmq_version" in overview or "management_version" in overview)
    names = {q["name"] for q in http("/api/queues")}
    check("management API lists the queues", {"smoke-quorum", "smoke-push"} <= names)
    with urllib.request.urlopen(METRICS_URL, timeout=10) as r:
        check("Prometheus metrics are served", b"rabbitmq" in r.read())

    for q in ("smoke-classic", "smoke-orders", "smoke-all", "smoke-ttl", "smoke-dead",
              "smoke-quorum", "smoke-push"):
        ch.queue_delete(q)
    ch.exchange_delete("smoke-topic")
    c.close()

print()
print("RESULT:", "ok" if all(results) else "FAILED")
sys.exit(0 if all(results) else 1)
