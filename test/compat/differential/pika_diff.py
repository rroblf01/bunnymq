import os

import pika


def run(host):
    conn = pika.BlockingConnection(pika.URLParameters(f"amqp://guest:guest@{host}:5672/%2F"))
    ch = conn.channel()
    ch.queue_declare(queue="diff.pika", durable=False, exclusive=True, auto_delete=True)
    ch.queue_bind(queue="diff.pika", exchange="amq.topic", routing_key="diff.#")
    ch.confirm_delivery()
    ch.basic_publish(
        exchange="amq.topic",
        routing_key="diff.hello",
        body=b"hello differential",
        properties=pika.BasicProperties(
            content_type="text/plain",
            correlation_id="corr-1",
            headers={"x-diff": "yes"},
            delivery_mode=2,
        ),
        mandatory=True,
    )
    method, props, body = ch.basic_get(queue="diff.pika", auto_ack=True)
    if method is None:
        raise AssertionError(f"{host}: no message")
    result = {
        "exchange": method.exchange,
        "routing_key": method.routing_key,
        "content_type": props.content_type,
        "correlation_id": props.correlation_id,
        "x_diff": props.headers.get("x-diff"),
        "delivery_mode": props.delivery_mode,
        "body": body.decode(),
    }
    ch.queue_delete(queue="diff.pika")
    conn.close()
    return result


a = run(os.environ["BROKER_A"])
b = run(os.environ["BROKER_B"])
if a != b:
    raise SystemExit(f"pika differential mismatch:\nA={a}\nB={b}")
print("pika-diff: ok", a)
