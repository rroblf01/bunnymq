import os

import pika

host = os.environ.get("AMQP_HOST", "127.0.0.1")
conn = pika.BlockingConnection(pika.URLParameters(f"amqp://guest:guest@{host}:5672/%2F"))
ch = conn.channel()
ch.queue_declare(queue="compat.pika", durable=False)
ch.queue_bind(queue="compat.pika", exchange="amq.topic", routing_key="pika.#")
ch.confirm_delivery()
ch.basic_publish(
    exchange="amq.topic",
    routing_key="pika.hello",
    body=b"hello from pika",
    properties=pika.BasicProperties(content_type="text/plain", headers={"x-client": "pika"}),
    mandatory=True,
)
method, props, body = ch.basic_get(queue="compat.pika", auto_ack=True)
assert method is not None, "no message"
assert body == b"hello from pika", body
assert props.headers.get("x-client") == "pika"
ch.queue_delete(queue="compat.pika")
conn.close()
print("pika: ok")
