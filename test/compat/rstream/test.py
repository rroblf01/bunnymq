import asyncio
import os
import uuid

from rstream import (
    AMQPMessage,
    Consumer,
    ConsumerOffsetSpecification,
    OffsetType,
    Producer,
    RouteType,
    SuperStreamConsumer,
    SuperStreamProducer,
    amqp_decoder,
)
from rstream.superstream import SuperStreamCreationOption

host = os.environ.get("STREAM_HOST", "127.0.0.1")
creds = {"username": "guest", "password": "guest"}


async def wait_for(cond, timeout=10):
    for _ in range(int(timeout * 10)):
        if cond():
            return
        await asyncio.sleep(0.1)


async def stream():
    name = "compat.rstream." + uuid.uuid4().hex[:6]
    async with Producer(host, **creds) as producer:
        await producer.create_stream(name)
        for i in range(20):
            await producer.send_wait(name, AMQPMessage(body=f"m{i}".encode(), application_properties={"i": i}))
        await producer.send_batch(name, [AMQPMessage(body=f"b{i}".encode()) for i in range(30)])

    got = []
    consumer = Consumer(host, **creds)
    await consumer.start()

    async def on_message(msg, ctx):
        got.append((ctx.offset, bytes(msg.body).decode()))
        if len(got) == 50:
            await consumer.store_offset(name, "compat", ctx.offset)

    await consumer.subscribe(name, on_message, decoder=amqp_decoder, subscriber_name="compat",
                             offset_specification=ConsumerOffsetSpecification(OffsetType.FIRST))
    await wait_for(lambda: len(got) >= 50)
    await asyncio.sleep(0.5)
    stored = await consumer.query_offset(name, "compat")
    await consumer.delete_stream(name)
    await consumer.close()
    assert len(got) == 50, got
    assert got[0] == (0, "m0") and got[-1] == (49, "b29"), (got[0], got[-1])
    assert stored == 49, stored


async def super_stream():
    name = "compat.rstream.super." + uuid.uuid4().hex[:6]

    async def key(msg):
        return msg.application_properties["k"]

    producer = SuperStreamProducer(host, **creds, super_stream=name, routing=RouteType.Hash, routing_extractor=key,
                                   super_stream_creation_option=SuperStreamCreationOption(n_partitions=3))
    await producer.start()
    for i in range(30):
        await producer.send(AMQPMessage(body=f"s{i}".encode(), application_properties={"k": f"id{i}"}))
    await asyncio.sleep(1)
    await producer.close()

    seen = []
    consumer = SuperStreamConsumer(host, **creds, super_stream=name)
    await consumer.start()

    async def on_message(msg, ctx):
        seen.append((ctx.stream, bytes(msg.body).decode()))

    await consumer.subscribe(on_message, decoder=amqp_decoder,
                             offset_specification=ConsumerOffsetSpecification(OffsetType.FIRST))
    await wait_for(lambda: len(seen) >= 30)
    await consumer.close()
    assert sorted(b for _, b in seen) == sorted(f"s{i}" for i in range(30)), seen
    assert len({s for s, _ in seen}) == 3, seen


async def main():
    await stream()
    await super_stream()
    print("rstream: ok")


asyncio.run(main())
