"""Workload of the memory test (see run.sh).

  memory.py publish FIRST LAST   publish messages FIRST..LAST-1 with confirms
  memory.py leader               print the quorum queue's leader (n1, n2, n3)
  memory.py consume TOTAL        consume, check every body, and check that
                                 messages 0..TOTAL-1 all arrived

Message i has a body of SIZE bytes that only message i has, so a body read
back from the wrong place, or truncated, is caught.
"""
import base64
import hashlib
import json
import sys
import threading
import time
import urllib.request

import pika

QUEUE = "qq"
SIZE = 10 * 1024
PUBLISHERS = 8


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def body(i):
    seed = hashlib.sha256(str(i).encode()).digest()
    return (b"%08d" % i + seed * (SIZE // len(seed) + 1))[:SIZE]


def connect(host):
    return pika.BlockingConnection(pika.ConnectionParameters(
        host, heartbeat=30, blocked_connection_timeout=300, socket_timeout=30,
        stack_timeout=60, connection_attempts=1))


def api(path):
    req = urllib.request.Request(f"http://b1:15672/api{path}")
    req.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    with urllib.request.urlopen(req, timeout=30) as res:
        return json.loads(res.read())


def publish(first, last):
    conn = connect("b1")
    conn.channel().queue_declare(QUEUE, durable=True, arguments={"x-queue-type": "quorum"})
    conn.close()
    failed = []

    def run(k):
        todo = list(range(first + k, last, PUBLISHERS))
        retries = 0
        while todo:
            try:
                conn = connect(["b1", "b2"][k % 2])
                ch = conn.channel()
                ch.confirm_delivery()
                while todo:
                    ch.basic_publish("", QUEUE, body(todo[0]),
                                     pika.BasicProperties(delivery_mode=2), mandatory=True)
                    todo.pop(0)
                conn.close()
            except Exception as e:  # noqa: BLE001
                retries += 1
                if retries > 20:
                    failed.append(f"publisher {k}: {e!r}")
                    return
                log(f"publisher {k}: {e!r}, retrying")
                time.sleep(2)

    threads = [threading.Thread(target=run, args=(k,)) for k in range(PUBLISHERS)]
    start = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if failed:
        sys.exit("\n".join(failed))
    took = time.time() - start
    log(f"published {last - first} messages ({(last - first) * SIZE >> 20} MiB) in {took:.0f}s")


def leader():
    print(api(f"/queues/%2F/{QUEUE}")["leader"].split("@")[1])


def consume(total):
    seen = set()
    bad = []
    deadline = time.time() + 1200
    while len(seen) < total and time.time() < deadline:
        try:
            conn = connect("b2")
            ch = conn.channel()
            ch.basic_qos(prefetch_count=200)
            for method, _, data in ch.consume(QUEUE, inactivity_timeout=60):
                if method is None:
                    break
                i = int(data[:8])
                if data != body(i):
                    bad.append(i)
                seen.add(i)
                ch.basic_ack(method.delivery_tag)
                if len(seen) % 10000 == 0:
                    log(f"consumed {len(seen)}")
                if len(seen) >= total:
                    break
            ch.cancel()
            left = ch.queue_declare(QUEUE, passive=True).method.message_count
            conn.close()
        except Exception as e:  # noqa: BLE001
            log(f"consumer: {e!r}, retrying")
            time.sleep(2)
            continue
        if len(seen) >= total:
            break
    missing = total - len(seen & set(range(total)))
    log(f"consumed {len(seen)} distinct messages: {missing} missing, {len(bad)} wrong bodies, {left} left in the queue")
    if missing or bad or left:
        sys.exit(1)


if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd == "publish":
        publish(int(sys.argv[2]), int(sys.argv[3]))
    elif cmd == "leader":
        leader()
    elif cmd == "consume":
        consume(int(sys.argv[2]))
    else:
        sys.exit(f"unknown command {cmd}")
