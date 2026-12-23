"""Workload and checks of the chaos test (see run.sh).

While run.sh partitions, pauses and kills nodes, publishers on every node
publish to a quorum queue and a durable classic queue with confirms,
consumers drain them, and a writer declares exchanges through random nodes.
When /out/stop appears the publishers stop, the consumers drain both queues,
and the checks run:

- every confirmed message was consumed (none lost), and nothing was consumed
  that was never published;
- the same of a replicated stream, read in full from every node: each holds
  every confirmed message, none that was never published, and all three
  return the same messages at the same offsets;
- every exchange whose declare succeeded exists on every node, and the nodes
  agree on the exchanges, queues and quorum queue members.

The outcome goes to /out/result.json; the exit code is 1 when a check fails.
"""
import base64
import json
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.request

import pika

OUT = "/out"
NODES = ["c1", "c2", "c3"]
QUEUES = {"qq": {"x-queue-type": "quorum"}, "cq": {}}
STREAM = "st"  # a stream is not drained: it is read in full at the end
ALL = dict(QUEUES, **{STREAM: {"x-queue-type": "stream"}})
stop = threading.Event()
lock = threading.Lock()
published = {q: set() for q in ALL}  # attempted
confirmed = {q: set() for q in ALL}
confirmed_at = {}  # body id -> when it was confirmed
received = {q: [] for q in QUEUES}
declared = set()
counters = {"publish_errors": 0, "consumer_restarts": 0, "declare_errors": 0}


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def connect(host):
    return pika.BlockingConnection(pika.ConnectionParameters(
        host, heartbeat=10, blocked_connection_timeout=90, socket_timeout=10,
        stack_timeout=20, connection_attempts=1))


def api(host, path):
    req = urllib.request.Request(f"http://{host}:15672/api{path}")
    req.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    with urllib.request.urlopen(req, timeout=30) as res:
        return json.loads(res.read())


def bump(name):
    with lock:
        counters[name] += 1


def setup():
    deadline = time.time() + 120
    while True:
        try:
            conn = connect("c1")
            ch = conn.channel()
            for q, args in ALL.items():
                ch.queue_declare(q, durable=True, arguments=args)
            conn.close()
            return
        except Exception as e:  # noqa: BLE001
            if time.time() > deadline:
                raise
            log(f"setup: {e!r}")
            time.sleep(2)


def publisher(pid):
    rnd = random.Random(pid)
    seq = 0
    node = NODES[pid % len(NODES)]
    while not stop.is_set():
        try:
            conn = connect(node)
            ch = conn.channel()
            ch.confirm_delivery()
            while not stop.is_set():
                q = rnd.choice(list(ALL))
                seq += 1
                body = f"{pid}-{seq}"
                size = 65536 if rnd.random() < 0.01 else 100
                payload = (body + " ").ljust(size, "x").encode()
                with lock:
                    published[q].add(body)
                ch.basic_publish("", q, payload, pika.BasicProperties(delivery_mode=2), mandatory=True)
                with lock:
                    confirmed[q].add(body)
                    confirmed_at[body] = time.time()
        except Exception as e:  # noqa: BLE001
            bump("publish_errors")
            log(f"publisher {pid} on {node}: {type(e).__name__}")
            node = rnd.choice(NODES)
            time.sleep(1)
        finally:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass


def consumer(q, drained):
    rnd = random.Random(q)
    idle_since = [time.time()]

    def on_message(ch, method, props, body):
        with lock:
            received[q].append(body.split(b" ", 1)[0].decode())
        idle_since[0] = time.time()
        ch.basic_ack(method.delivery_tag)

    node = rnd.choice(NODES)
    while True:
        conn = None
        try:
            conn = connect(node)
            ch = conn.channel()
            ch.basic_qos(prefetch_count=50)
            ch.basic_consume(q, on_message)
            while True:
                conn.process_data_events(1)
                if not ch.consumer_tags:
                    # The broker cancelled the consumer (its queue's node
                    # went down): consume again.
                    raise RuntimeError("consumer cancelled")
                if stop.is_set() and time.time() - idle_since[0] > 15:
                    if ch.queue_declare(q, passive=True).method.message_count == 0:
                        drained.set()
                        conn.close()
                        return
        except Exception as e:  # noqa: BLE001
            bump("consumer_restarts")
            log(f"consumer {q} on {node}: {type(e).__name__}")
            node = rnd.choice(NODES)
            time.sleep(1)
        finally:
            try:
                if conn and conn.is_open:
                    conn.close()
            except Exception:  # noqa: BLE001
                pass


def read_stream(node):
    """The whole stream as one node serves it: (offset, body id) in order."""
    out = []
    conn = connect(node)
    try:
        ch = conn.channel()
        ch.basic_qos(prefetch_count=200)
        for method, props, body in ch.consume(STREAM, arguments={"x-stream-offset": "first"},
                                              inactivity_timeout=20):
            if method is None:
                break
            out.append((props.headers["x-stream-offset"], body.split(b" ", 1)[0].decode()))
            ch.basic_ack(method.delivery_tag)
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
    return out


def check_stream(res):
    """Every node holds every confirmed message, alike."""
    deadline = time.time() + 300
    reads, problem = {}, "not read"
    while time.time() < deadline:
        reads = {}
        try:
            for node in NODES:
                reads[node] = read_stream(node)
        except Exception as e:  # noqa: BLE001
            problem = f"reading: {e!r}"
            time.sleep(10)
            continue
        first = reads[NODES[0]]
        with lock:
            confirmed_ids = set(confirmed[STREAM])
        have = {b for _, b in first}
        if any(r != first for r in reads.values()):
            problem = "the nodes return different messages: " + ", ".join(
                f"{n}={len(r)}" for n, r in reads.items())
        elif confirmed_ids - have:
            problem = f"{len(confirmed_ids - have)} confirmed messages missing"
        else:
            problem = ""
            break
        time.sleep(10)
    with lock:
        confirmed_ids, attempted = set(confirmed[STREAM]), set(published[STREAM])
    first = reads.get(NODES[0], [])
    have = {b for _, b in first}
    offsets = [o for o, _ in first]
    r = {"published": len(attempted), "confirmed": len(confirmed_ids), "stored": len(first),
         "distinct": len(have), "lost_count": len(confirmed_ids - have),
         "lost": sorted(confirmed_ids - have)[:20], "phantom": sorted(have - attempted)[:20],
         "nodes": {n: len(v) for n, v in reads.items()}}
    res[STREAM] = r
    if problem:
        res["failures"].append(f"{STREAM}: {problem}")
    if have - attempted:
        res["failures"].append(f"{STREAM}: {len(have - attempted)} messages never published")
    if offsets != sorted(offsets) or len(set(offsets)) != len(offsets):
        res["failures"].append(f"{STREAM}: offsets are not increasing")


def depth_sampler():
    """Every 30 seconds, how many messages each queue holds, from any node."""
    rnd = random.Random(11)
    with open(f"{OUT}/depth.csv", "w") as f:
        f.write("time,qq_ready,qq_unacked,cq_ready,cq_unacked,st_messages\n")
    while not stop.is_set():
        row = [str(int(time.time()))]
        try:
            for q in QUEUES:
                info = api(rnd.choice(NODES), f"/queues/%2F/{q}")
                row += [str(info.get("messages_ready")), str(info.get("messages_unacknowledged"))]
            row.append(str(api(rnd.choice(NODES), f"/queues/%2F/{STREAM}").get("messages")))
            with open(f"{OUT}/depth.csv", "a") as f:
                f.write(",".join(row) + "\n")
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)


def late_drain(q, wanted, seconds=30):
    """Reads q again for a while: a message that was only late arrives here."""
    found = set()
    try:
        conn = connect(NODES[0])
        ch = conn.channel()
        end = time.time() + seconds
        while time.time() < end:
            m, _, body = ch.basic_get(q, auto_ack=True)
            if m is None:
                time.sleep(1)
                continue
            found.add(body.split(b" ", 1)[0].decode())
        conn.close()
    except Exception as e:  # noqa: BLE001
        log(f"late drain of {q}: {e!r}")
    return found & set(wanted)


def declarer():
    rnd = random.Random(7)
    n = 0
    while not stop.is_set():
        n += 1
        name = f"chaos-x-{n}"
        try:
            conn = connect(rnd.choice(NODES))
            conn.channel().exchange_declare(name, "fanout", durable=True)
            with lock:
                declared.add(name)
            conn.close()
        except Exception:  # noqa: BLE001
            bump("declare_errors")
        time.sleep(2)


def cluster_view():
    """What every node says about exchanges, queues and the quorum queue."""
    views = {}
    for node in NODES:
        exchanges = sorted(x["name"] for x in api(node, "/exchanges/%2F") if x["name"].startswith("chaos-x-"))
        queues = {q["name"]: q for q in api(node, "/queues/%2F")}
        views[node] = {"exchanges": exchanges, "queues": sorted(queues),
                       "qq_members": sorted(queues.get("qq", {}).get("members", [])),
                       "qq_online": sorted(queues.get("qq", {}).get("online", [])),
                       "st_members": sorted(queues.get(STREAM, {}).get("members", []))}
    return views


def main():
    setup()
    log("workload started")
    threads = [threading.Thread(target=publisher, args=(i,), daemon=True) for i in range(6)]
    threads.append(threading.Thread(target=declarer, daemon=True))
    threading.Thread(target=depth_sampler, daemon=True).start()
    drained = {q: threading.Event() for q in QUEUES}
    consumers = [threading.Thread(target=consumer, args=(q, drained[q]), daemon=True) for q in QUEUES]
    for t in threads + consumers:
        t.start()
    while not os.path.exists(f"{OUT}/stop"):
        time.sleep(1)
    log("stopping the publishers")
    stop.set()
    for t in threads:
        t.join(120)
    for q, ev in drained.items():
        deadline = time.time() + 600
        while not ev.wait(30) and time.time() < deadline:
            with lock:
                log(f"draining {q}: {len(received[q])} received")
        if not ev.is_set():
            log(f"{q} not drained")
    res = {"counters": counters, "failures": []}
    check_stream(res)
    with lock:
        for q in QUEUES:
            got = set(received[q])
            lost = sorted(confirmed[q] - got)
            late = set()
            if lost:
                # Is it lost, or was the queue given up as drained too soon?
                lock.release()
                try:
                    late = late_drain(q, lost)
                finally:
                    lock.acquire()
                lost = [b for b in lost if b not in late]
            phantom = sorted(got - published[q])
            res[q] = {"published": len(published[q]), "confirmed": len(confirmed[q]),
                      "received": len(received[q]), "duplicates": len(received[q]) - len(got),
                      "lost": lost[:20], "lost_count": len(lost), "phantom": phantom[:20],
                      "late_after_drain": len(late),
                      "lost_confirmed_at": {b: int(confirmed_at.get(b, 0)) for b in lost[:20]}}
            if lost:
                res["failures"].append(f"{q}: {len(lost)} confirmed messages lost")
            if phantom:
                res["failures"].append(f"{q}: {len(phantom)} messages never published")
            if not drained[q].is_set():
                res["failures"].append(f"{q}: not drained")
                res[q]["nodes"] = {}
                for node in NODES:
                    try:
                        info = api(node, f"/queues/%2F/{q}")
                        res[q]["nodes"][node] = {k: info.get(k) for k in (
                            "node", "state", "messages", "messages_ready", "messages_unacknowledged",
                            "consumers", "leader", "online")}
                    except Exception as e:  # noqa: BLE001
                        res[q]["nodes"][node] = repr(e)
    # The nodes must converge.
    deadline = time.time() + 60
    while True:
        try:
            views = cluster_view()
            first = views[NODES[0]]
            agree = all(v == first for v in views.values())
            complete = declared <= set(first["exchanges"]) and len(first["qq_online"]) == 3
            if agree and complete or time.time() > deadline:
                break
        except Exception as e:  # noqa: BLE001
            views, agree, complete = {"error": repr(e)}, False, False
            if time.time() > deadline:
                break
        time.sleep(2)
    res["views_agree"] = agree
    res["declared"] = len(declared)
    if not agree:
        res["failures"].append("the nodes disagree")
        res["views"] = views
    if agree and not complete:
        missing = sorted(declared - set(first["exchanges"]))
        res["failures"].append(f"exchanges declared but missing: {missing[:20]}; qq online: {first['qq_online']}")
    with open(f"{OUT}/result.json", "w") as f:
        json.dump(res, f, indent=1)
    log(json.dumps({k: v for k, v in res.items() if k != "views"}, indent=1))
    sys.exit(1 if res["failures"] else 0)


if __name__ == "__main__":
    main()
