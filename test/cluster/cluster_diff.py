"""Differential cluster scenario, run against a RabbitMQ and a BunnyMQ cluster.

`run <target>` plays the scenario against the cluster of n1, n2 and n3 the
driver's network has, writing what it observes to /out/<target>.json. run.sh
stops and starts nodes between the phases: the driver signals the end of a
phase with /out/<target>.ready-<phase> and waits for /out/<target>.go-<next>.
`compare` diffs the two results.
"""
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import pika

OUT = "/out"


def api(host, method, path, body=None):
    req = urllib.request.Request(f"http://{host}:15672/api{path}", method=method,
                                 data=None if body is None else json.dumps(body).encode())
    req.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    req.add_header("content-type", "application/json")
    try:
        res = urllib.request.urlopen(req, timeout=60)
        data = res.read()
        return res.status, (json.loads(data) if data else None)
    except urllib.error.HTTPError as e:
        return e.code, None


def connect(host):
    return pika.BlockingConnection(pika.ConnectionParameters(
        host, heartbeat=0, blocked_connection_timeout=120, socket_timeout=120,
        stack_timeout=120, connection_attempts=10, retry_delay=1))


def outcome(fn):
    """Runs fn on a fresh connection and channel: its result, or the error."""
    try:
        conn = connect(fn.host)
    except Exception as e:  # noqa: BLE001
        return {"connect_error": type(e).__name__}
    ch = conn.channel()
    try:
        return {"ok": fn(ch)}
    except pika.exceptions.ChannelClosedByBroker as e:
        return {"channel_closed": [e.reply_code, e.reply_text]}
    except pika.exceptions.ConnectionClosedByBroker as e:
        return {"connection_closed": [e.reply_code, e.reply_text]}
    except pika.exceptions.NackError:
        return {"nacked": True}
    except Exception as e:  # noqa: BLE001
        return {"error": type(e).__name__}
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass


def on(host):
    def wrap(fn):
        fn.host = host
        return fn
    return wrap


def queues():
    _, qs = api("n1", "GET", "/queues")
    return sorted((q["name"], q.get("node"), q.get("state"), q.get("messages")) for q in qs or [])


def qq_view():
    status, q = api("n1", "GET", "/queues/%2F/qq")
    if status != 200:
        return status
    return [q.get("node"), q.get("leader"), sorted(q.get("members") or []), sorted(q.get("online") or []),
            q.get("type"), q.get("state")]


def wait_qq(cond, timeout=30):
    deadline = time.time() + timeout
    while True:
        view = qq_view()
        if time.time() > deadline or cond(view):
            return view
        time.sleep(1)


def publish_confirmed(queue, body):
    def fn(ch):
        ch.confirm_delivery()
        ch.basic_publish("", queue, body, pika.BasicProperties(delivery_mode=2))
        return "confirmed"
    return fn


def get_one(queue):
    def fn(ch):
        m, _, body = ch.basic_get(queue, auto_ack=True)
        return None if m is None else [body.decode(), m.redelivered]
    return fn


def sync(target, phase):
    open(f"{OUT}/{target}.ready-{phase}", "w").close()
    while not os.path.exists(f"{OUT}/{target}.go-{phase + 1}"):
        time.sleep(0.5)


def run(target):
    res = {}

    # Phase 1: every node up.
    c2 = connect("n2")
    ch2 = c2.channel()
    ch2.queue_declare("cq", durable=True)
    ch2.queue_declare("tq", durable=False)
    ch2.queue_declare("ex", exclusive=True)
    ch2.exchange_declare("x", "topic", durable=True)
    ch2.queue_bind("cq", "x", "a.#")
    c1 = connect("n1")
    ch1 = c1.channel()
    ch1.queue_declare("mq", durable=True)
    ch1.confirm_delivery()
    for i in range(3):
        ch1.basic_publish("x", "a.b", b"m%d" % i, pika.BasicProperties(delivery_mode=2))
    c3 = connect("n3")
    ch3 = c3.channel()
    res["p1_passive_from_n3"] = ch3.queue_declare("cq", passive=True).method.message_count
    res["p1_get_from_n3"] = ch3.basic_get("cq", auto_ack=True)[2].decode()
    ch3.basic_qos(prefetch_count=1)
    got = []
    tag = ch3.basic_consume("cq", lambda ch, m, p, body: got.append((m.delivery_tag, body)))
    deadline = time.time() + 10
    while not got and time.time() < deadline:
        c3.process_data_events(0.2)
    c3.process_data_events(0.5)
    res["p1_consumed_with_prefetch_1"] = [b.decode() for _, b in got]
    ch3.basic_ack(got[0][0])
    ch3.basic_cancel(tag)
    # A quorum queue declared on n2, its leader, used from the others.
    ch2.queue_declare("qq", durable=True, arguments={"x-queue-type": "quorum"})
    chq = c1.channel()
    chq.confirm_delivery()
    for i in range(3):
        chq.basic_publish("", "qq", b"q%d" % i, pika.BasicProperties(delivery_mode=2))
    m, _, body = ch3.basic_get("qq", auto_ack=False)
    res["p1_qq_get"] = [body.decode(), m.redelivered]
    ch3.basic_ack(m.delivery_tag)
    res["p1_qq_passive"] = c1.channel().queue_declare("qq", passive=True).method.message_count
    try:
        ch1.queue_declare("ex", passive=True)
        res["p1_other_nodes_exclusive"] = "ok"
    except pika.exceptions.ChannelClosedByBroker as e:
        res["p1_other_nodes_exclusive"] = [e.reply_code, e.reply_text]
    c3.close()
    # Statistics lag behind (RabbitMQ emits them every 5 seconds): wait for
    # them to agree with what the queue says.
    depth = c1.channel().queue_declare("cq", passive=True).method.message_count
    deadline = time.time() + 30
    while True:
        time.sleep(1)
        res["p1_queues"] = queues()
        _, conns = api("n1", "GET", "/connections")
        if time.time() > deadline or (any(q[0] == "cq" and q[3] == depth for q in res["p1_queues"])
                                      and all(q[3] is not None for q in res["p1_queues"]) and len(conns) == 2):
            break
    res["p1_queues"] = [q for q in res["p1_queues"] if q[0] != "qq"]
    res["p1_qq"] = wait_qq(lambda v: isinstance(v, list) and len(v[3]) == 3)
    _, nodes = api("n1", "GET", "/nodes")
    # cluster_links fill in as RabbitMQ collects statistics: not compared.
    res["p1_nodes"] = sorted((n["name"], n["running"], "cluster_links" in n) for n in nodes)
    _, ov = api("n1", "GET", "/overview")
    res["p1_overview_listeners"] = sorted({(l["node"], l["protocol"], l["port"]) for l in ov["listeners"]
                                          if l["protocol"] in ("amqp", "clustering", "http")})
    res["p1_overview_connections"] = ov["object_totals"]["connections"]
    _, conns = api("n1", "GET", "/connections")
    res["p1_connection_nodes"] = sorted(c["node"] for c in conns)
    _, chans = api("n1", "GET", "/channels")
    res["p1_channel_nodes"] = sorted(c["node"] for c in chans)
    c1.close()
    sync(target, 1)

    # Phase 2: n2, which holds cq, tq and ex, is down.
    time.sleep(8)
    res["p2_passive_cq"] = outcome(on("n1")(lambda ch: ch.queue_declare("cq", passive=True).method.message_count))
    res["p2_declare_cq"] = outcome(on("n1")(lambda ch: ch.queue_declare("cq", durable=True).method.queue))
    res["p2_passive_tq"] = outcome(on("n1")(lambda ch: ch.queue_declare("tq", passive=True).method.message_count))
    res["p2_passive_ex"] = outcome(on("n1")(lambda ch: ch.queue_declare("ex", passive=True).method.message_count))
    res["p2_get_cq"] = outcome(on("n1")(lambda ch: ch.basic_get("cq")[0] is not None))
    res["p2_consume_cq"] = outcome(on("n1")(lambda ch: bool(ch.basic_consume("cq", lambda *a: None))))

    def publish(ch):
        ch.confirm_delivery()
        ch.basic_publish("", "cq", b"lost")
        return "confirmed"
    res["p2_publish_cq_confirmed"] = outcome(on("n1")(publish))
    res["p2_bind_cq"] = outcome(on("n1")(lambda ch: ch.queue_bind("cq", "amq.direct", "k") and "bound"))
    res["p2_delete_cq"] = outcome(on("n1")(lambda ch: ch.queue_delete("cq") and "deleted"))
    _, nodes = api("n1", "GET", "/nodes")
    res["p2_nodes"] = sorted((n["name"], n["running"]) for n in nodes)
    res["p2_down_node_keys"] = sorted(next(n for n in nodes if not n["running"]).keys())
    res["p2_queues"] = [q for q in queues() if q[0] in ("cq", "mq", "tq", "ex")]
    # The quorum queue lost its leader: another member leads.
    res["p2_qq_publish"] = outcome(on("n1")(publish_confirmed("qq", b"q3")))
    res["p2_qq_get"] = outcome(on("n3")(get_one("qq")))
    res["p2_qq_passive"] = outcome(on("n1")(lambda ch: ch.queue_declare("qq", passive=True).method.message_count))
    view = wait_qq(lambda v: isinstance(v, list) and v[1] not in (None, "rabbit@n2") and len(v[3]) == 2)
    res["p2_qq"] = view if not isinstance(view, list) else [view[1] != "rabbit@n2", view[0] == view[1]] + view[2:]
    status, q = api("n1", "GET", "/queues/%2F/cq")
    res["p2_queue_page_state"] = [status, q and q.get("state")]
    sync(target, 2)

    # Phase 3: n2 is back.
    time.sleep(3)
    res["p3_passive_cq"] = outcome(on("n1")(lambda ch: ch.queue_declare("cq", passive=True).method.message_count))
    res["p3_passive_tq"] = outcome(on("n1")(lambda ch: ch.queue_declare("tq", passive=True).method.message_count))
    res["p3_get_cq"] = outcome(on("n3")(lambda ch: ch.basic_get("cq", auto_ack=True)[2].decode()))
    _, nodes = api("n1", "GET", "/nodes")
    res["p3_nodes"] = sorted((n["name"], n["running"]) for n in nodes)
    view = wait_qq(lambda v: isinstance(v, list) and len(v[3]) == 3)
    res["p3_qq"] = view if not isinstance(view, list) else view[2:]
    res["p3_qq_passive"] = outcome(on("n1")(lambda ch: ch.queue_declare("qq", passive=True).method.message_count))
    res["p3_qq_get"] = outcome(on("n2")(get_one("qq")))
    sync(target, 3)

    # Phase 4: n2 and n3 are down; n1 is a minority.
    time.sleep(5)
    res["p4_passive_mq"] = outcome(on("n1")(lambda ch: ch.queue_declare("mq", passive=True).method.message_count))
    res["p4_redeclare_mq"] = outcome(on("n1")(lambda ch: ch.queue_declare("mq", durable=True).method.queue))

    def publish_mq(ch):
        ch.confirm_delivery()
        ch.basic_publish("", "mq", b"minority")
        return "confirmed"
    res["p4_publish_mq"] = outcome(on("n1")(publish_mq))
    res["p4_declare_exchange"] = outcome(on("n1")(lambda ch: ch.exchange_declare("newx", "direct") and "declared"))
    res["p4_declare_queue"] = outcome(on("n1")(lambda ch: ch.queue_declare("newq").method.queue))
    res["p4_bind"] = outcome(on("n1")(lambda ch: ch.queue_bind("mq", "amq.direct", "k2") and "bound"))
    # Without a majority the quorum queue takes no messages.
    # The member answers with its own copy, which may not have applied the
    # last entries when the others went down: RabbitMQ's count varies from
    # run to run (0 or 1), so only the answer is compared.
    res["p4_qq_passive"] = outcome(on("n1")(lambda ch: ch.queue_declare("qq", passive=True) and "answered"))
    res["p4_qq_publish"] = outcome(on("n1")(publish_confirmed("qq", b"lost")))

    with open(f"{OUT}/{target}.json", "w") as f:
        json.dump(res, f, indent=1, sort_keys=True)
    open(f"{OUT}/{target}.ready-4", "w").close()


def cli_outputs(target):
    """The rabbitmq-queues outputs run.sh kept, without what differs from one
    run to the next: log indexes, terms, the order of unordered lists."""
    out = {}
    prefix = f"{target}.cli."
    for name in os.listdir(OUT):
        if not name.startswith(prefix):
            continue
        with open(f"{OUT}/{name}") as f:
            text = f.read()
        key = "cli_" + name[len(prefix):]
        if "_status" in key and text.startswith("["):
            body, _, code = text.rpartition("]")
            rows = [json.loads(l.lstrip(",")) for l in body.splitlines()[1:]]
            # Which member wins an election varies: keep how many lead.
            out[key] = ([[r["Node Name"], r["Membership"], r["Raft State"] == "noconnection"] for r in rows]
                        + [sorted(r["Raft State"] for r in rows), code.strip()])
        elif "_critical_json" in key:
            res, _, code = text.partition("\n")
            res = json.loads(res)
            res["queues"] = sorted(res.get("queues", []), key=lambda q: q["name"])
            out[key] = [res, code.strip()]
        elif "_critical" in key:
            lines = text.splitlines()
            out[key] = lines[:1] + sorted(lines[1:-1]) + lines[-1:]
        else:
            out[key] = text
    return out


def compare():
    with open(f"{OUT}/rabbitmq.json") as f:
        want = json.load(f) | cli_outputs("rabbitmq")
    with open(f"{OUT}/bunnymq.json") as f:
        got = json.load(f) | cli_outputs("bunnymq")
    failed = 0
    for key in sorted(set(want) | set(got)):
        if want.get(key) != got.get(key):
            failed += 1
            print(f"DIFF {key}\n  rabbitmq: {json.dumps(want.get(key))}\n  bunnymq:  {json.dumps(got.get(key))}")
    print(f"{len(want) - failed} of {len(want)} observations match")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    if sys.argv[1] == "run":
        run(sys.argv[2])
    else:
        compare()
