"""Soak test client for BunnyMQ (or RabbitMQ).

    python soak.py run      mixed load for SOAK_DURATION seconds while run.sh
                            kills and restarts the broker; then drains and
                            checks that no confirmed message was lost
    python soak.py disk     fills a small disk until the disk alarm blocks
                            publishers, then drains and checks they resume
    python soak.py enospc   fills a small disk completely (no alarm margin),
                            then checks nothing confirmed was lost and the
                            broker works again once drained
    python soak.py report   summarises results/*.json and memory.csv

Every message carries its publisher, sequence number and size in its headers
and a body derived from them, so the consumer can tell a lost message from a
duplicate (allowed after a crash) or a corrupt one (never allowed).
"""
import base64
import hashlib
import json
import os
import random
import sys
import threading
import time
import urllib.request
from pathlib import Path

import pika
from pika.exceptions import NackError, UnroutableError

HOST = os.environ.get("BROKER_HOST", "broker")
USER = os.environ.get("BROKER_USER", "soak")
PASSWORD = os.environ.get("BROKER_PASSWORD", "soak")
RESULTS = Path(os.environ.get("RESULTS_DIR", "/results"))
EXCHANGE = "soak"
QUEUES = {"soak.classic": {"x-queue-type": "classic"},
          "soak.quorum": {"x-queue-type": "quorum"}}


def env_int(name, default):
    return int(os.environ.get(name, default))


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def params():
    return pika.ConnectionParameters(
        HOST, credentials=pika.PlainCredentials(USER, PASSWORD),
        heartbeat=10, connection_attempts=1, socket_timeout=5,
        blocked_connection_timeout=None)


def make_body(pub, seq, size):
    seed = hashlib.sha256(f"{pub}:{seq}".encode()).digest()
    return (seed * (size // len(seed) + 1))[:size]


def api(path):
    req = urllib.request.Request(f"http://{HOST}:15672/api/{path}")
    req.add_header("Authorization", "Basic " + base64.b64encode(f"{USER}:{PASSWORD}".encode()).decode())
    with urllib.request.urlopen(req, timeout=5) as res:
        return json.load(res)


class Ledger:
    """Per-publisher bitmaps of confirmed and received sequence numbers."""

    def __init__(self):
        self.lock = threading.Lock()
        self.confirmed = {}
        self.received = {}
        self.counts = {"published": 0, "confirmed": 0, "nacked": 0, "in_flight_on_error": 0,
                       "received": 0, "duplicates": 0, "corrupt": 0, "unknown": 0}

    @staticmethod
    def _set(maps, pub, seq):
        bits = maps.setdefault(pub, bytearray())
        byte, bit = divmod(seq, 8)
        if byte >= len(bits):
            bits.extend(b"\0" * (byte - len(bits) + 4096))
        was = bits[byte] >> bit & 1
        bits[byte] |= 1 << bit
        return was

    def count(self, key, n=1):
        with self.lock:
            self.counts[key] += n

    def confirm(self, pub, seq):
        with self.lock:
            self._set(self.confirmed, pub, seq)
            self.counts["confirmed"] += 1

    def receive(self, props, body):
        headers = props.headers or {}
        pub, seq, size = headers.get("p"), headers.get("s"), headers.get("n")
        with self.lock:
            if pub is None or seq is None:
                self.counts["unknown"] += 1
                return
            self.counts["received"] += 1
            if body != make_body(pub, seq, size):
                self.counts["corrupt"] += 1
            if self._set(self.received, pub, seq):
                self.counts["duplicates"] += 1

    def lost(self):
        """Confirmed messages never received."""
        with self.lock:
            total = 0
            for pub, conf in self.confirmed.items():
                recv = self.received.get(pub, bytearray())
                c = int.from_bytes(conf, "little")
                r = int.from_bytes(recv, "little")
                total += (c & ~r).bit_count()
            return total

    def backlog(self):
        with self.lock:
            return self.counts["confirmed"] - (self.counts["received"] - self.counts["duplicates"])

    def snapshot(self):
        with self.lock:
            return dict(self.counts)


ledger = Ledger()
stop_publishers = threading.Event()
stop_consumers = threading.Event()
consumers_paused = threading.Event()
reconnects = {"publisher": 0, "consumer": 0, "churn": 0}
churn = {"cycles": 0}


def setup():
    deadline = time.monotonic() + 120
    while True:
        try:
            conn = pika.BlockingConnection(params())
            ch = conn.channel()
            ch.exchange_declare(EXCHANGE, "direct", durable=True)
            for q, args in QUEUES.items():
                ch.queue_declare(q, durable=True, arguments=args)
                ch.queue_bind(q, EXCHANGE, routing_key=q)
            conn.close()
            return
        except Exception as exc:
            if time.monotonic() > deadline:
                raise SystemExit(f"broker not reachable: {exc}")
            time.sleep(1)


def publisher(pub, queue, rate, sizes, max_backlog):
    seq = 0
    while not stop_publishers.is_set():
        try:
            conn = pika.BlockingConnection(params())
            ch = conn.channel()
            ch.confirm_delivery()
            interval, next_at = 1.0 / rate, time.monotonic()
            while not stop_publishers.is_set():
                if ledger.backlog() > max_backlog:
                    conn.sleep(0.2)
                    continue
                now = time.monotonic()
                if now < next_at:
                    conn.sleep(next_at - now)
                next_at = max(next_at + interval, time.monotonic() - 1)
                seq += 1
                size = random.choice(sizes)
                props = pika.BasicProperties(delivery_mode=2, headers={"p": pub, "s": seq, "n": size})
                ledger.count("published")
                try:
                    ch.basic_publish(EXCHANGE, queue, make_body(pub, seq, size), props, mandatory=True)
                except (NackError, UnroutableError):
                    ledger.count("nacked")
                    continue
                ledger.confirm(pub, seq)
            conn.close()
        except Exception:
            ledger.count("in_flight_on_error")
            reconnects["publisher"] += 1
            time.sleep(1)


def consumer(queue):
    while not stop_consumers.is_set():
        if consumers_paused.is_set():
            time.sleep(0.2)
            continue
        try:
            conn = pika.BlockingConnection(params())
            ch = conn.channel()
            ch.basic_qos(prefetch_count=200)
            for method, props, body in ch.consume(queue, inactivity_timeout=1):
                if stop_consumers.is_set() or consumers_paused.is_set():
                    break
                if method is None:
                    continue
                ledger.receive(props, body)
                ch.basic_ack(method.delivery_tag)
            ch.cancel()
            conn.close()
        except Exception:
            reconnects["consumer"] += 1
            time.sleep(1)


def churner():
    """Short-lived connections, exclusive queues and transient exchanges."""
    while not stop_publishers.is_set():
        try:
            conn = pika.BlockingConnection(params())
            ch = conn.channel()
            ex = f"soak.tmp.{random.getrandbits(32):x}"
            ch.exchange_declare(ex, "fanout", auto_delete=True)
            q = ch.queue_declare("", exclusive=True).method.queue
            ch.queue_bind(q, ex)
            for _ in range(10):
                ch.basic_publish(ex, "", b"c" * 512)
            got = 0
            deadline = time.monotonic() + 5
            while got < 10 and time.monotonic() < deadline:
                method, _, _ = ch.basic_get(q, auto_ack=True)
                got += method is not None
            ch.exchange_delete(ex)
            conn.close()
            churn["cycles"] += 1
        except Exception:
            reconnects["churn"] += 1
            time.sleep(1)
        time.sleep(0.05)


def start(fn, *args):
    t = threading.Thread(target=fn, args=args, daemon=True)
    t.start()
    return t


def drain(timeout):
    """Consumes until every confirmed message arrived or nothing new comes."""
    consumers_paused.clear()
    last, last_change = -1, time.monotonic()
    while time.monotonic() - last_change < timeout:
        lost = ledger.lost()
        if lost == 0:
            return 0
        received = ledger.snapshot()["received"]
        if received != last:
            last, last_change = received, time.monotonic()
        time.sleep(1)
    return ledger.lost()


def queue_depths():
    conn = pika.BlockingConnection(params())
    ch = conn.channel()
    depths = {q: ch.queue_declare(q, passive=True).method.message_count for q in QUEUES}
    conn.close()
    return depths


def save(name, result):
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / f"{name}.json").write_text(json.dumps(result, indent=2))


def run():
    duration = env_int("SOAK_DURATION", 600)
    rate = env_int("SOAK_RATE", 600)
    publishers = env_int("SOAK_PUBLISHERS", 4)
    max_backlog = env_int("SOAK_MAX_BACKLOG", 50000)
    pause_every = env_int("SOAK_PAUSE_EVERY", 150)
    pause_for = env_int("SOAK_PAUSE_FOR", 30)
    sizes = [100, 1024, 4096, 16384]

    setup()
    log(f"running {duration} s at {rate} msg/s over {publishers} publishers")
    queues = list(QUEUES)
    for i in range(publishers):
        start(publisher, f"p{i}", queues[i % len(queues)], rate / publishers, sizes, max_backlog)
    for q in queues:
        start(consumer, q)
        start(consumer, q)
    start(churner)

    began = time.monotonic()
    next_pause = began + pause_every
    while time.monotonic() - began < duration:
        time.sleep(5)
        now = time.monotonic()
        if now >= next_pause and not consumers_paused.is_set():
            consumers_paused.set()
            pause_until = now + pause_for
            log(f"consumers paused for {pause_for} s")
        if consumers_paused.is_set() and now >= pause_until:
            consumers_paused.clear()
            next_pause = now + pause_every
        c = ledger.snapshot()
        if int(now - began) % 30 < 5:
            log(f"{int(now - began)} s: confirmed {c['confirmed']}, received {c['received']}, "
                f"backlog {ledger.backlog()}, duplicates {c['duplicates']}, corrupt {c['corrupt']}, "
                f"reconnects {reconnects}, churn cycles {churn['cycles']}")

    stop_publishers.set()
    time.sleep(3)
    lost = drain(timeout=120)
    depths = queue_depths()
    stop_consumers.set()
    c = ledger.snapshot()
    result = {"phase": "run", "duration": duration, "counts": c, "lost": lost,
              "queue_depths_after_drain": depths, "reconnects": reconnects,
              "churn_cycles": churn["cycles"],
              "ok": lost == 0 and c["corrupt"] == 0 and c["unknown"] == 0 and c["confirmed"] > 0}
    save("run", result)
    log(f"done: {json.dumps(result)}")
    return result["ok"]


def fill(phase, size, max_messages, expect_alarm):
    """Publishes `size`-byte persistent messages until blocked or refused."""
    setup()
    done = threading.Event()
    state = {"seq": 0, "error": None, "last_confirm": time.monotonic()}

    def pub():
        try:
            conn = pika.BlockingConnection(params())
            ch = conn.channel()
            ch.confirm_delivery()
            while not stop_publishers.is_set() and state["seq"] < max_messages:
                state["seq"] += 1
                seq = state["seq"]
                props = pika.BasicProperties(delivery_mode=2, headers={"p": phase, "s": seq, "n": size})
                try:
                    ch.basic_publish(EXCHANGE, "soak.classic", make_body(phase, seq, size), props)
                except NackError:
                    ledger.count("nacked")
                    continue
                ledger.confirm(phase, seq)
                state["last_confirm"] = time.monotonic()
            conn.close()
        except Exception as exc:
            state["error"] = f"{type(exc).__name__}: {exc}"
        finally:
            done.set()

    start(pub)
    # Wait until the publisher is refused, or stalls: then ask the management
    # API whether the alarm is on and the connection blocked. (pika's
    # BlockingConnection does not run the blocked callback while it waits
    # for a confirm.)
    while not done.is_set() and time.monotonic() - state["last_confirm"] < 10:
        time.sleep(0.5)
    confirmed_at_stop = ledger.snapshot()["confirmed"]
    result = {"phase": phase, "message_size": size, "publisher_error": state["error"],
              "confirmed_before_stop": confirmed_at_stop}
    try:
        node = api("nodes")[0]
        result["disk_free_alarm"] = node.get("disk_free_alarm")
        result["disk_free"] = node.get("disk_free")
        result["connection_states"] = sorted({c.get("state") for c in api("connections")})
        result["api_alive"] = True
    except Exception as exc:
        result["api_alive"] = False
        result["api_error"] = str(exc)
    result["blocked"] = not done.is_set() and "blocked" in result.get("connection_states", [])
    log(f"{phase}: stopped publishing after {confirmed_at_stop} confirmed messages: {json.dumps(result)}")

    if result["blocked"]:
        time.sleep(5)
        result["confirmed_while_blocked"] = ledger.snapshot()["confirmed"] - confirmed_at_stop

    stop_publishers.set()
    start(consumer, "soak.classic")
    lost = drain(timeout=60)
    result["lost"] = lost
    result["counts"] = ledger.snapshot()
    if result["blocked"]:
        # Unblocked, the publisher finishes its pending publish and stops.
        result["unblocked_after_drain"] = done.wait(60)

    # The broker must accept new messages once the disk has room again.
    stop_consumers.set()
    time.sleep(2)
    try:
        conn = pika.BlockingConnection(params())
        ch = conn.channel()
        ch.confirm_delivery()
        ch.basic_publish(EXCHANGE, "soak.classic", b"after", pika.BasicProperties(delivery_mode=2))
        method, _, body = ch.basic_get("soak.classic", auto_ack=True)
        result["publish_after_drain"] = method is not None and body == b"after"
        conn.close()
    except Exception as exc:
        result["publish_after_drain"] = False
        result["publish_after_drain_error"] = f"{type(exc).__name__}: {exc}"

    ok = (lost == 0 and result["counts"]["corrupt"] == 0 and result["api_alive"]
          and result["publish_after_drain"] and confirmed_at_stop > 0)
    if expect_alarm:
        ok = ok and result["blocked"] and result.get("disk_free_alarm") is True \
            and result.get("confirmed_while_blocked", 99) <= 1 and bool(result.get("unblocked_after_drain"))
    result["ok"] = bool(ok)
    save(phase, result)
    log(f"{phase}: {json.dumps(result)}")
    return result["ok"]


def parse_mem(text):
    text = text.strip()
    units = {"KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "kB": 1000, "MB": 1000 ** 2, "GB": 1000 ** 3, "B": 1}
    for unit, mult in units.items():
        if text.endswith(unit):
            return float(text[: -len(unit)]) * mult
    return None


def report():
    ok = True
    for name in ("run", "disk", "enospc"):
        f = RESULTS / f"{name}.json"
        if not f.exists():
            continue
        r = json.loads(f.read_text())
        ok &= r["ok"]
        c = r["counts"]
        print(f"{name:<7} {'ok  ' if r['ok'] else 'FAIL'} confirmed {c['confirmed']}, lost {r['lost']}, "
              f"corrupt {c['corrupt']}, duplicates {c['duplicates']}"
              + (f", blocked {r['blocked']}, unblocked {r.get('unblocked_after_drain')}" if name != "run" else "")
              + (f", publisher error {r['publisher_error']!r}" if r.get("publisher_error") else "")
              + (f", publishes after drain {r.get('publish_after_drain')}" if name != "run" else ""))

    mem = RESULTS / "memory.csv"
    events = RESULTS / "events.log"
    if mem.exists():
        # Group samples by broker lifetime (between restarts) and compare peaks.
        kills = [float(line.split()[0]) for line in events.read_text().splitlines()] if events.exists() else []
        segments = {}
        for line in mem.read_text().splitlines():
            t, value = line.split(",", 1)
            b = parse_mem(value)
            if b is None:
                continue
            seg = sum(1 for k in kills if k <= float(t))
            segments.setdefault(seg, []).append(b)
        peaks = [max(v) / 2 ** 20 for _, v in sorted(segments.items()) if len(v) >= 3]
        if peaks:
            print(f"memory  peak per broker lifetime (MiB): {', '.join(f'{p:.0f}' for p in peaks)}")
            # The first lifetime starts cold; compare the last with the second.
            growing = len(peaks) >= 4 and peaks[-1] > 1.5 * max(peaks[1], 32)
            if growing:
                print("memory  FAIL: the last lifetime peaked well above the second")
                ok = False
    oom = RESULTS / "oom.log"
    if oom.exists() and oom.read_text().strip():
        print("broker  FAIL: OOM killed:", oom.read_text().strip())
        ok = False
    print("soak:", "ok" if ok else "FAIL")
    return ok


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "run"
    if mode == "run":
        good = run()
    elif mode == "disk":
        good = fill("disk", 2 * 1024 * 1024, 1000, expect_alarm=True)
    elif mode == "enospc":
        good = fill("enospc", 2 * 1024 * 1024, 1000, expect_alarm=False)
    elif mode == "report":
        good = report()
    else:
        sys.exit(f"unknown mode {mode}")
    sys.exit(0 if good else 1)
