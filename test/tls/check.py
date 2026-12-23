"""Checks a cluster whose links use mutual TLS: it forms, a quorum queue
replicated across it works, plaintext and certificate-less peers are refused,
and a node with a certificate of another CA does not join."""
import base64
import json
import socket
import ssl
import sys
import time
import urllib.request

import pika

failures = []


def check(name, ok, detail=""):
    print(("ok   " if ok else "FAIL ") + name + (f": {detail}" if detail else ""), flush=True)
    if not ok:
        failures.append(name)


def api(node, path):
    r = urllib.request.Request(f"http://{node}:15672/api{path}")
    r.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    with urllib.request.urlopen(r, timeout=10) as res:
        return json.load(res)


def running():
    try:
        return sorted(n["name"] for n in api("n1", "/nodes") if n["running"])
    except Exception:
        return []


end = time.time() + 120
while time.time() < end and len(running()) < 3:
    time.sleep(2)
check("three nodes form a cluster over TLS", len(running()) == 3, str(running()))

# A quorum queue is a Raft group over the links: publish through n1, read from n3.
c1 = pika.BlockingConnection(pika.ConnectionParameters("n1", credentials=pika.PlainCredentials("guest", "guest")))
ch = c1.channel()
ch.queue_declare("tlsq", durable=True, arguments={"x-queue-type": "quorum"})
ch.confirm_delivery()
for i in range(100):
    ch.basic_publish("", "tlsq", b"m%d" % i, pika.BasicProperties(delivery_mode=2))
c3 = pika.BlockingConnection(pika.ConnectionParameters("n3", credentials=pika.PlainCredentials("guest", "guest")))
ch3 = c3.channel()
got = []
deadline = time.time() + 30
while len(got) < 100 and time.time() < deadline:
    m, _, body = ch3.basic_get("tlsq", auto_ack=True)
    if m is None:
        time.sleep(0.2)
    else:
        got.append(body.decode())
check("a quorum queue replicated over TLS delivers every message in order",
      got == ["m%d" % i for i in range(100)], f"{len(got)} messages")
c1.close()
c3.close()

# The link port speaks TLS only.
s = socket.create_connection(("n1", 25672), timeout=5)
s.settimeout(5)
s.sendall(b"plaintext hello\n")
try:
    data = s.recv(100)
except OSError:
    data = b""
s.close()
check("a plaintext connection to the link port gets no answer", not data.startswith(b"rabbit") and len(data) < 5, repr(data[:20]))

# A TLS client without a certificate is refused once the handshake completes.
ctx = ssl.create_default_context(cafile="/certs/ca.pem")
refused = False
try:
    with socket.create_connection(("n1", 25672), timeout=5) as raw:
        with ctx.wrap_socket(raw, server_hostname="n1") as tls:
            tls.settimeout(5)
            tls.sendall(b"x")
            refused = tls.recv(10) == b""
except (ssl.SSLError, OSError):
    refused = True
check("a TLS client without a certificate is refused", refused)

# The node with a certificate of another CA stays out.
time.sleep(25)
names = running()
check("a node with a certificate of another CA does not join", len(names) == 3 and "rabbit@n4" not in names, str(names))
check("the cluster still works", len(running()) == 3)

sys.exit(1 if failures else 0)
