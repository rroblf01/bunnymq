import os
import time

import stomp


class Listener(stomp.ConnectionListener):
    def __init__(self):
        self.frames = []

    def on_message(self, frame):
        self.frames.append({
            "destination": frame.headers.get("destination"),
            "body": frame.body,
        })


def run(host):
    listener = Listener()
    conn = stomp.Connection([(host, 61613)], heartbeats=(0, 0))
    conn.set_listener("diff", listener)
    conn.connect("guest", "guest", wait=True)
    conn.subscribe(destination="/queue/diff.stomp", id="1", ack="auto")
    time.sleep(0.2)
    conn.send("/queue/diff.stomp", "hello stomp diff")
    deadline = time.time() + 10
    while time.time() < deadline and not listener.frames:
        time.sleep(0.05)
    conn.disconnect()
    if not listener.frames:
        raise AssertionError(f"{host}: no STOMP message")
    return listener.frames[0]


a = run(os.environ["BROKER_A"])
b = run(os.environ["BROKER_B"])
if a != b:
    raise SystemExit(f"stomp differential mismatch:\nA={a}\nB={b}")
print("stomp-diff: ok", a)
