import os
import time

import stomp

host = os.environ.get("STOMP_HOST", "127.0.0.1")
received = []


class Listener(stomp.ConnectionListener):
    def on_message(self, frame):
        received.append(frame.body)


conn = stomp.Connection([(host, 61613)], heartbeats=(0, 0))
conn.set_listener("compat", Listener())
conn.connect("guest", "guest", wait=True)
conn.subscribe(destination="/queue/compat.stomp", id="1", ack="auto")
time.sleep(0.2)
conn.send("/queue/compat.stomp", "hello from stomp.py")
deadline = time.time() + 10
while time.time() < deadline and not received:
    time.sleep(0.05)
conn.disconnect()
assert received, "no message received"
assert received[0] == "hello from stomp.py", received[0]
print("stomp: ok")
