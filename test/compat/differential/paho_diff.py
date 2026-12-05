import os
import time

import paho.mqtt.client as mqtt


def run(host, client_id):
    got = []

    def on_connect(client, userdata, flags, reason_code, properties):
        assert reason_code == 0, reason_code
        client.subscribe("diff/#", qos=1)

    def on_message(client, userdata, msg):
        got.append({
            "topic": msg.topic,
            "payload": msg.payload.decode(),
            "qos": msg.qos,
            "retain": bool(msg.retain),
        })

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
    client.username_pw_set("guest", "guest")
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(host, 1883, 30)
    client.loop_start()
    deadline = time.time() + 10
    while time.time() < deadline and not client.is_connected():
        time.sleep(0.05)
    info = client.publish("diff/hello", b"hello mqtt diff", qos=1)
    info.wait_for_publish(5)
    deadline = time.time() + 10
    while time.time() < deadline and not got:
        time.sleep(0.05)
    client.loop_stop()
    client.disconnect()
    if not got:
        raise AssertionError(f"{host}: no MQTT message")
    return got[0]


a = run(os.environ["BROKER_A"], "diff-paho-a")
b = run(os.environ["BROKER_B"], "diff-paho-b")
if a != b:
    raise SystemExit(f"paho differential mismatch:\nA={a}\nB={b}")
print("paho-diff: ok", a)
