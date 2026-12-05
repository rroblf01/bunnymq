import os
import time

import paho.mqtt.client as mqtt

host = os.environ.get("MQTT_HOST", "127.0.0.1")
got = []


def on_connect(client, userdata, flags, reason_code, properties):
    assert reason_code == 0, reason_code
    client.subscribe("compat/#", qos=1)


def on_message(client, userdata, msg):
    got.append((msg.topic, msg.payload))


client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="compat-paho")
client.username_pw_set("guest", "guest")
client.on_connect = on_connect
client.on_message = on_message
client.connect(host, 1883, 30)
client.loop_start()
deadline = time.time() + 10
while time.time() < deadline and not client.is_connected():
    time.sleep(0.05)
info = client.publish("compat/hello", b"hello from paho", qos=1)
info.wait_for_publish(5)
deadline = time.time() + 10
while time.time() < deadline and not got:
    time.sleep(0.05)
client.loop_stop()
client.disconnect()
assert got, "no message received"
assert got[0] == ("compat/hello", b"hello from paho"), got[0]
print("paho: ok")
