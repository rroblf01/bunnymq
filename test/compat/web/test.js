const host = process.env.BUNNYMQ_HOST || "127.0.0.1";
const WebSocket = require("ws");

function testStomp() {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`ws://${host}:15674/`, ["v12.stomp"]);
    const timer = setTimeout(() => reject(new Error("stomp websocket timeout")), 10000);
    ws.on("open", () => {
      ws.send("CONNECT\naccept-version:1.2\nhost:/\nlogin:guest\npasscode:guest\n\n\0");
    });
    ws.on("message", (data) => {
      if (data.toString().startsWith("CONNECTED")) {
        clearTimeout(timer);
        ws.close();
        console.log("web-stomp: ok");
        resolve();
      }
    });
    ws.on("error", reject);
  });
}

async function testMQTT() {
  const mqtt = require("mqtt");
  await new Promise((resolve, reject) => {
    const client = mqtt.connect(`ws://${host}:15675`, {
      username: "guest",
      password: "guest",
      clientId: "compat-web-mqtt",
    });
    const timer = setTimeout(() => reject(new Error("mqtt websocket timeout")), 10000);
    client.on("connect", () => {
      client.subscribe("web/#", { qos: 1 }, () => {
        client.publish("web/a", "hello web mqtt", { qos: 1 });
      });
    });
    client.on("message", (topic, payload) => {
      if (topic === "web/a" && payload.toString() === "hello web mqtt") {
        clearTimeout(timer);
        client.end(true, () => {
          console.log("web-mqtt: ok");
          resolve();
        });
      }
    });
    client.on("error", reject);
  });
}

testStomp()
  .then(testMQTT)
  .then(() => process.exit(0))
  .catch((err) => {
    console.error(err);
    process.exit(1);
  });
