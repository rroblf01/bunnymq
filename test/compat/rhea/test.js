const host = process.env.AMQP_HOST || "127.0.0.1";
const rhea = require("rhea");

let got = false;
const container = rhea.create_container();
container.on("message", (ctx) => {
  got = true;
  const body = ctx.message.body;
  const text = body && body.content ? body.content.toString() : String(body);
  if (text !== "hello from rhea") {
    console.error("unexpected body:", text);
    process.exit(1);
  }
  ctx.delivery.accept();
  ctx.connection.close();
});

const conn = container.connect({
  host,
  port: 5672,
  username: "guest",
  password: "guest",
  reconnect: false,
});

// RabbitMQ 4 AMQP 1.0 addresses (/queues/:queue) need an existing queue:
// declare it through the management API first.
function declare() {
  const auth = "Basic " + Buffer.from("guest:guest").toString("base64");
  return fetch(`http://${host}:15672/api/queues/%2F/compat.rhea`, {
    method: "PUT",
    headers: { Authorization: auth, "Content-Type": "application/json" },
    body: JSON.stringify({ durable: true, auto_delete: false }),
  });
}

conn.on("connection_open", () => {
  declare().then(() => {
    const sender = conn.open_sender("/queues/compat.rhea");
    sender.on("sendable", () => {
      sender.send({ body: "hello from rhea" });
      sender.close();
    });
    const receiver = conn.open_receiver("/queues/compat.rhea");
    receiver.flow(10);
  });
});

setTimeout(() => {
  if (!got) {
    console.error("rhea: no message received");
    process.exit(1);
  }
  console.log("rhea: ok");
  process.exit(0);
}, 10000);
