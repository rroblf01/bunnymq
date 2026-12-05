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

conn.on("connection_open", () => {
  const sender = conn.open_sender("queue://compat.rhea");
  sender.on("sendable", () => {
    sender.send({ body: "hello from rhea" });
    sender.close();
  });
  const receiver = conn.open_receiver("queue://compat.rhea");
  receiver.flow(10);
});

setTimeout(() => {
  if (!got) {
    console.error("rhea: no message received");
    process.exit(1);
  }
  console.log("rhea: ok");
  process.exit(0);
}, 10000);
