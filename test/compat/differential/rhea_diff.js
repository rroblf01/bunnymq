const hostA = process.env.BROKER_A;
const hostB = process.env.BROKER_B;
const rhea = require("rhea");

function declare(host) {
  const auth = "Basic " + Buffer.from("guest:guest").toString("base64");
  const url = `http://${host}:15672/api/queues/%2F/diff.rhea`;
  return fetch(url, { method: "DELETE", headers: { Authorization: auth } })
    .catch(() => {})
    .then(() =>
      fetch(url, {
        method: "PUT",
        headers: { Authorization: auth, "Content-Type": "application/json" },
        body: JSON.stringify({ durable: true, auto_delete: false }),
      })
    )
    .then((r) => {
      if (!r.ok && r.status !== 201 && r.status !== 204) {
        throw new Error(`${host}: queue declare failed: ${r.status}`);
      }
    });
}

function run(host, clientID) {
  return declare(host).then(
    () =>
      new Promise((resolve, reject) => {
        let got = null;
        const container = rhea.create_container();
        const timer = setTimeout(() => reject(new Error(`${host}: timeout`)), 10000);
        container.on("message", (ctx) => {
          const body = ctx.message.body;
          got = {
            body: body && body.content ? body.content.toString() : String(body),
            content_type: ctx.message.content_type || null,
          };
          ctx.delivery.accept();
          ctx.connection.close();
        });
        const conn = container.connect({
          host,
          port: 5672,
          username: "guest",
          password: "guest",
          reconnect: false,
          container_id: clientID,
        });
        conn.on("connection_open", () => {
          const sender = conn.open_sender("/queues/diff.rhea");
          sender.on("sendable", () => {
            sender.send({ body: "hello amqp10 diff" });
            sender.close();
          });
          const receiver = conn.open_receiver("/queues/diff.rhea");
          receiver.flow(10);
        });
        const wait = setInterval(() => {
          if (got) {
            clearInterval(wait);
            clearTimeout(timer);
            resolve(got);
          }
        }, 50);
      })
  );
}

run(hostA, "diff-rhea-a")
  .then((a) => run(hostB, "diff-rhea-b").then((b) => ({ a, b })))
  .then(({ a, b }) => {
    if (JSON.stringify(a) !== JSON.stringify(b)) {
      throw new Error(`rhea differential mismatch: A=${JSON.stringify(a)} B=${JSON.stringify(b)}`);
    }
    console.log("rhea-diff: ok", a);
    process.exit(0);
  })
  .catch((err) => {
    console.error(err);
    process.exit(1);
  });
