"""Management HTTP API differential test.

Sends the same requests to BunnyMQ (BROKER_A) and RabbitMQ (BROKER_B) and
compares the status codes and, for selected requests, fields of the answer.
Only the standard library is used.
"""

import base64
import json
import os
import time
import urllib.error
import urllib.request

AUTH = "Basic " + base64.b64encode(b"guest:guest").decode()
VH = "http-diff"


def req(host, method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(f"http://{host}:15672{path}", data=data, method=method,
                               headers={"Authorization": AUTH, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=10) as res:
            raw = res.read()
            return res.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw)
        except ValueError:
            return e.code, None


def pick(*keys):
    """Compare only these fields of a JSON object answer."""
    def f(body):
        if isinstance(body, list):
            return [{k: item.get(k) for k in keys} for item in body]
        if isinstance(body, dict):
            return {k: body.get(k) for k in keys}
        return body
    return f


def length(body):
    return len(body) if isinstance(body, list) else body


def reason(body):
    """Compare the reason of an error answer."""
    return body.get("reason") if isinstance(body, dict) else body


reason.errors = True



# (method, path, body, how to compare the answer; None compares the status only)
STEPS = [
    ("PUT", f"/api/vhosts/{VH}", {"description": "differential"}, None),
    ("PUT", f"/api/vhosts/{VH}", {"description": "differential"}, None),
    ("GET", f"/api/vhosts/{VH}", None, pick("name", "description", "tracing")),
    ("PUT", f"/api/exchanges/{VH}/ex1", {"type": "topic", "durable": True}, None),
    ("PUT", f"/api/exchanges/{VH}/ex1", {"type": "topic", "durable": True}, None),
    ("PUT", f"/api/exchanges/{VH}/ex1", {"type": "direct", "durable": True}, None),
    ("PUT", f"/api/exchanges/{VH}/untyped", {"durable": True}, None),
    ("GET", f"/api/exchanges/{VH}/ex1", None, pick("name", "type", "durable", "auto_delete", "internal", "arguments")),
    ("GET", f"/api/exchanges/{VH}/amq.default", None, pick("name", "type", "durable")),
    ("PUT", f"/api/exchanges/{VH}/amq.custom", {"type": "direct"}, None),
    ("DELETE", f"/api/exchanges/{VH}/missing", None, None),
    ("PUT", f"/api/queues/{VH}/q1", {"durable": True}, None),
    ("PUT", f"/api/queues/{VH}/q1", {"durable": True}, None),
    ("PUT", f"/api/queues/{VH}/q1", {"durable": True, "arguments": {"x-max-length": 5}}, None),
    ("PUT", f"/api/queues/{VH}/bad1", {"durable": True, "arguments": {"x-max-length": "x"}}, None),
    ("PUT", f"/api/queues/{VH}/bad2", {"durable": True, "arguments": {"x-overflow": "nope"}}, None),
    ("PUT", f"/api/queues/{VH}/bad3", {"durable": True, "arguments": {"x-dead-letter-routing-key": "k"}}, None),
    ("PUT", f"/api/queues/{VH}/bad4", {"durable": True, "arguments": {"x-expires": 0}}, None),
    ("GET", f"/api/queues/{VH}/q1", None, pick("name", "vhost", "durable", "auto_delete", "exclusive", "arguments")),
    ("GET", f"/api/queues/{VH}/missing", None, None),
    ("POST", f"/api/bindings/{VH}/e/ex1/q/q1", {"routing_key": "a.*"}, None),
    ("POST", f"/api/bindings/{VH}/e/ex1/q/q1", {"routing_key": "b.#"}, None),
    ("GET", f"/api/bindings/{VH}/e/ex1/q/q1", None, pick("source", "destination", "destination_type", "routing_key", "properties_key")),
    ("GET", f"/api/bindings/{VH}/e/ex1/q/q1/a.*", None, pick("routing_key", "properties_key")),
    ("GET", f"/api/bindings/{VH}/e/ex1/q/q1/nope", None, None),
    ("POST", f"/api/bindings/{VH}/e/amq.default/q/q1", {"routing_key": "x"}, None),
    ("POST", f"/api/bindings/{VH}/e/missing/q/q1", {"routing_key": "x"}, None),
    ("POST", f"/api/bindings/{VH}/e/ex1/q/missing", {"routing_key": "x"}, None),
    ("GET", f"/api/queues/{VH}/q1/bindings", None, pick("source", "destination", "routing_key", "properties_key")),
    ("GET", f"/api/exchanges/{VH}/ex1/bindings/source", None, length),
    ("POST", f"/api/exchanges/{VH}/ex1/publish",
     {"routing_key": "a.b", "payload": "hi", "payload_encoding": "string",
      "properties": {"delivery_mode": 2, "content_type": "text/plain", "headers": {"k": "v"}}}, None),
    ("POST", f"/api/exchanges/{VH}/ex1/publish",
     {"routing_key": "zzz", "payload": "hi", "payload_encoding": "string", "properties": {}}, pick("routed")),
    ("POST", f"/api/exchanges/{VH}/amq.default/publish",
     {"routing_key": "q1", "payload": "aGkz", "payload_encoding": "base64", "properties": {}}, pick("routed")),
    ("POST", f"/api/queues/{VH}/q1/get", {"count": 5, "ackmode": "ack_requeue_true", "encoding": "auto"},
     pick("payload", "payload_encoding", "redelivered", "exchange", "routing_key", "message_count", "properties")),
    ("POST", f"/api/queues/{VH}/q1/get", {"count": 5, "ackmode": "ack_requeue_false", "encoding": "auto"},
     pick("payload", "redelivered", "message_count")),
    ("POST", f"/api/queues/{VH}/q1/get", {"count": 1, "ackmode": "ack_requeue_false", "encoding": "auto"}, length),
    ("DELETE", f"/api/queues/{VH}/q1/contents", None, None),
    ("DELETE", f"/api/bindings/{VH}/e/ex1/q/q1/a.*", None, None),
    ("DELETE", f"/api/bindings/{VH}/e/ex1/q/q1/a.*", None, None),
    ("GET", f"/api/queues/{VH}?page=1&page_size=1", None, pick("page", "page_count", "page_size", "total_count", "filtered_count", "item_count")),
    ("GET", f"/api/queues/{VH}?page=9", None, None),
    ("GET", f"/api/queues/{VH}?columns=name,durable", None, None),
    ("PUT", f"/api/policies/{VH}/p1", {"pattern": "^q", "definition": {"max-length": 5}, "apply-to": "queues"}, None),
    ("PUT", f"/api/policies/{VH}/p1", {"pattern": "^q", "definition": {"max-length": 5}, "apply-to": "queues"}, None),
    ("GET", f"/api/policies/{VH}/p1", None, pick("name", "pattern", "apply-to", "priority", "definition")),
    ("DELETE", f"/api/policies/{VH}/p1", None, None),
    ("DELETE", f"/api/policies/{VH}/p1", None, None),
    # Policy validation, the default apply-to, and operator policies.
    ("PUT", f"/api/policies/{VH}/pd", {"pattern": "^zz", "definition": {"max-length": 1}}, None),
    ("GET", f"/api/policies/{VH}/pd", None, pick("apply-to")),
    ("DELETE", f"/api/policies/{VH}/pd", None, None),
    ("PUT", f"/api/policies/{VH}/bad", {"pattern": "^q", "definition": {"max-length": "x"}}, reason),
    ("PUT", f"/api/policies/{VH}/bad", {"pattern": "^q", "definition": {"expires": 0}}, reason),
    ("PUT", f"/api/policies/{VH}/bad", {"pattern": "^q", "definition": {"overflow": "nope"}}, reason),
    ("PUT", f"/api/policies/{VH}/bad", {"pattern": "^q", "definition": {"queue-version": 3}}, reason),
    ("PUT", f"/api/policies/{VH}/bad", {"pattern": "^q", "definition": {}}, reason),
    ("PUT", f"/api/policies/{VH}/bad", {"pattern": "^q", "definition": {"max-length": 1}, "apply-to": "bogus"}, reason),
    ("PUT", f"/api/operator-policies/{VH}/op1",
     {"pattern": "^op", "definition": {"max-length": 10, "message-ttl": 5000, "overflow": "reject-publish"}, "apply-to": "queues"}, None),
    ("PUT", f"/api/operator-policies/{VH}/op1",
     {"pattern": "^op", "definition": {"max-length": 10, "message-ttl": 5000, "overflow": "reject-publish"}, "apply-to": "queues"}, None),
    ("PUT", f"/api/operator-policies/{VH}/opd", {"pattern": "^zz", "definition": {"delivery-limit": 3}}, None),
    ("GET", f"/api/operator-policies/{VH}/opd", None, pick("name", "pattern", "apply-to", "priority", "definition")),
    ("PUT", f"/api/operator-policies/{VH}/bad", {"pattern": "^op", "definition": {"dead-letter-exchange": "x"}}, reason),
    ("PUT", f"/api/operator-policies/{VH}/bad", {"pattern": "^op", "definition": {"max-length": -1}}, reason),
    ("PUT", f"/api/operator-policies/{VH}/bad", {"pattern": "^op", "definition": {"target-group-size": 0}}, reason),
    ("PUT", "/api/operator-policies/http-diff-missing/x", {"pattern": "^op", "definition": {"max-length": 1}}, reason),
    ("GET", f"/api/operator-policies/{VH}", None, pick("name", "vhost", "apply-to", "definition", "priority")),
    ("GET", f"/api/operator-policies/{VH}/missing", None, None),
    ("PUT", f"/api/policies/{VH}/up1",
     {"pattern": "^op", "definition": {"max-length": 3, "message-ttl": 9000, "overflow": "drop-head",
                                        "dead-letter-exchange": "dlx"}, "apply-to": "queues"}, None),
    ("PUT", f"/api/queues/{VH}/op-q", {"durable": True, "arguments": {"x-max-length": 20}}, None),
    ("SLEEP", "", 7, None),  # RabbitMQ updates queue stats every 5 seconds
    ("GET", f"/api/queues/{VH}/op-q", None, pick("policy", "operator_policy", "effective_policy_definition")),
    ("DELETE", f"/api/policies/{VH}/up1", None, None),
    ("SLEEP", "", 7, None),
    ("GET", f"/api/queues/{VH}/op-q", None, pick("policy", "operator_policy", "effective_policy_definition")),
    ("DELETE", f"/api/queues/{VH}/op-q", None, None),
    ("DELETE", f"/api/operator-policies/{VH}/op1", None, None),
    ("DELETE", f"/api/operator-policies/{VH}/op1", None, None),
    ("DELETE", f"/api/operator-policies/{VH}/opd", None, None),
    ("GET", "/api/deprecated-features", None, pick("name", "deprecation_phase", "provided_by", "doc_url")),
    ("PUT", "/api/users/http-diff-user", {"password": "pw", "tags": "monitoring"}, None),
    ("PUT", "/api/users/http-diff-user", {"password": "pw", "tags": "monitoring,management"}, None),
    ("GET", "/api/users/http-diff-user", None, pick("name", "tags")),
    ("PUT", f"/api/permissions/{VH}/http-diff-user", {"configure": "", "write": ".*", "read": ".*"}, None),
    ("PUT", f"/api/permissions/{VH}/http-diff-user", {"configure": "", "write": ".*", "read": ".*"}, None),
    ("GET", f"/api/permissions/{VH}/http-diff-user", None, pick("user", "vhost", "configure", "write", "read")),
    ("GET", "/api/users/http-diff-user/permissions", None, pick("vhost", "configure", "write", "read")),
    ("GET", f"/api/vhosts/{VH}/permissions", None, length),
    ("DELETE", f"/api/permissions/{VH}/http-diff-user", None, None),
    ("DELETE", f"/api/permissions/{VH}/http-diff-user", None, None),
    ("DELETE", "/api/users/http-diff-user", None, None),
    ("DELETE", "/api/users/http-diff-user", None, None),
    ("GET", "/api/health/checks/alarms", None, pick("status")),
    ("GET", "/api/health/checks/local-alarms", None, pick("status")),
    ("GET", "/api/health/checks/virtual-hosts", None, pick("status")),
    ("GET", "/api/health/checks/port-listener/5672", None, pick("status", "port")),
    ("GET", "/api/health/checks/port-listener/1", None, pick("status")),
    ("GET", "/api/health/checks/protocol-listener/amqp", None, pick("status")),
    ("GET", "/api/health/checks/protocol-listener/mqtt", None, pick("status")),
    ("GET", "/api/health/checks/protocol-listener/nope", None, pick("status")),
    ("GET", "/api/health/checks/node-is-quorum-critical", None, pick("status")),
    ("GET", "/api/health/checks/is-in-service", None, pick("status")),
    ("GET", "/api/health/checks/certificate-expiration/1/months", None, pick("status")),
    ("GET", f"/api/aliveness-test/{VH}", None, pick("status")),
    ("GET", "/api/whoami", None, pick("name", "tags")),
    ("GET", "/api/cluster-name", None, None),
    ("GET", "/api/extensions", None, None),
    ("GET", "/api/parameters", None, length),
    ("GET", "/api/operator-policies", None, length),
    ("GET", "/api/topic-permissions", None, length),
    ("GET", "/api/vhost-limits", None, length),
    ("GET", "/api/feature-flags", None, None),
    ("GET", f"/api/definitions/{VH}", None, None),
    ("POST", "/api/definitions", {"vhosts": [{"name": "http-diff-imported"}]}, None),
    ("GET", "/api/vhosts/http-diff-imported", None, pick("name")),
    ("DELETE", "/api/vhosts/http-diff-imported", None, None),
    ("GET", f"/api/consumers/{VH}", None, length),
    ("GET", "/api/connections/missing", None, None),
    ("PATCH", "/api/queues", None, None),
    ("GET", "/api/nope", None, None),
    ("DELETE", f"/api/exchanges/{VH}/ex1", None, None),
    ("DELETE", f"/api/queues/{VH}/q1", None, None),
    ("DELETE", f"/api/queues/{VH}/q1", None, None),
    ("DELETE", f"/api/vhosts/{VH}", None, None),
    ("DELETE", f"/api/vhosts/{VH}", None, None),
]

hosts = (os.environ["BROKER_A"], os.environ["BROKER_B"])
for host in hosts:  # start clean if an earlier run was interrupted
    for path in (f"/api/vhosts/{VH}", "/api/vhosts/http-diff-imported", "/api/users/http-diff-user"):
        req(host, "DELETE", path)

failures = []
steps = 0
for method, path, body, compare in STEPS:
    if method == "SLEEP":
        time.sleep(body)
        continue
    steps += 1
    results = []
    for host in hosts:
        status, answer = req(host, method, path, body)
        use = compare and (status < 300 or getattr(compare, "errors", False))
        results.append((status, compare(answer) if use else None))
    status = "ok" if results[0] == results[1] else "MISMATCH"
    print(f"{status:8} {method:6} {path}: A={results[0]!r} B={results[1]!r}", flush=True)
    if results[0] != results[1]:
        failures.append(f"{method} {path}")

if failures:
    raise SystemExit("http differential mismatches:\n  " + "\n  ".join(failures))
print(f"http-diff: ok ({steps} requests)")
