"""An HTTP authentication backend for auth-diff: it answers RabbitMQ's
rabbitmq_auth_backend_http requests with fixed rules and records every
request, so the test can compare what each broker asked."""

import json
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOG = []
LOCK = threading.Lock()


def decide(path, params):
    """Returns (status, body) for a request."""
    user = params.get("username", "")
    if path == "/auth/user":
        password = params.get("password", "")
        if user == "alice" and password == "alice":
            return 200, "allow management policymaker"
        if user == "bob" and password == "bob":
            return 200, "allow"
        if user == "carol" and password == "carol":
            return 200, "  ALLOW  monitoring \n"
        if user == "broken":
            return 500, "boom"
        if user == "garbage":
            return 200, "maybe"
        return 200, "deny"
    if path == "/auth/vhost":
        return 200, "deny" if params.get("vhost") == "denied" else "allow"
    if path == "/auth/resource":
        name = params.get("name", "")
        if name.startswith("forbidden"):
            return 200, "deny"
        if name.startswith("error"):
            return 503, "unavailable"
        if params.get("permission") == "configure" and user == "bob" and name.startswith("readonly"):
            return 200, "deny"
        return 200, "allow"
    if path == "/auth/topic":
        return 200, "allow" if params.get("routing_key", "").startswith("ok") else "deny"
    return 404, "not found"


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, status, body):
        data = body.encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def handle_auth(self, method, raw):
        path = urllib.parse.urlsplit(self.path).path
        params = dict(urllib.parse.parse_qsl(raw, keep_blank_values=True))
        status, body = decide(path, params)
        with LOCK:
            LOG.append({"method": method, "path": path,
                        "keys": [k for k, _ in urllib.parse.parse_qsl(raw, keep_blank_values=True)],
                        "params": params,
                        "content_type": self.headers.get("Content-Type")})
        self.reply(status, body)

    def do_GET(self):
        url = urllib.parse.urlsplit(self.path)
        if url.path == "/log":
            with LOCK:
                self.reply(200, json.dumps(LOG))
            return
        self.handle_auth("GET", url.query)

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n).decode()
        self.handle_auth("POST", raw)

    def do_DELETE(self):
        with LOCK:
            LOG.clear()
        self.reply(204, "")


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
