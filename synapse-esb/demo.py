"""End-to-end integration demo. Run with python3 demo.py from this directory."""

import base64
import json
import logging
import os
import socket
import sqlite3
import struct
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from synapse_esb.bootstrap import assemble
from synapse_esb.message.builder import HESSIAN_MAGIC, MessageBuilder
from synapse_esb.message.formatter import MessageFormatter

ROOT = Path(__file__).resolve().parent


def check(condition, description):
    if not condition:
        raise AssertionError(description)
    print("PASS", description, flush=True)


def wait_for(predicate, description, timeout=8):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except (OSError, ValueError):
            pass
        time.sleep(0.05)
    raise AssertionError("Timed out: " + description)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class FlakyBackend(BaseHTTPRequestHandler):
    attempts = 0

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        type(self).attempts += 1
        status = 503 if type(self).attempts == 1 else 200
        response = b'{"error":"temporary"}' if status == 503 else body
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    def log_message(self, *args):
        pass


def request(base, path, body=None, content_type="application/json", key="demo-key", mid=None):
    headers = {"Content-Type": content_type}
    if key is not None:
        headers["X-Api-Key"] = key
    if mid is not None:
        headers["X-Message-Id"] = mid
    req = urllib.request.Request(base + path, data=body, headers=headers,
                                 method="POST" if body is not None else "GET")
    try:
        with urllib.request.urlopen(req, timeout=3) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def prepare(root, http_port, fix_port, backend_port):
    (root / "config").mkdir()
    cfg = json.loads((ROOT / "config/synapse.json").read_text())
    cfg["http"]["port"] = http_port
    cfg["fix"]["port"] = fix_port
    cfg["poll"]["interval_seconds"] = 0.05
    cfg["tasks"][0]["interval_seconds"] = 0.2
    cfg["throttle"]["limit"] = 12
    cfg["endpoints"]["fix-result"] = {"type": "vfs", "path": "data/fix/out"}
    next(source for source in cfg["event_sources"] if source["transport"] == "fix")["endpoint"] = "fix-result"
    cfg["endpoints"]["flaky"] = {
        "type": "http", "url": f"http://127.0.0.1:{backend_port}/", "method": "POST"
    }
    cfg["proxies"].extend([
        {"name": "retry", "path": "/retry", "transports": ["http"],
         "in_sequence": "file-in", "endpoint": "flaky", "secured": True},
        {"name": "soap", "path": "/soap", "transports": ["http"],
         "in_sequence": "file-in", "endpoint": "echo", "secured": True},
    ])
    (root / "config/synapse.json").write_text(json.dumps(cfg))


def main():
    # Local demo traffic must not be sent through a configured external proxy.
    os.environ["no_proxy"] = ",".join(filter(None, [os.environ.get("no_proxy"), "127.0.0.1", "localhost"]))
    logging.basicConfig(level=logging.WARNING)
    FlakyBackend.attempts = 0
    backend = ThreadingHTTPServer(("127.0.0.1", 0), FlakyBackend)
    backend_thread = threading.Thread(target=backend.serve_forever, daemon=True)
    backend_thread.start()
    try:
        with tempfile.TemporaryDirectory(prefix=".synapse-demo-", dir=ROOT) as temp:
            root = Path(temp)
            http_port, fix_port = free_port(), free_port()
            while fix_port == http_port:
                fix_port = free_port()
            prepare(root, http_port, fix_port, backend.server_port)
            app, _, _ = assemble(root)
            thread = threading.Thread(target=app.start, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{http_port}"

            def metrics():
                status, body = request(base, "/jmx/metrics")
                return json.loads(body)["counters"] if status == 200 else {}

            try:
                wait_for(metrics, "HTTP startup")
                status, body = request(base, "/retry", b'{"order":1}', mid="retry-1")
                check(status == 200 and json.loads(body) == {"order": 1}
                      and FlakyBackend.attempts == 2, "HTTP/JSON transient 503 then retry succeeds")
                status, body = request(base, "/echo", b'{"order":2}', mid="duplicate-1")
                check(status == 200 and json.loads(body)["echo"]["order"] == 2,
                      "HTTP/JSON mediation and registry greeting")
                cached_status, cached_body = request(base, "/echo", b'{"order":2}', mid="echo-cache-2")
                check(cached_status == 200 and cached_body == body and metrics()["cache_hit"] >= 1,
                      "JSON response cached using original request")
                status, _ = request(base, "/echo", b'{"order":2}', mid="duplicate-1")
                check(status == 409, "duplicate message ID rejected")

                soap = (b'<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/">'
                        b'<s:Body><hello>world</hello></s:Body></s:Envelope>')
                first = request(base, "/soap", soap, "application/soap+xml", mid="soap-1")
                second = request(base, "/soap", soap, "application/soap+xml", mid="soap-2")
                check(first == second and first == (200, soap)
                      and metrics()["cache_hit"] >= 1, "HTTP/SOAP repeat hits cache")
                check(request(base, "/echo", b"{}", key=None)[0] == 401, "missing token rejected")

                data = root / "data"
                (data / "mail/inbox/demo.mail").write_text(
                    "From: student@local\nContent-Type: text/plain\nX-Message-Id: mail-demo\n\nhello mail",
                    encoding="utf-8")
                (data / "jms/inbox/demo.json").write_text(json.dumps({
                    "message_id": "jms-demo", "content_type": "application/xml",
                    "payload": "<order><sku>A1</sku></order>"
                }))
                binary = b"\x00\xff\x80binary"
                (data / "vfs/in/demo.bin").write_bytes(binary)
                hessian = HESSIAN_MAGIC + struct.pack(">I", 3) + b"abc"
                (data / "vfs/in/demo.hes").write_bytes(hessian)
                wait_for(lambda: (data / "mail/outbox/mail-demo.mail").exists(), "Mail/Text")
                check("hello mail" in (data / "mail/outbox/mail-demo.mail").read_text(), "Mail/Text")
                wait_for(lambda: (data / "vfs/out/jms-demo.xml").exists(), "JMS/POX")
                check("<sku>A1</sku>" in (data / "vfs/out/jms-demo.xml").read_text(), "JMS/POX")

                def queued_payloads():
                    found = []
                    for path in (data / "jms/orders").glob("*.json"):
                        try:
                            record = json.loads(path.read_text())
                            found.append(base64.b64decode(record["payload"]))
                        except (ValueError, KeyError):
                            pass
                    return found

                wait_for(lambda: binary in queued_payloads(), "VFS/Binary")
                check(binary in queued_payloads(), "VFS/Binary preserved through JMS queue")
                wait_for(lambda: hessian in queued_payloads(), "VFS/Hessian")
                builder, formatter = MessageBuilder(), MessageFormatter()
                ctx = builder.build(hessian, content_type="application/x-hessian",
                                    transport="fix", path="/fix", method="FIX")
                check(formatter.format(ctx)[0] == hessian, "Hessian envelope round trip")
                with socket.create_connection(("127.0.0.1", fix_port), timeout=3) as sock:
                    sock.sendall(b"8=FIX.4.2|35=D|11=fix-demo|55=IBM|\n")
                    ack = sock.makefile("rb").readline()
                check(b"35=ACK" in ack, "FIX text transport acknowledged")

                encoded = base64.b64encode(hessian).decode("ascii")
                with socket.create_connection(("127.0.0.1", fix_port), timeout=3) as sock:
                    sock.sendall(f"8=FIX.4.2|35=D|11=fix-hessian|9000=application/x-hessian|96={encoded}|\n".encode())
                    ack = sock.makefile("rb").readline()
                check(b"35=ACK" in ack and
                      (data / "fix/out/fix-hessian.hes").read_bytes() == hessian,
                      "FIX/Hessian transport and VFS output")
                statuses = [request(base, "/echo", b"{}", mid=f"rate-{i}")[0]
                            for i in range(13)]
                check(429 in statuses, "throttling returns 429")
                wait_for(lambda: metrics()["tasks"] >= 2, "periodic task twice")
                counters = metrics()
                check(counters["retries"] >= 1 and counters["duplicates"] >= 1
                      and counters["security_rejected"] >= 1 and counters["throttled"] >= 1
                      and counters["events"] >= 4, "JMX counters reflect exercised layers")
                print("/jmx/metrics", json.dumps(counters, indent=2))
                with sqlite3.connect(data / "esb.sqlite") as db:
                    for table in ("registry", "seen_messages", "mediation_log", "metrics"):
                        count = db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                        print(f"SQLite {table}: {count}")
                        check(count > 0, f"SQLite {table} populated")
                    retries = db.execute(
                        "SELECT count(*) FROM mediation_log WHERE step='retry' AND message_id='retry-1'"
                    ).fetchone()[0]
                    check(retries >= 1, "SQLite retry audit recorded")
            finally:
                app.request_stop()
                thread.join(timeout=5)
                app.database.close()
    finally:
        backend.shutdown()
        backend.server_close()
        backend_thread.join(timeout=3)


if __name__ == "__main__":
    main()
