"""سرور HTTP واقعی با http.server."""

from __future__ import annotations

import json
import logging
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Protocol
from urllib.parse import urlparse

from synapse_esb.management.jmx import JmxRegistry
from synapse_esb.message.builder import BuilderError, MessageBuilder
from synapse_esb.message.context import MessageContext
from synapse_esb.message.formatter import MessageFormatter

logger = logging.getLogger(__name__)

_MAX_BODY = 1_000_000
_SKIP_RESPONSE_HEADERS = {
    "content-type",
    "content-length",
    "host",
    "connection",
    "transfer-encoding",
    "authorization",
    "x-api-key",
}


class HttpPump(Protocol):
    def handle_http(self, context: MessageContext) -> MessageContext:
        """پیام HTTP را وارد موتور میانجی‌گری می‌کند."""


class _ReusableServer(ThreadingHTTPServer):
    allow_reuse_address = True


class HttpTransport:
    """درخواست‌های HTTP را به Engine می‌دهد و /jmx/metrics را جدا پاسخ می‌دهد."""

    def __init__(
        self,
        host: str,
        port: int,
        builder: MessageBuilder,
        formatter: MessageFormatter,
        engine: HttpPump,
        jmx: JmxRegistry,
    ) -> None:
        self._host = host
        self._port = port
        self._builder = builder
        self._formatter = formatter
        self._engine = engine
        self._jmx = jmx
        self._httpd: ThreadingHTTPServer | None = None

    def serve_forever(self) -> None:
        transport = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self) -> None:
                self._dispatch()

            def do_POST(self) -> None:
                self._dispatch()

            def do_PUT(self) -> None:
                self._dispatch()

            def do_DELETE(self) -> None:
                self._dispatch()

            def _dispatch(self) -> None:
                try:
                    transport.handle(self)
                except Exception:
                    logger.exception("HTTP handler failed")
                    if not self.wfile.closed:
                        self.send_error(500, "internal error")

            def log_message(self, fmt: str, *args: object) -> None:
                logger.info("%s - %s", self.address_string(), fmt % args)

        self._httpd = _ReusableServer((self._host, self._port), Handler)
        logger.info("HTTP listening on http://%s:%s", self._host, self._port)
        self._httpd.serve_forever()

    def stop(self) -> None:
        server = self._httpd
        if server is None:
            return
        server.shutdown()
        try:
            server.server_close()
        except OSError:
            logger.debug("HTTP socket already closed")

    def handle(self, handler: BaseHTTPRequestHandler) -> None:
        parsed = urlparse(handler.path)
        path = parsed.path or "/"
        if path == "/jmx/metrics":
            body = self._jmx.render().encode()
            _write(handler, 200, "application/json", body, {})
            return
        length = int(handler.headers.get("Content-Length", "0") or 0)
        if length > _MAX_BODY:
            payload = json.dumps({"error": "payload too large"}).encode()
            _write(handler, 413, "application/json", payload, {})
            return
        raw = handler.rfile.read(length) if length else b""
        headers = {key: value for key, value in handler.headers.items()}
        content_type = headers.get("Content-Type", "application/json")
        try:
            context = self._builder.build(
                raw,
                content_type=content_type,
                transport="http",
                path=path,
                method=handler.command,
                headers=headers,
            )
        except BuilderError as exc:
            payload = json.dumps({"error": str(exc)}, ensure_ascii=False).encode()
            _write(handler, 400, "application/json", payload, {})
            return
        context.properties["query"] = parsed.query
        outcome = self._engine.handle_http(context)
        body, out_type = self._formatter.format(outcome)
        _write(handler, outcome.status, out_type, body, outcome.headers)


def _write(
    handler: BaseHTTPRequestHandler,
    status: int,
    content_type: str,
    body: bytes,
    headers: dict[str, str],
) -> None:
    handler.send_response(status)
    handler.send_header("Content-Type", content_type)
    handler.send_header("Content-Length", str(len(body)))
    for key, value in headers.items():
        if key.lower() in _SKIP_RESPONSE_HEADERS:
            continue
        handler.send_header(key, value)
    handler.end_headers()
    handler.wfile.write(body)
