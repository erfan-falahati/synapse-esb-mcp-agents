"""شنود TCP و پوشهٔ فایل برای پیام‌های سادهٔ FIX."""

from __future__ import annotations

import base64
import json
import logging
import socketserver
import threading
from collections.abc import Callable
from pathlib import Path

from synapse_esb.message.builder import BuilderError, MessageBuilder
from synapse_esb.message.context import MessageContext
from synapse_esb.transport.base import iter_message_files, move_file

logger = logging.getLogger(__name__)


class FixTransport:
    """پیام Tag=Value را از TCP یا فایل می‌خواند و به Event Source می‌دهد."""

    def __init__(
        self,
        host: str,
        port: int,
        inbox: Path,
        processed: Path,
        builder: MessageBuilder,
        on_message: Callable[[MessageContext], MessageContext],
        interval_seconds: float,
    ) -> None:
        self._host = host
        self._port = port
        self._inbox = inbox
        self._processed = processed
        self._builder = builder
        self._on_message = on_message
        self._interval_seconds = interval_seconds
        self._stop = threading.Event()
        self._server: socketserver.ThreadingTCPServer | None = None
        self._poll_thread: threading.Thread | None = None

    def start(self) -> None:
        self._inbox.mkdir(parents=True, exist_ok=True)
        self._processed.mkdir(parents=True, exist_ok=True)
        self._poll_thread = threading.Thread(target=self._poll_loop, name="fix-files", daemon=True)
        self._poll_thread.start()
        try:
            self._server = _FixServer((self._host, self._port), _FixHandler)
            self._server.daemon_threads = True
            self._server.transport = self
            threading.Thread(
                target=self._server.serve_forever,
                name="fix-tcp",
                daemon=True,
            ).start()
            logger.info("FIX listening on %s:%s", self._host, self._port)
        except OSError:
            logger.exception("FIX TCP port %s is unavailable", self._port)
        logger.info("FIX watching %s", self._inbox)

    def stop(self) -> None:
        self._stop.set()
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
        if self._poll_thread is not None:
            self._poll_thread.join()

    def submit_text(self, text: str) -> MessageContext:
        fields = parse_fix(text)
        headers: dict[str, str] = {}
        if fields.get("11"):
            headers["X-Message-Id"] = fields["11"]
        # آموزشی: tag 9000 specifies the media type and 96 carries base64 wire bytes.
        if fields.get("9000") == "application/x-hessian":
            if "96" not in fields:
                raise ValueError("FIX Hessian message requires tag 96")
            payload = base64.b64decode(fields["96"], validate=True)
            content_type = "application/x-hessian"
        else:
            payload = json.dumps(fields, ensure_ascii=False).encode()
            content_type = "application/json"
        context = self._builder.build(
            payload,
            content_type=content_type,
            transport="fix",
            path="/fix",
            method="FIX",
            headers=headers,
        )
        return self._on_message(context)

    def _poll_loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._tick()
            except Exception:
                logger.exception("FIX file poll failed")
            if self._stop.wait(self._interval_seconds):
                return

    def _tick(self) -> None:
        for path in iter_message_files(self._inbox):
            try:
                self.submit_text(path.read_text(encoding="utf-8"))
            except (BuilderError, ValueError, UnicodeError):
                logger.exception("FIX rejected %s", path.name)
            except Exception:
                logger.exception("FIX failed for %s", path.name)
            finally:
                if path.exists():
                    move_file(path, self._processed)


def parse_fix(text: str) -> dict[str, str]:
    """رشتهٔ 35=D|55=IBM| را به دیکشنری تگ‌ها تبدیل می‌کند."""
    fields: dict[str, str] = {}
    for part in text.strip().strip("|").split("|"):
        piece = part.strip()
        if not piece or "=" not in piece:
            continue
        tag, value = piece.split("=", 1)
        fields[tag.strip()] = value.strip()
    if not fields:
        raise ValueError("empty FIX message")
    return fields


class _FixServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    transport: FixTransport


class _FixHandler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        line = self.rfile.readline(8192)
        if not line:
            return
        server = self.server
        if not isinstance(server, _FixServer):
            return
        try:
            result = server.transport.submit_text(line.decode("utf-8", errors="replace"))
        except (BuilderError, ValueError) as exc:
            self.wfile.write(f"ERROR|{exc}\n".encode())
            return
        if result.status >= 400:
            self.wfile.write(f"ERROR|{result.status}\n".encode())
            return
        self.wfile.write(f"8=FIX.4.2|35=ACK|11={result.message_id}|\n".encode())
