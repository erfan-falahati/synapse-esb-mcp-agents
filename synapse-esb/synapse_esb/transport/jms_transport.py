"""صف فایلی که نقش JMS را در این نسخهٔ آموزشی بازی می‌کند."""

from __future__ import annotations

import base64
import json
import logging
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from synapse_esb.message.builder import BuilderError, MessageBuilder
from synapse_esb.message.context import MessageContext
from synapse_esb.transport.base import iter_message_files, move_file

logger = logging.getLogger(__name__)


class JmsQueue:
    """صف پیام روی دیسک: هر پیام یک فایل JSON است."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)

    def put(self, queue: str, record: dict[str, Any]) -> Path:
        folder = self.root / queue
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"{time.time_ns()}.json"
        path.write_text(json.dumps(record, ensure_ascii=False), encoding="utf-8")
        return path

    def peek(self, queue: str) -> tuple[Path, dict[str, Any]] | None:
        folder = self.root / queue
        for path in iter_message_files(folder):
            if path.suffix != ".json":
                continue
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except json.JSONDecodeError:
                logger.warning("invalid JMS file %s", path)
                move_file(path, folder / "failed")
                continue
            if not isinstance(data, dict):
                move_file(path, folder / "failed")
                continue
            return path, data
        return None

    def ack(self, path: Path) -> None:
        if path.exists():
            move_file(path, path.parent / "consumed")

    def fail(self, path: Path) -> None:
        if path.exists():
            move_file(path, path.parent / "failed")


class JmsTransport:
    """صف‌های پیکربندی‌شده را می‌خواند و به Event Source می‌دهد."""

    def __init__(
        self,
        queues: JmsQueue,
        routes: list[tuple[str, str]],
        builder: MessageBuilder,
        on_event: Callable[[str, MessageContext], MessageContext],
        interval_seconds: float,
    ) -> None:
        self._queues = queues
        self._routes = routes
        self._builder = builder
        self._on_event = on_event
        self._interval_seconds = interval_seconds
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="jms", daemon=True)
        self._thread.start()
        names = ", ".join(queue for queue, _event in self._routes)
        logger.info("JMS polling queues: %s", names)

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._tick()
            except Exception:
                logger.exception("JMS poll failed")
            if self._stop.wait(self._interval_seconds):
                return

    def _tick(self) -> None:
        for queue, event_name in self._routes:
            while not self._stop.is_set():
                found = self._queues.peek(queue)
                if found is None:
                    break
                path, record = found
                try:
                    context = self._context(record, queue)
                    self._on_event(event_name, context)
                except (BuilderError, ValueError):
                    logger.exception("JMS message rejected: %s", path)
                    self._queues.fail(path)
                else:
                    self._queues.ack(path)

    def _context(self, record: dict[str, Any], queue: str) -> MessageContext:
        headers = record.get("headers", {})
        if not isinstance(headers, dict):
            headers = {}
        text_headers = {str(key): str(value) for key, value in headers.items()}
        raw_payload = str(record.get("payload", ""))
        if record.get("encoding") == "base64":
            payload = base64.b64decode(raw_payload, validate=True)
        else:
            payload = raw_payload.encode()
        content_type = str(record.get("content_type", "application/json"))
        if record.get("message_id") and not any(
            key.lower() == "x-message-id" for key in text_headers
        ):
            text_headers["X-Message-Id"] = str(record["message_id"])
        return self._builder.build(
            payload,
            content_type=content_type,
            transport="jms",
            path=f"/jms/{queue}",
            method="CONSUME",
            headers=text_headers,
        )
