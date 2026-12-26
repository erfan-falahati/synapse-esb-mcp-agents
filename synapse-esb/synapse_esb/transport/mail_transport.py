"""خواندن نامه‌های فایلی از inbox و نوشتن در outbox."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from pathlib import Path

from synapse_esb.message.builder import BuilderError, MessageBuilder
from synapse_esb.message.context import MessageContext
from synapse_esb.transport.base import iter_message_files, move_file

logger = logging.getLogger(__name__)


class MailTransport:
    """هر فایل inbox یک نامه با هدر و بدنه است."""

    def __init__(
        self,
        inbox: Path,
        processed: Path,
        builder: MessageBuilder,
        on_message: Callable[[MessageContext], None],
        interval_seconds: float,
    ) -> None:
        self._inbox = inbox
        self._processed = processed
        self._builder = builder
        self._on_message = on_message
        self._interval_seconds = interval_seconds
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._inbox.mkdir(parents=True, exist_ok=True)
        self._processed.mkdir(parents=True, exist_ok=True)
        self._thread = threading.Thread(target=self._loop, name="mail", daemon=True)
        self._thread.start()
        logger.info("Mail watching %s", self._inbox)

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._tick()
            except Exception:
                logger.exception("Mail poll failed")
            if self._stop.wait(self._interval_seconds):
                return

    def _tick(self) -> None:
        for path in iter_message_files(self._inbox):
            try:
                headers, payload, content_type = parse_mail(path.read_text(encoding="utf-8"))
                context = self._builder.build(
                    payload,
                    content_type=content_type,
                    transport="mail",
                    path=f"/mail/{path.name}",
                    method="RECEIVE",
                    headers=headers,
                )
                self._on_message(context)
            except (BuilderError, UnicodeError):
                logger.exception("Mail rejected %s", path.name)
            except Exception:
                logger.exception("Mail failed for %s", path.name)
            finally:
                if path.exists():
                    move_file(path, self._processed)


def parse_mail(text: str) -> tuple[dict[str, str], bytes, str]:
    """هدرها و بدنه را از یک نامهٔ متنی جدا می‌کند."""
    normalized = text.replace("\r\n", "\n")
    if "\n\n" in normalized:
        head, body = normalized.split("\n\n", 1)
    else:
        head, body = "", normalized
    headers: dict[str, str] = {}
    for line in head.splitlines():
        if ":" not in line:
            continue
        key, value = line.split(":", 1)
        headers[key.strip()] = value.strip()
    content_type = headers.get("Content-Type", "text/plain")
    return headers, body.encode("utf-8"), content_type
