"""پایش پوشهٔ ورودی؛ معادل آموزشی VFS."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from pathlib import Path

from synapse_esb.message.builder import BuilderError, MessageBuilder
from synapse_esb.message.context import MessageContext
from synapse_esb.transport.base import content_type_for, iter_message_files, move_file

logger = logging.getLogger(__name__)


class VfsTransport:
    """فایل‌های data/vfs/in را می‌خواند و پس از پردازش به processed منتقل می‌کند."""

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
        self._thread = threading.Thread(target=self._loop, name="vfs", daemon=True)
        self._thread.start()
        logger.info("VFS watching %s", self._inbox)

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._tick()
            except Exception:
                logger.exception("VFS poll failed")
            if self._stop.wait(self._interval_seconds):
                return

    def _tick(self) -> None:
        for path in iter_message_files(self._inbox):
            try:
                context = self._builder.build(
                    path.read_bytes(),
                    content_type=content_type_for(path),
                    transport="vfs",
                    path=f"/vfs/{path.name}",
                    method="READ",
                )
                self._on_message(context)
            except BuilderError:
                logger.exception("VFS rejected %s", path.name)
            except Exception:
                logger.exception("VFS failed for %s", path.name)
            finally:
                if path.exists():
                    move_file(path, self._processed)
