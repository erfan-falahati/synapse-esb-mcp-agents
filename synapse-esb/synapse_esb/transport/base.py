"""قرارداد Receiver و ابزارهای مشترک Transport."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Protocol

from synapse_esb.message.context import MessageContext


class Receiver(Protocol):
    def start(self) -> None:
        """دریافت پیام را آغاز می‌کند."""

    def stop(self) -> None:
        """دریافت پیام را متوقف می‌کند."""


class Sender(Protocol):
    def send(self, context: MessageContext) -> None:
        """پیام را روی این Transport می‌فرستد."""


def iter_message_files(directory: Path) -> list[Path]:
    """فایل‌های واقعی یک پوشه را به ترتیب نام برمی‌گرداند."""
    if not directory.exists():
        return []
    files = [
        path
        for path in directory.iterdir()
        if path.is_file() and not path.name.startswith(".")
    ]
    return sorted(files, key=lambda path: path.name)


def move_file(path: Path, directory: Path) -> Path:
    """فایل را به پوشهٔ مقصد منتقل می‌کند و اگر نام تکراری باشد پسوند زمانی می‌گذارد."""
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / path.name
    if target.exists():
        target = directory / f"{path.stem}-{time.time_ns()}{path.suffix}"
    path.rename(target)
    return target


def content_type_for(path: Path) -> str:
    mapping = {
        ".json": "application/json",
        ".xml": "application/xml",
        ".soap": "application/soap+xml",
        ".txt": "text/plain",
        ".hes": "application/x-hessian",
        ".bin": "application/octet-stream",
        ".mail": "text/plain",
        ".fix": "text/plain",
    }
    return mapping.get(path.suffix.lower(), "application/octet-stream")
