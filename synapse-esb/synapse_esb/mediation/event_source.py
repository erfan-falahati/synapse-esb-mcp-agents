"""ورود پیام‌های رویدادی به یک سیکونس."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class EventSource:
    name: str
    transport: str
    sequence: str | None
    endpoint: str | None
    secured: bool = False
    queue: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> EventSource:
        return cls(
            name=str(data["name"]),
            transport=str(data.get("transport", "")),
            sequence=str(data["sequence"]) if data.get("sequence") else None,
            endpoint=str(data["endpoint"]) if data.get("endpoint") else None,
            secured=bool(data.get("secured", False)),
            queue=str(data["queue"]) if data.get("queue") else None,
        )
