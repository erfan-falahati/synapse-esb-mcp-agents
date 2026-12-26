"""MessageContext: شیء مشترکی که همهٔ لایه‌ها روی آن کار می‌کنند."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


def media_type(content_type: str) -> str:
    """بخش نوع رسانه را از مقدار Content-Type جدا می‌کند."""
    return content_type.split(";", 1)[0].strip().lower()


def format_name(content_type: str) -> str:
    """نام Builder/Formatter متناظر با Content-Type."""
    mapping = {
        "application/json": "json",
        "application/soap+xml": "soap",
        "application/xml": "pox",
        "text/xml": "pox",
        "text/plain": "text",
        "application/x-hessian": "hessian",
        "application/octet-stream": "binary",
    }
    return mapping.get(media_type(content_type), "binary")


@dataclass
class MessageContext:
    """نمایش داخلی یک پیام در مسیر میانجی‌گری."""

    message_id: str
    headers: dict[str, str]
    payload: bytes
    properties: dict[str, Any] = field(default_factory=dict)
    transport: str = "http"
    content_type: str = "application/json"
    method: str = "POST"
    path: str = "/"
    status: int = 200
    dropped: bool = False
    explicit_id: bool = False

    def header(self, name: str) -> str | None:
        target = name.lower()
        for key, value in self.headers.items():
            if key.lower() == target:
                return value
        return None

    def set_header(self, name: str, value: str) -> None:
        clean_name = _single_line(name)
        clean_value = _single_line(value)
        for key in list(self.headers):
            if key.lower() == clean_name.lower():
                del self.headers[key]
        self.headers[clean_name] = clean_value

    def clone(self) -> MessageContext:
        return MessageContext(
            message_id=self.message_id,
            headers=dict(self.headers),
            payload=bytes(self.payload),
            properties=dict(self.properties),
            transport=self.transport,
            content_type=self.content_type,
            method=self.method,
            path=self.path,
            status=self.status,
            dropped=self.dropped,
            explicit_id=self.explicit_id,
        )


def _single_line(value: str) -> str:
    return value.replace("\r", "").replace("\n", "")
