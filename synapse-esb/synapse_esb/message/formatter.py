"""Message Formatters: تبدیل MessageContext به بایت‌های روی سیم."""

from __future__ import annotations

import struct

from synapse_esb.message.builder import HESSIAN_MAGIC
from synapse_esb.message.context import MessageContext, media_type


class MessageFormatter:
    """خروجی را به همان شش فرمت Builder برمی‌گرداند."""

    def format(self, context: MessageContext) -> tuple[bytes, str]:
        fmt = str(context.properties.get("format", ""))
        content_type = media_type(context.content_type) or "application/octet-stream"
        if fmt == "hessian" or content_type == "application/x-hessian":
            return _wrap_hessian(context.payload), "application/x-hessian"
        if fmt == "json":
            return context.payload, "application/json"
        if fmt == "soap":
            return context.payload, "application/soap+xml"
        if fmt == "pox":
            return context.payload, "application/xml"
        if fmt == "text":
            return context.payload, "text/plain"
        if fmt == "binary":
            return context.payload, "application/octet-stream"
        return context.payload, content_type


def _wrap_hessian(payload: bytes) -> bytes:
    return HESSIAN_MAGIC + struct.pack(">I", len(payload)) + payload
