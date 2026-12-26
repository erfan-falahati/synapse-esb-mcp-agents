"""Message Builders: تبدیل بایت‌های روی سیم به MessageContext."""

from __future__ import annotations

import json
import struct
import uuid
import xml.etree.ElementTree as ET
from xml.etree.ElementTree import Element

from synapse_esb.message.context import MessageContext, media_type

HESSIAN_MAGIC = b"HES1"


class BuilderError(Exception):
    """بدنهٔ پیام با فرمت اعلام‌شده سازگار نیست."""


class MessageBuilder:
    """POX، SOAP، Text، Binary، Hessian و JSON را می‌شناسد."""

    def build(
        self,
        payload: bytes,
        *,
        content_type: str,
        transport: str,
        path: str,
        method: str,
        headers: dict[str, str] | None = None,
    ) -> MessageContext:
        message_headers = dict(headers or {})
        message_id, explicit = _message_id(message_headers)
        context = MessageContext(
            message_id=message_id,
            headers=message_headers,
            payload=payload,
            transport=transport,
            content_type=content_type or "application/json",
            method=method,
            path=path,
            explicit_id=explicit,
        )
        context.set_header("X-Message-Id", message_id)
        fmt = self._detect(media_type(context.content_type), payload)
        self._apply(fmt, context)
        return context

    def _detect(self, content_type: str, payload: bytes) -> str:
        if content_type == "application/json":
            return "json"
        if content_type == "application/soap+xml":
            return "soap"
        if content_type in {"text/xml", "application/xml"}:
            return "soap" if _looks_like_soap(payload) else "pox"
        if content_type == "text/plain":
            return "text"
        if content_type == "application/x-hessian":
            return "hessian"
        if content_type == "application/octet-stream":
            return "binary"
        if content_type == "":
            return "json" if not payload else "text"
        return "binary"

    def _apply(self, fmt: str, context: MessageContext) -> None:
        context.properties["format"] = fmt
        if fmt == "json":
            _read_json(context)
            context.content_type = "application/json"
            return
        if fmt == "soap":
            context.properties["soap.body"] = _soap_body(context.payload)
            context.content_type = "application/soap+xml"
            return
        if fmt == "pox":
            root = _parse_xml(context.payload, "POX")
            context.properties["pox.root"] = _local_name(root.tag)
            context.content_type = "application/xml"
            return
        if fmt == "text":
            _decode_text(context.payload)
            context.content_type = "text/plain"
            return
        if fmt == "hessian":
            context.payload = _unwrap_hessian(context.payload)
            context.content_type = "application/x-hessian"
            return
        context.content_type = "application/octet-stream"


def _message_id(headers: dict[str, str]) -> tuple[str, bool]:
    for key, value in headers.items():
        if key.lower() == "x-message-id" and value.strip():
            return value.strip(), True
    return str(uuid.uuid4()), False


def _read_json(context: MessageContext) -> None:
    if not context.payload.strip():
        context.payload = b"null"
    try:
        json.loads(context.payload)
    except json.JSONDecodeError as exc:
        raise BuilderError(f"invalid JSON: {exc.msg}") from exc


def _looks_like_soap(payload: bytes) -> bool:
    try:
        root = ET.fromstring(payload)
    except ET.ParseError:
        return False
    return _local_name(root.tag) == "Envelope"


def _parse_xml(payload: bytes, label: str) -> Element:
    try:
        return ET.fromstring(payload)
    except ET.ParseError as exc:
        raise BuilderError(f"invalid {label} XML: {exc}") from exc


def _soap_body(payload: bytes) -> str:
    root = _parse_xml(payload, "SOAP")
    if _local_name(root.tag) != "Envelope":
        raise BuilderError("SOAP envelope is required")
    for child in list(root):
        if _local_name(child.tag) == "Body":
            return "".join(ET.tostring(node, encoding="unicode") for node in list(child))
    return ""


def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _decode_text(payload: bytes) -> str:
    try:
        return payload.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise BuilderError("text payload is not UTF-8") from exc


def _unwrap_hessian(payload: bytes) -> bytes:
    if len(payload) < 8 or not payload.startswith(HESSIAN_MAGIC):
        raise BuilderError("invalid hessian envelope")
    length = struct.unpack(">I", payload[4:8])[0]
    body = payload[8:]
    if length != len(body):
        raise BuilderError("hessian length mismatch")
    return body
