"""مقصد نهایی یک پیام پس از میانجی‌گری."""

from __future__ import annotations

import base64
import json
import logging
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from urllib.request import Request

from synapse_esb.message.context import MessageContext, format_name
from synapse_esb.message.formatter import MessageFormatter
from synapse_esb.registry.registry import Registry
from synapse_esb.transport.jms_transport import JmsQueue

logger = logging.getLogger(__name__)

_HTTP_METHODS = {"GET", "POST", "PUT", "DELETE", "PATCH"}


class EndpointError(Exception):
    """ارسال به اندپوینت ناموفق بود."""


class EndpointRouter:
    """تعریف اندپوینت را هر بار از Registry می‌خواند و ارسال می‌کند."""

    def __init__(self, registry: Registry, root: Path, queues: JmsQueue) -> None:
        self._registry = registry
        self._root = root
        self._queues = queues

    def send(self, name: str, context: MessageContext) -> None:
        raw = self._registry.get(f"endpoint:{name}")
        if raw is None:
            raise EndpointError(f"unknown endpoint: {name}")
        spec = json.loads(raw)
        if not isinstance(spec, dict):
            raise EndpointError(f"endpoint {name} is not an object")
        kind = str(spec.get("type", ""))
        handlers = {
            "echo": self._echo,
            "fault": self._fault,
            "http": self._http,
            "vfs": self._vfs,
            "jms": self._jms,
            "mail": self._mail,
        }
        handler = handlers.get(kind)
        if handler is None:
            raise EndpointError(f"unsupported endpoint type: {kind}")
        handler(spec, context)
        context.properties["endpoint"] = name
        logger.info("endpoint %s (%s) id=%s", name, kind, context.message_id)

    def _echo(self, spec: dict[str, Any], context: MessageContext) -> None:
        context.status = 200
        context.set_header("X-Endpoint", str(spec.get("name", "echo")))

    def _fault(self, spec: dict[str, Any], context: MessageContext) -> None:
        del context
        raise EndpointError(str(spec.get("message", "endpoint failed")))

    def _http(self, spec: dict[str, Any], context: MessageContext) -> None:
        method = str(spec.get("method", context.method)).upper()
        if method not in _HTTP_METHODS:
            method = "POST"
        data = None if method in {"GET", "DELETE"} else context.payload
        request = Request(
            str(spec["url"]),
            data=data,
            method=method,
            headers={
                "Content-Type": context.content_type,
                "User-Agent": "synapse-esb-educational",
                "X-Message-Id": context.message_id,
            },
        )
        timeout = float(spec.get("timeout_seconds", 5))
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                context.payload = response.read()
                context.status = response.status
                context.content_type = response.headers.get(
                    "Content-Type",
                    context.content_type,
                )
                context.properties["format"] = format_name(context.content_type)
        except urllib.error.HTTPError as exc:
            body = exc.read()
            raise EndpointError(f"HTTP {exc.code}: {body[:200]!r}") from exc
        except urllib.error.URLError as exc:
            raise EndpointError(f"HTTP endpoint unreachable: {exc.reason}") from exc

    def _vfs(self, spec: dict[str, Any], context: MessageContext) -> None:
        folder = _resolve(self._root, str(spec["path"]))
        folder.mkdir(parents=True, exist_ok=True)
        target = folder / f"{_safe_name(context.message_id)}{_extension(context.content_type)}"
        target.write_bytes(MessageFormatter().format(context)[0])
        _replace_with_json(context, {"written": str(target)})

    def _jms(self, spec: dict[str, Any], context: MessageContext) -> None:
        queue = str(spec["queue"])
        self._queues.put(
            queue,
            {
                "message_id": context.message_id,
                "headers": context.headers,
                "content_type": context.content_type,
                "payload": base64.b64encode(MessageFormatter().format(context)[0]).decode("ascii"),
                "encoding": "base64",
            },
        )
        _replace_with_json(context, {"queued": queue, "message_id": context.message_id})

    def _mail(self, spec: dict[str, Any], context: MessageContext) -> None:
        folder = _resolve(self._root, str(spec.get("path", "data/mail/outbox")))
        folder.mkdir(parents=True, exist_ok=True)
        target = folder / f"{_safe_name(context.message_id)}.mail"
        text = context.payload.decode("utf-8", errors="replace")
        target.write_text(
            "\n".join(
                [
                    f"X-Message-Id: {context.message_id}",
                    f"Content-Type: {context.content_type}",
                    "Subject: synapse-out",
                    "",
                    text,
                ]
            ),
            encoding="utf-8",
        )
        _replace_with_json(context, {"mailed": str(target)})


def _resolve(root: Path, raw_path: str) -> Path:
    path = Path(raw_path)
    if path.is_absolute():
        return path
    return root / path


def _safe_name(value: str) -> str:
    cleaned = "".join(char if char.isalnum() or char in "-._" else "_" for char in value)
    return cleaned[:80] or "message"


def _extension(content_type: str) -> str:
    mapping = {
        "application/json": ".json",
        "application/xml": ".xml",
        "text/xml": ".xml",
        "application/soap+xml": ".soap",
        "text/plain": ".txt",
        "application/x-hessian": ".hes",
    }
    return mapping.get(content_type.split(";", 1)[0].strip().lower(), ".bin")


def _replace_with_json(context: MessageContext, body: dict[str, str]) -> None:
    context.payload = json.dumps(body, ensure_ascii=False).encode()
    context.content_type = "application/json"
    context.properties["format"] = "json"
    context.status = 200
