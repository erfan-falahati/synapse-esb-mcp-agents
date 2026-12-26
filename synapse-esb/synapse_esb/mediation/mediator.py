"""میانجی‌های کوچک داخل یک سیکونس."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any, Protocol

from synapse_esb.management.database import Database
from synapse_esb.mediation.endpoint import EndpointRouter
from synapse_esb.message.context import MessageContext, format_name
from synapse_esb.registry.registry import Registry

logger = logging.getLogger(__name__)


class MediationError(Exception):
    """تعریف سیکونس یا میانجی قابل اجرا نیست."""


class Mediator(Protocol):
    def mediate(self, context: MessageContext) -> bool:
        """False یعنی ادامهٔ سیکونس متوقف شود."""


@dataclass
class MediatorDeps:
    registry: Registry
    database: Database
    endpoints: EndpointRouter


class MediatorFactory:
    """از روی شیء JSON تعریف‌شده در Registry یک میانجی می‌سازد."""

    def __init__(self, deps: MediatorDeps) -> None:
        self._deps = deps

    def create(self, spec: dict[str, Any]) -> Mediator:
        kind = str(spec.get("type", ""))
        kinds: dict[str, type[Mediator]] = {
            "log": LogMediator,
            "property": PropertyMediator,
            "header": HeaderMediator,
            "filter": FilterMediator,
            "payload": PayloadMediator,
            "drop": DropMediator,
            "send": SendMediator,
        }
        mediator_type = kinds.get(kind)
        if mediator_type is None:
            raise MediationError(f"unknown mediator: {kind}")
        return mediator_type(spec, self._deps)


class LogMediator:
    def __init__(self, spec: dict[str, Any], deps: MediatorDeps) -> None:
        self._spec = spec
        self._deps = deps

    def mediate(self, context: MessageContext) -> bool:
        message = str(self._spec.get("message", "log"))
        preview = context.payload[:180]
        try:
            text = preview.decode()
        except UnicodeDecodeError:
            text = preview.hex()
        logger.info(
            "%s id=%s transport=%s path=%s payload=%s",
            message,
            context.message_id,
            context.transport,
            context.path,
            text,
        )
        self._deps.database.log_step(context.message_id, "log", message)
        return True


class PropertyMediator:
    def __init__(self, spec: dict[str, Any], deps: MediatorDeps) -> None:
        self._spec = spec
        self._deps = deps

    def mediate(self, context: MessageContext) -> bool:
        name = str(self._spec["name"])
        context.properties[name] = _resolve(str(self._spec.get("value", "")), self._deps.registry)
        return True


class HeaderMediator:
    def __init__(self, spec: dict[str, Any], deps: MediatorDeps) -> None:
        self._spec = spec
        self._deps = deps

    def mediate(self, context: MessageContext) -> bool:
        value = _resolve(str(self._spec.get("value", "")), self._deps.registry)
        context.set_header(str(self._spec["name"]), value)
        return True


class FilterMediator:
    def __init__(self, spec: dict[str, Any], deps: MediatorDeps) -> None:
        self._spec = spec
        self._deps = deps

    def mediate(self, context: MessageContext) -> bool:
        actual = str(context.properties.get(str(self._spec.get("property", "")), ""))
        expected = str(self._spec.get("equals", ""))
        if actual == expected:
            return True
        if str(self._spec.get("else", "continue")) == "drop":
            context.dropped = True
            context.status = 403
            context.content_type = "application/json"
            context.properties["format"] = "json"
            context.payload = json.dumps({"dropped": True}, ensure_ascii=False).encode()
            return False
        return True


class PayloadMediator:
    def __init__(self, spec: dict[str, Any], deps: MediatorDeps) -> None:
        self._spec = spec
        self._deps = deps

    def mediate(self, context: MessageContext) -> bool:
        mode = str(self._spec.get("mode", "set"))
        if mode == "json-wrap":
            _wrap_json(context, self._spec, self._deps.registry)
            return True
        body = _resolve(str(self._spec.get("body", "")), self._deps.registry)
        body = body.replace("$payload", context.payload.decode("utf-8", errors="replace"))
        context.payload = body.encode()
        context.content_type = str(self._spec.get("content_type", "text/plain"))
        context.properties["format"] = format_name(context.content_type)
        return True


class DropMediator:
    def __init__(self, spec: dict[str, Any], deps: MediatorDeps) -> None:
        self._spec = spec
        self._deps = deps

    def mediate(self, context: MessageContext) -> bool:
        context.dropped = True
        context.status = int(self._spec.get("status", 202))
        message = str(self._spec.get("message", "dropped"))
        context.content_type = "application/json"
        context.properties["format"] = "json"
        context.payload = json.dumps(
            {"dropped": True, "message": message},
            ensure_ascii=False,
        ).encode()
        self._deps.database.log_step(context.message_id, "drop", message)
        return False


class SendMediator:
    def __init__(self, spec: dict[str, Any], deps: MediatorDeps) -> None:
        self._spec = spec
        self._deps = deps

    def mediate(self, context: MessageContext) -> bool:
        endpoint = str(self._spec["endpoint"])
        self._deps.endpoints.send(endpoint, context)
        context.properties["sent"] = True
        return True


def _resolve(value: str, registry: Registry) -> str:
    prefix = "registry:"
    if not value.startswith(prefix):
        return value
    found = registry.get(value[len(prefix) :])
    return "" if found is None else found


def _wrap_json(context: MessageContext, spec: dict[str, Any], registry: Registry) -> None:
    text = context.payload.decode("utf-8", errors="replace")
    try:
        echo: object = json.loads(text) if text else None
    except json.JSONDecodeError:
        echo = text
    body: dict[str, object] = {"echo": echo}
    fields = spec.get("registry_fields", {})
    if isinstance(fields, dict):
        for field, key in fields.items():
            body[str(field)] = registry.get(str(key)) or ""
    context.payload = json.dumps(body, ensure_ascii=False).encode()
    context.content_type = "application/json"
    context.properties["format"] = "json"


