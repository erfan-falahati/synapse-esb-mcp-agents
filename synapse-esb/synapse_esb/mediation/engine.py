"""موتور میانجی‌گری: نقطهٔ ورود HTTP، رویداد و Task."""

from __future__ import annotations

import json
import logging

from synapse_esb.management.database import Database
from synapse_esb.management.jmx import JmxRegistry
from synapse_esb.mediation.endpoint import EndpointError
from synapse_esb.mediation.event_source import EventSource
from synapse_esb.mediation.mediator import MediationError
from synapse_esb.mediation.proxy import ProxyService
from synapse_esb.mediation.sequence import SequenceRunner
from synapse_esb.mediation.task import ScheduledTask
from synapse_esb.message.context import MessageContext
from synapse_esb.qos.pipeline import QosPipeline
from synapse_esb.registry.registry import Registry

logger = logging.getLogger(__name__)


class MediationEngine:
    """Registry را می‌خواند، QoS را اعمال می‌کند و سیکونس را اجرا می‌کند."""

    def __init__(
        self,
        registry: Registry,
        database: Database,
        jmx: JmxRegistry,
        qos: QosPipeline,
        sequences: SequenceRunner,
    ) -> None:
        self._registry = registry
        self._database = database
        self._jmx = jmx
        self._qos = qos
        self._sequences = sequences

    def handle_http(self, context: MessageContext) -> MessageContext:
        self._jmx.inc("requests")
        proxy = self._proxy_for(context.path)
        if proxy is None:
            return _fail(context, 404, f"no proxy for path {context.path}")
        return self._dispatch(
            context,
            in_sequence=proxy.in_sequence,
            out_sequence=proxy.out_sequence,
            endpoint=proxy.endpoint,
            secured=proxy.secured,
            cacheable=True,
        )

    def handle_event(self, name: str, context: MessageContext) -> MessageContext:
        self._jmx.inc("events")
        source = self._event(name)
        if source is None:
            logger.warning("unknown event source %s", name)
            return _fail(context, 404, f"unknown event source {name}")
        return self._dispatch(
            context,
            in_sequence=source.sequence,
            out_sequence=None,
            endpoint=source.endpoint,
            secured=source.secured,
            cacheable=False,
        )

    def handle_task(self, task: ScheduledTask, context: MessageContext) -> MessageContext:
        self._jmx.inc("tasks")
        return self._dispatch(
            context,
            in_sequence=task.sequence,
            out_sequence=None,
            endpoint=task.endpoint,
            secured=False,
            cacheable=False,
        )

    def _dispatch(
        self,
        context: MessageContext,
        *,
        in_sequence: str | None,
        out_sequence: str | None,
        endpoint: str | None,
        secured: bool,
        cacheable: bool,
    ) -> MessageContext:
        blocked = self._qos.before(context, secured=secured, cacheable=cacheable)
        if blocked is not None:
            return blocked
        try:
            if in_sequence:
                self._sequences.run(in_sequence, context)
            if context.dropped:
                self._database.log_step(context.message_id, "dropped", str(context.status))
                return context
            if endpoint and not context.properties.get("sent"):
                self._qos.send(endpoint, context)
            if out_sequence:
                self._sequences.run(out_sequence, context)
        except EndpointError as exc:
            self._jmx.inc("endpoint_errors")
            logger.info("endpoint error id=%s: %s", context.message_id, exc)
            return _fail(context, 502, str(exc))
        except MediationError as exc:
            logger.info("mediation error id=%s: %s", context.message_id, exc)
            return _fail(context, 500, str(exc))
        except Exception:
            logger.exception("unexpected mediation failure id=%s", context.message_id)
            return _fail(context, 500, "mediation failed")
        self._qos.store(context, cacheable=cacheable)
        self._database.log_step(context.message_id, "done", str(context.status))
        return context

    def _proxy_for(self, path: str) -> ProxyService | None:
        normalized = path[:-1] if path != "/" and path.endswith("/") else path
        for key in self._registry.list_keys("proxy:"):
            raw = self._registry.get(key)
            if raw is None:
                continue
            data = json.loads(raw)
            if not isinstance(data, dict):
                continue
            proxy = ProxyService.from_dict(data)
            if proxy.path == normalized and "http" in proxy.transports:
                return proxy
        return None

    def _event(self, name: str) -> EventSource | None:
        raw = self._registry.get(f"event:{name}")
        if raw is None:
            return None
        data = json.loads(raw)
        if not isinstance(data, dict):
            return None
        return EventSource.from_dict(data)


def _fail(context: MessageContext, status: int, error: str) -> MessageContext:
    context.status = status
    context.content_type = "application/json"
    context.properties["format"] = "json"
    context.payload = json.dumps({"error": error}, ensure_ascii=False).encode()
    return context
