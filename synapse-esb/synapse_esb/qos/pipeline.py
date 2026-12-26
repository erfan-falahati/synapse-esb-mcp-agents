"""ترتیب ثابت QoS: امنیت، نرخ، کش، پیام قابل‌اتکا."""

from __future__ import annotations

import json
import logging

from synapse_esb.management.database import Database
from synapse_esb.management.jmx import JmxRegistry
from synapse_esb.mediation.endpoint import EndpointRouter
from synapse_esb.message.context import MessageContext
from synapse_esb.qos.cache import ResponseCache, request_cache_key
from synapse_esb.qos.reliable import ReliableMessaging
from synapse_esb.qos.security import SecurityPolicy
from synapse_esb.qos.throttle import ThrottlePolicy

logger = logging.getLogger(__name__)


class QosPipeline:
    """قبل از میانجی‌گری تصمیم می‌گیرد و بعد از موفقیت، کش را پر می‌کند."""

    def __init__(
        self,
        database: Database,
        jmx: JmxRegistry,
        endpoints: EndpointRouter,
        security: dict[str, object],
        throttle: dict[str, object],
        cache: dict[str, object],
        reliable: dict[str, object],
    ) -> None:
        keys = security.get("keys", [])
        key_list = [str(item) for item in keys] if isinstance(keys, list) else []
        self._jmx = jmx
        self._security = SecurityPolicy(str(security.get("header", "X-Api-Key")), key_list)
        self._throttle = ThrottlePolicy(
            int(throttle.get("limit", 30)),
            float(throttle.get("window_seconds", 60)),
        )
        self._cache = ResponseCache(float(cache.get("ttl_seconds", 30)))
        self._reliable = ReliableMessaging(
            database,
            jmx,
            endpoints,
            int(reliable.get("max_retries", 2)),
            float(reliable.get("retry_delay_seconds", 0.1)),
        )

    def before(
        self,
        context: MessageContext,
        *,
        secured: bool,
        cacheable: bool,
    ) -> MessageContext | None:
        if secured and not self._security.allow(context):
            self._jmx.inc("security_rejected")
            logger.info("security rejected id=%s path=%s", context.message_id, context.path)
            return _reject(context, 401, "invalid api key")
        if not self._throttle.allow(context):
            self._jmx.inc("throttled")
            logger.info("throttled id=%s path=%s", context.message_id, context.path)
            return _reject(context, 429, "rate limit exceeded")
        if not self._reliable.accept(context):
            self._jmx.inc("duplicates")
            logger.info("duplicate id=%s", context.message_id)
            return _reject(context, 409, "duplicate message")
        if cacheable:
            context.properties["_request_cache_key"] = request_cache_key(context)
            cached = self._cache.get(context)
            if cached is not None:
                self._jmx.inc("cache_hit")
                logger.info("cache hit id=%s path=%s", context.message_id, context.path)
                return cached
            self._jmx.inc("cache_miss")
        return None

    def store(self, context: MessageContext, *, cacheable: bool) -> None:
        if cacheable:
            self._cache.put(context)

    def send(self, endpoint_name: str, context: MessageContext) -> None:
        self._reliable.send(endpoint_name, context)


def _reject(context: MessageContext, status: int, error: str) -> MessageContext:
    context.status = status
    context.content_type = "application/json"
    context.properties["format"] = "json"
    context.payload = json.dumps({"error": error}, ensure_ascii=False).encode()
    return context
