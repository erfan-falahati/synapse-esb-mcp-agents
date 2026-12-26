"""کش پاسخ با زمان انقضا."""

from __future__ import annotations

import hashlib
import threading
import time
from dataclasses import dataclass

from synapse_esb.message.context import MessageContext


@dataclass
class _CacheEntry:
    expires_at: float
    status: int
    payload: bytes
    content_type: str
    headers: dict[str, str]
    properties: dict[str, object]


class ResponseCache:
    """پاسخ موفق را برای مدت TTL نگه می‌دارد."""

    def __init__(self, ttl_seconds: float) -> None:
        self._ttl_seconds = ttl_seconds
        self._lock = threading.Lock()
        self._entries: dict[str, _CacheEntry] = {}

    def get(self, context: MessageContext) -> MessageContext | None:
        key = request_cache_key(context)
        now = time.monotonic()
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return None
            if entry.expires_at <= now:
                del self._entries[key]
                return None
            cached = entry
        clone = context.clone()
        clone.status = cached.status
        clone.payload = bytes(cached.payload)
        clone.content_type = cached.content_type
        clone.headers = dict(cached.headers)
        clone.properties = dict(cached.properties)
        clone.message_id = context.message_id
        clone.explicit_id = context.explicit_id
        clone.set_header("X-Message-Id", context.message_id)
        clone.properties["cache"] = "hit"
        return clone

    def put(self, context: MessageContext) -> None:
        if context.status >= 400 or context.dropped:
            return
        entry = _CacheEntry(
            expires_at=time.monotonic() + self._ttl_seconds,
            status=context.status,
            payload=bytes(context.payload),
            content_type=context.content_type,
            headers=dict(context.headers),
            properties=dict(context.properties),
        )
        key = context.properties.get("_request_cache_key")
        if not isinstance(key, str):
            return
        with self._lock:
            self._entries[key] = entry


def request_cache_key(context: MessageContext) -> str:
    digest = hashlib.sha256(context.payload).hexdigest()
    return (f"{context.transport}|{context.method}|{context.path}|"
            f"{context.properties.get('query', '')}|{context.content_type}|{digest}")
