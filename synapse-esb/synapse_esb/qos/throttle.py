"""محدودیت تعداد درخواست در یک بازهٔ زمانی."""

from __future__ import annotations

import threading
import time

from synapse_esb.message.context import MessageContext


class ThrottlePolicy:
    """برای هر کلید، بیش از حد مجاز در پنجرهٔ زمانی قبول نمی‌کند."""

    def __init__(self, limit: int, window_seconds: float) -> None:
        self._limit = limit
        self._window_seconds = window_seconds
        self._lock = threading.Lock()
        self._buckets: dict[str, list[float]] = {}

    def allow(self, context: MessageContext) -> bool:
        key = context.header("X-Api-Key") or f"{context.transport}:{context.path}"
        now = time.monotonic()
        with self._lock:
            bucket = self._buckets.setdefault(key, [])
            bucket[:] = [stamp for stamp in bucket if now - stamp < self._window_seconds]
            if len(bucket) >= self._limit:
                return False
            bucket.append(now)
        return True
