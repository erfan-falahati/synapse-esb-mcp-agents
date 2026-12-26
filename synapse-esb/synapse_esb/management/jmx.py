"""شمارنده‌های مدیریتی که از مسیر HTTP /jmx/metrics خوانده می‌شوند."""

from __future__ import annotations

import json
import threading

from synapse_esb.management.database import Database

COUNTERS = (
    "requests",
    "security_rejected",
    "throttled",
    "cache_hit",
    "cache_miss",
    "retries",
    "endpoint_errors",
    "duplicates",
    "events",
    "tasks",
)


class JmxRegistry:
    """متریک‌های درون‌حافظه با تصویر لحظه‌ای در جدول metrics."""

    def __init__(self, database: Database) -> None:
        self._database = database
        self._lock = threading.Lock()
        self._counters = {name: 0 for name in COUNTERS}

    def inc(self, name: str, amount: int = 1) -> None:
        with self._lock:
            self._counters[name] = self._counters.get(name, 0) + amount

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._counters)

    def render(self) -> str:
        counters = self.snapshot()
        for name, value in counters.items():
            self._database.snapshot_metric(name, value)
        return json.dumps({"counters": counters}, indent=2)
