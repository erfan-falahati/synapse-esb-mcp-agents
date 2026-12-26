"""مخزن کلید/مقدار که Engine برای سیکونس، اندپوینت و پروکسی به آن رجوع می‌کند."""

from __future__ import annotations

import json
from typing import Any

from synapse_esb.management.database import Database


class Registry:
    """مقادیر پیکربندی را در SQLite نگه می‌دارد."""

    def __init__(self, database: Database) -> None:
        self._database = database

    def get(self, key: str) -> str | None:
        return self._database.get_registry(key)

    def put(self, key: str, value: str) -> None:
        self._database.put_registry(key, value)

    def list_keys(self, prefix: str = "") -> list[str]:
        return self._database.list_registry(prefix)

    def load_config(self, config: dict[str, Any]) -> None:
        for key, value in config.get("registry", {}).items():
            self.put(str(key), value if isinstance(value, str) else json.dumps(value))
        for name, steps in config.get("sequences", {}).items():
            self.put(f"sequence:{name}", json.dumps(steps, ensure_ascii=False))
        for name, endpoint in config.get("endpoints", {}).items():
            self.put(f"endpoint:{name}", json.dumps(endpoint, ensure_ascii=False))
        for proxy in config.get("proxies", []):
            self.put(f"proxy:{proxy['name']}", json.dumps(proxy, ensure_ascii=False))
        for source in config.get("event_sources", []):
            self.put(f"event:{source['name']}", json.dumps(source, ensure_ascii=False))
        for task in config.get("tasks", []):
            self.put(f"task:{task['name']}", json.dumps(task, ensure_ascii=False))
