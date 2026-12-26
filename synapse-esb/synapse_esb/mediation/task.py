"""کارهای دوره‌ای که یک پیام مصنوعی وارد موتور می‌کنند."""

from __future__ import annotations

import json
import logging
import threading
import time
from dataclasses import dataclass
from typing import Protocol

from synapse_esb.message.builder import MessageBuilder
from synapse_esb.message.context import MessageContext
from synapse_esb.registry.registry import Registry

logger = logging.getLogger(__name__)


@dataclass
class ScheduledTask:
    name: str
    interval_seconds: float
    sequence: str | None
    endpoint: str | None
    payload: str
    content_type: str = "application/json"

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> ScheduledTask:
        return cls(
            name=str(data["name"]),
            interval_seconds=float(data.get("interval_seconds", 30)),
            sequence=str(data["sequence"]) if data.get("sequence") else None,
            endpoint=str(data["endpoint"]) if data.get("endpoint") else None,
            payload=str(data.get("payload", "{}")),
            content_type=str(data.get("content_type", "application/json")),
        )


class TaskPump(Protocol):
    def handle_task(self, task: ScheduledTask, context: MessageContext) -> MessageContext:
        """پیام ساخته‌شده توسط Task را میانجی‌گری می‌کند."""


class TaskScheduler:
    """هر Task را در نخ جدا و با فاصلهٔ ثابت اجرا می‌کند."""

    def __init__(self, registry: Registry, engine: TaskPump, builder: MessageBuilder) -> None:
        self._registry = registry
        self._engine = engine
        self._builder = builder
        self._tasks: list[ScheduledTask] = []
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []

    def load(self) -> None:
        self._tasks.clear()
        for key in self._registry.list_keys("task:"):
            raw = self._registry.get(key)
            if raw is None:
                continue
            spec = json.loads(raw)
            if isinstance(spec, dict):
                self._tasks.append(ScheduledTask.from_dict(spec))

    def start(self) -> None:
        for task in self._tasks:
            thread = threading.Thread(
                target=self._loop,
                args=(task,),
                name=f"task-{task.name}",
                daemon=True,
            )
            thread.start()
            self._threads.append(thread)
            logger.info("task %s every %ss", task.name, task.interval_seconds)

    def stop(self) -> None:
        self._stop.set()
        for thread in self._threads:
            thread.join()

    def _loop(self, task: ScheduledTask) -> None:
        while not self._stop.is_set():
            self._execute(task)
            if self._stop.wait(task.interval_seconds):
                return

    def _execute(self, task: ScheduledTask) -> None:
        try:
            message_id = f"task-{task.name}-{time.time_ns()}"
            context = self._builder.build(
                task.payload.encode(),
                content_type=task.content_type,
                transport="task",
                path=f"/tasks/{task.name}",
                method="TASK",
                headers={"X-Message-Id": message_id},
            )
            self._engine.handle_task(task, context)
        except Exception:
            logger.exception("task %s failed", task.name)
