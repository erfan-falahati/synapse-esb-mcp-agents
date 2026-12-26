"""فهرست مرتب میانجی‌ها."""

from __future__ import annotations

import json

from synapse_esb.management.database import Database
from synapse_esb.mediation.mediator import MediationError, MediatorFactory
from synapse_esb.message.context import MessageContext
from synapse_esb.registry.registry import Registry


class SequenceRunner:
    """تعریف سیکونس را از Registry می‌خواند و میانجی‌ها را به ترتیب اجرا می‌کند."""

    def __init__(
        self,
        registry: Registry,
        database: Database,
        factory: MediatorFactory,
    ) -> None:
        self._registry = registry
        self._database = database
        self._factory = factory

    def run(self, name: str, context: MessageContext) -> None:
        raw = self._registry.get(f"sequence:{name}")
        if raw is None:
            raise MediationError(f"sequence not found: {name}")
        steps = json.loads(raw)
        if not isinstance(steps, list):
            raise MediationError(f"sequence {name} is not a list")
        for step in steps:
            if not isinstance(step, dict):
                raise MediationError(f"mediator spec in {name} must be an object")
            mediator = self._factory.create(step)
            self._database.log_step(
                context.message_id,
                str(step.get("type", "mediator")),
                json.dumps(step, ensure_ascii=False)[:300],
            )
            keep_going = mediator.mediate(context)
            if not keep_going or context.dropped:
                break
