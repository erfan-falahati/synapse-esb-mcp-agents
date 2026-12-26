"""تلاش مجدد اندپوینت و رد کردن شناسهٔ تکراری."""

from __future__ import annotations

import time

from synapse_esb.management.database import Database
from synapse_esb.management.jmx import JmxRegistry
from synapse_esb.mediation.endpoint import EndpointError, EndpointRouter
from synapse_esb.message.context import MessageContext


class ReliableMessaging:
    """پیام با شناسهٔ صریح را یک‌بار می‌پذیرد و ارسال ناموفق را تکرار می‌کند."""

    def __init__(
        self,
        database: Database,
        jmx: JmxRegistry,
        endpoints: EndpointRouter,
        max_retries: int,
        delay_seconds: float,
    ) -> None:
        self._database = database
        self._jmx = jmx
        self._endpoints = endpoints
        self._max_retries = max_retries
        self._delay_seconds = delay_seconds

    def accept(self, context: MessageContext) -> bool:
        if not context.explicit_id:
            return True
        return self._database.remember_message(context.message_id)

    def send(self, endpoint_name: str, context: MessageContext) -> None:
        attempts = self._max_retries + 1
        last_error: EndpointError | None = None
        for attempt in range(1, attempts + 1):
            try:
                self._endpoints.send(endpoint_name, context)
                return
            except EndpointError as exc:
                last_error = exc
                if attempt == attempts:
                    break
                self._jmx.inc("retries")
                self._database.log_step(
                    context.message_id,
                    "retry",
                    f"{endpoint_name} attempt {attempt}: {exc}",
                )
                time.sleep(self._delay_seconds)
        if last_error is None:
            raise EndpointError(f"endpoint failed: {endpoint_name}")
        raise last_error
