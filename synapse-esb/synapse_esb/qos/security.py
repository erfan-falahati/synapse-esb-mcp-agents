"""بررسی توکن یا API Key."""

from __future__ import annotations

import hmac

from synapse_esb.message.context import MessageContext


class SecurityPolicy:
    """درخواست را فقط وقتی می‌پذیرد که کلید مجاز در هدر باشد."""

    def __init__(self, header_name: str, keys: list[str]) -> None:
        self._header_name = header_name
        self._keys = keys

    def allow(self, context: MessageContext) -> bool:
        provided = context.header(self._header_name) or ""
        return any(_same(provided, key) for key in self._keys)


def _same(left: str, right: str) -> bool:
    try:
        return hmac.compare_digest(left, right)
    except ValueError:
        return False
