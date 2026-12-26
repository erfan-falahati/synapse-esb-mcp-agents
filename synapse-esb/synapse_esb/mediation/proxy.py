"""سرویس پروکسی: مسیر ورودی، سیکونس و اندپوینت."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class ProxyService:
    name: str
    path: str
    transports: list[str]
    in_sequence: str | None
    out_sequence: str | None
    endpoint: str | None
    secured: bool

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ProxyService:
        transports = data.get("transports", ["http"])
        transport_list = [str(item) for item in transports] if isinstance(transports, list) else ["http"]
        return cls(
            name=str(data["name"]),
            path=_normalize_path(str(data.get("path", "/"))),
            transports=transport_list,
            in_sequence=_optional(data.get("in_sequence")),
            out_sequence=_optional(data.get("out_sequence")),
            endpoint=_optional(data.get("endpoint")),
            secured=bool(data.get("secured", False)),
        )


def _optional(value: object) -> str | None:
    if value is None or value == "":
        return None
    return str(value)


def _normalize_path(path: str) -> str:
    if path != "/" and path.endswith("/"):
        return path[:-1]
    return path or "/"
