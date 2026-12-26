"""SQLite واقعی برای Registry، شناسهٔ پیام‌ها، لاگ و تاریخچهٔ متریک."""

from __future__ import annotations

import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path


class Database:
    """اتصال مشترک لایه‌ها به فایل esb.sqlite."""

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._create_schema()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def put_registry(self, key: str, value: str) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO registry(key, value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value = excluded.value,
                    updated_at = excluded.updated_at
                """,
                (key, value, _now()),
            )
            self._conn.commit()

    def get_registry(self, key: str) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM registry WHERE key = ?",
                (key,),
            ).fetchone()
        if row is None:
            return None
        return str(row["value"])

    def list_registry(self, prefix: str) -> list[str]:
        escaped = (
            prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        )
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT key FROM registry
                WHERE key LIKE ? ESCAPE '\\'
                ORDER BY key
                """,
                (escaped + "%",),
            ).fetchall()
        return [str(row["key"]) for row in rows]

    def remember_message(self, message_id: str) -> bool:
        """اگر شناسه تازه باشد True برمی‌گرداند."""
        with self._lock:
            try:
                self._conn.execute(
                    "INSERT INTO seen_messages(message_id, seen_at) VALUES (?, ?)",
                    (message_id, _now()),
                )
                self._conn.commit()
            except sqlite3.IntegrityError:
                return False
        return True

    def log_step(self, message_id: str, step: str, detail: str) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO mediation_log(message_id, step, detail, created_at)
                VALUES (?, ?, ?, ?)
                """,
                (message_id, step, detail[:500], _now()),
            )
            self._conn.commit()

    def snapshot_metric(self, name: str, value: int) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO metrics(name, value, created_at) VALUES (?, ?, ?)",
                (name, value, _now()),
            )
            self._conn.commit()

    def _create_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS registry (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS seen_messages (
                    message_id TEXT PRIMARY KEY,
                    seen_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS mediation_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    message_id TEXT NOT NULL,
                    step TEXT NOT NULL,
                    detail TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS metrics (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    value INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )
            self._conn.commit()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()
