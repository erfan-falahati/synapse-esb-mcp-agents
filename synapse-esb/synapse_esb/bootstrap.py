"""سیم‌کشی لایه‌ها و اجرای برنامه."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any

from synapse_esb.management.database import Database
from synapse_esb.management.jmx import JmxRegistry
from synapse_esb.mediation.endpoint import EndpointRouter
from synapse_esb.mediation.engine import MediationEngine
from synapse_esb.mediation.event_source import EventSource
from synapse_esb.mediation.mediator import MediatorDeps, MediatorFactory
from synapse_esb.mediation.sequence import SequenceRunner
from synapse_esb.message.builder import MessageBuilder
from synapse_esb.message.context import MessageContext
from synapse_esb.message.formatter import MessageFormatter
from synapse_esb.qos.pipeline import QosPipeline
from synapse_esb.registry.registry import Registry
from synapse_esb.transport.base import Receiver
from synapse_esb.transport.fix_transport import FixTransport
from synapse_esb.transport.http_transport import HttpTransport
from synapse_esb.transport.jms_transport import JmsQueue, JmsTransport
from synapse_esb.transport.mail_transport import MailTransport
from synapse_esb.transport.vfs_transport import VfsTransport
from synapse_esb.mediation.task import TaskScheduler

logger = logging.getLogger(__name__)


class SynapseApp:
    """HTTP را در پیش‌زمینه و بقیهٔ Receiverها را در نخ‌های پس‌زمینه اجرا می‌کند."""

    def __init__(
        self,
        http: HttpTransport,
        receivers: list[Receiver],
        tasks: TaskScheduler,
        database: Database,
    ) -> None:
        self._http = http
        self._receivers = receivers
        self._tasks = tasks
        self._database = database

    def start(self) -> None:
        for receiver in self._receivers:
            receiver.start()
        self._tasks.start()
        try:
            self._http.serve_forever()
        finally:
            self._tasks.stop()
            for receiver in self._receivers:
                receiver.stop()
            self._http.stop()

    def request_stop(self) -> None:
        """از نخ دیگر سرور HTTP را می‌بندد تا start برگردد."""
        self._http.stop()

    @property
    def database(self) -> Database:
        return self._database


def assemble(root: Path) -> tuple[SynapseApp, MediationEngine, MessageBuilder]:
    """اجزای ESB را می‌سازد بدون آنکه سرور را بالا بیاورد."""
    config = _load_config(root)
    _ensure_dirs(root)
    database = Database(root / "data" / "esb.sqlite")
    jmx = JmxRegistry(database)
    registry = Registry(database)
    registry.load_config(config)
    queues = JmsQueue(root / "data" / "jms")
    endpoints = EndpointRouter(registry, root, queues)
    sequences = SequenceRunner(
        registry,
        database,
        MediatorFactory(MediatorDeps(registry, database, endpoints)),
    )
    qos = QosPipeline(
        database,
        jmx,
        endpoints,
        _section(config, "security"),
        _section(config, "throttle"),
        _section(config, "cache"),
        _section(config, "reliable"),
    )
    engine = MediationEngine(registry, database, jmx, qos, sequences)
    builder = MessageBuilder()
    formatter = MessageFormatter()
    http_cfg = _section(config, "http")
    fix_cfg = _section(config, "fix")
    poll_seconds = float(_section(config, "poll").get("interval_seconds", 2))
    http = HttpTransport(
        str(http_cfg.get("host", "127.0.0.1")),
        int(http_cfg.get("port", 8080)),
        builder,
        formatter,
        engine,
        jmx,
    )
    receivers = _receivers(root, registry, engine, builder, queues, fix_cfg, poll_seconds)
    tasks = TaskScheduler(registry, engine, builder)
    tasks.load()
    return SynapseApp(http, receivers, tasks, database), engine, builder


def build_and_run(root: Path) -> None:
    app, _engine, _builder = assemble(root)
    try:
        app.start()
    except KeyboardInterrupt:
        logger.info("stopped")


def _receivers(
    root: Path,
    registry: Registry,
    engine: MediationEngine,
    builder: MessageBuilder,
    queues: JmsQueue,
    fix_cfg: dict[str, Any],
    poll_seconds: float,
) -> list[Receiver]:
    receivers: list[Receiver] = []
    events = _events(registry)
    for source in events:
        if source.transport == "vfs":
            receivers.append(
                VfsTransport(
                    root / "data" / "vfs" / "in",
                    root / "data" / "vfs" / "processed",
                    builder,
                    _event_callback(engine, source.name),
                    poll_seconds,
                )
            )
        elif source.transport == "mail":
            receivers.append(
                MailTransport(
                    root / "data" / "mail" / "inbox",
                    root / "data" / "mail" / "processed",
                    builder,
                    _event_callback(engine, source.name),
                    poll_seconds,
                )
            )
        elif source.transport == "fix":
            receivers.append(
                FixTransport(
                    str(fix_cfg.get("host", "127.0.0.1")),
                    int(fix_cfg.get("port", 9876)),
                    root / "data" / "fix" / "in",
                    root / "data" / "fix" / "processed",
                    builder,
                    _event_callback(engine, source.name),
                    poll_seconds,
                )
            )
    jms_routes = [
        (source.queue or "inbox", source.name)
        for source in events
        if source.transport == "jms"
    ]
    if jms_routes:
        receivers.append(
            JmsTransport(
                queues,
                jms_routes,
                builder,
                engine.handle_event,
                poll_seconds,
            )
        )
    return receivers


def _event_callback(
    engine: MediationEngine,
    name: str,
) -> Callable[[MessageContext], MessageContext]:
    def _send(context: MessageContext) -> MessageContext:
        return engine.handle_event(name, context)

    return _send


def _events(registry: Registry) -> list[EventSource]:
    found: list[EventSource] = []
    for key in registry.list_keys("event:"):
        raw = registry.get(key)
        if raw is None:
            continue
        data = json.loads(raw)
        if isinstance(data, dict):
            found.append(EventSource.from_dict(data))
    return found


def _load_config(root: Path) -> dict[str, Any]:
    path = root / "config" / "synapse.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("synapse.json must contain an object")
    return data


def _section(config: dict[str, Any], name: str) -> dict[str, Any]:
    value = config.get(name, {})
    if not isinstance(value, dict):
        return {}
    return value


def _ensure_dirs(root: Path) -> None:
    for relative in (
        "data/vfs/in",
        "data/vfs/out",
        "data/vfs/processed",
        "data/mail/inbox",
        "data/mail/outbox",
        "data/mail/processed",
        "data/jms/inbox",
        "data/jms/orders",
        "data/fix/in",
        "data/fix/processed",
    ):
        (root / relative).mkdir(parents=True, exist_ok=True)
