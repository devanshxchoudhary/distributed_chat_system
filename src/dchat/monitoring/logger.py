"""Readable console lines and JSON log files (requirement R22).

Every console line shows the node, its role and its epoch, for example:

    12:01:07 INFO  [node-b backup epoch 3] ELECTION from node-a

The same records go to ``<log_dir>/<node_id>.jsonl``, one JSON object per line,
so a test or the team can search them after a run.
"""

from __future__ import annotations

import json
import logging
import sys
from collections.abc import Callable, MutableMapping
from pathlib import Path
from typing import Any

StateFn = Callable[[], tuple[str, int]]  # returns (role, epoch)
EventFn = Callable[..., object]  # EventLog.add

# One line per chat message would push everything else out of the short event list.
NOT_FOR_THE_DASHBOARD = {"sequenced", "delivered", "duplicate_ignored"}


class NodeLogger(logging.LoggerAdapter[logging.Logger]):
    """Adds node id, role and epoch to every record.

    A line with an ``event`` name also goes to ``on_event`` (the node's EventLog), at any
    log level. So the dashboard tells the same story as the console, in the same words.
    """

    def __init__(self, node_id: str, state_fn: StateFn, on_event: EventFn | None = None) -> None:
        super().__init__(logging.getLogger(f"dchat.{node_id}"), {})
        self.node_id = node_id
        self._state_fn = state_fn
        self._on_event = on_event

    def log(self, level: int, msg: object, *args: object, **kwargs: Any) -> None:
        extra = kwargs.get("extra") or {}
        event = extra.get("event")
        if self._on_event is not None and event and event not in NOT_FOR_THE_DASHBOARD:
            role, epoch = self._state_fn()
            self._on_event(
                event,
                text=str(msg) % args if args else str(msg),
                level=logging.getLevelName(level),
                role=role,
                epoch=epoch,
                peer=extra.get("peer"),
            )
        super().log(level, msg, *args, **kwargs)

    def process(
        self, msg: Any, kwargs: MutableMapping[str, Any]
    ) -> tuple[Any, MutableMapping[str, Any]]:
        role, epoch = self._state_fn()
        extra = dict(kwargs.get("extra") or {})
        extra.update(node=self.node_id, role=role, epoch=epoch)
        kwargs["extra"] = extra
        return msg, kwargs


class ConsoleFormatter(logging.Formatter):
    """Lines from network code carry no role or epoch; they still show the node name."""

    def __init__(self, node_id: str = "") -> None:
        super().__init__(datefmt="%H:%M:%S")
        self.node_id = node_id

    def format(self, record: logging.LogRecord) -> str:
        time_text = self.formatTime(record, self.datefmt)
        node = getattr(record, "node", None)
        role = getattr(record, "role", "?")
        epoch = getattr(record, "epoch", "?")
        if node:
            prefix = f"[{node} {role} epoch {epoch}] "
        else:
            prefix = (
                f"[{self.node_id} {record.name.removeprefix('dchat.')}] " if self.node_id else ""
            )
        return f"{time_text} {record.levelname:<5} {prefix}{record.getMessage()}"


class JsonFormatter(logging.Formatter):
    def __init__(self, node_id: str = "") -> None:
        super().__init__()
        self.node_id = node_id

    def format(self, record: logging.LogRecord) -> str:
        data: dict[str, Any] = {
            "ts": record.created,
            "level": record.levelname,
            "node": getattr(record, "node", self.node_id),
            "role": getattr(record, "role", None),
            "epoch": getattr(record, "epoch", None),
            "event": getattr(record, "event", None),
            "peer": getattr(record, "peer", None),
            "msg": record.getMessage(),
        }
        return json.dumps(data, ensure_ascii=False)


def configure_logging(node_id: str, log_dir: str | Path | None, level: str = "INFO") -> Path | None:
    """Send logs to the console and, if ``log_dir`` is given, to a JSON lines file."""
    root = logging.getLogger("dchat")
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    root.propagate = False
    for handler in list(root.handlers):
        root.removeHandler(handler)
        handler.close()
    console = logging.StreamHandler(sys.stderr)
    console.setFormatter(ConsoleFormatter(node_id))
    root.addHandler(console)
    if log_dir is None:
        return None
    path = Path(log_dir) / f"{node_id}.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    file_handler = logging.FileHandler(path, encoding="utf-8")
    file_handler.setFormatter(JsonFormatter(node_id))
    root.addHandler(file_handler)
    return path
