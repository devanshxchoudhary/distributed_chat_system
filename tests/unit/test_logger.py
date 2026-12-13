"""R22: readable console lines and JSON log files; the in-memory event list."""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pytest

from dchat.monitoring.events import EventLog
from dchat.monitoring.logger import NodeLogger, configure_logging


def test_console_line_shows_node_role_and_epoch(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = configure_logging("node-b", tmp_path)
    log = NodeLogger("node-b", lambda: ("backup", 3))
    log.info("ELECTION from %s", "node-a", extra={"event": "election"})
    for handler in logging.getLogger("dchat").handlers:
        handler.flush()

    line = capsys.readouterr().err.strip()
    assert line.endswith("INFO  [node-b backup epoch 3] ELECTION from node-a")

    assert path is not None
    record = json.loads(path.read_text(encoding="utf-8").strip())
    assert record["node"] == "node-b"
    assert record["role"] == "backup"
    assert record["epoch"] == 3
    assert record["event"] == "election"
    assert record["msg"] == "ELECTION from node-a"


def test_event_log_is_bounded_and_numbered() -> None:
    events = EventLog(max_events=3)
    for i in range(5):
        events.add("tick", i=i)
    assert len(events) == 3
    assert [e.number for e in events.after(0)] == [3, 4, 5]
    assert [e.detail["i"] for e in events.after(4)] == [4]


def test_network_lines_still_name_the_node(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    configure_logging("node-c", tmp_path)
    logging.getLogger("dchat.net").info("dialling 127.0.0.1:9001")
    assert capsys.readouterr().err.strip().endswith("INFO  [node-c net] dialling 127.0.0.1:9001")
