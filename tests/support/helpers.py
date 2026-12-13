"""Small helpers shared by the tests."""

from __future__ import annotations

import asyncio
import socket
import time
from collections.abc import Callable
from pathlib import Path

from dchat.node.config import NodeConfig, Timeouts


def node_config(
    name: str, rank: int, tmp_path: Path, seeds: tuple[str, ...] = (), port: int = 0
) -> NodeConfig:
    """A config for a test node on 127.0.0.1. Port 0 means "any free port"."""
    return NodeConfig(
        node_id=name,
        rank=rank,
        bind_host="127.0.0.1",
        advertise_host="127.0.0.1",
        tcp_port=port,
        db_path=str(tmp_path / f"{name}.db"),
        log_dir=str(tmp_path / "logs"),
        seeds=seeds,
        timeouts=Timeouts(connect_ms=500, backoff_start_ms=20, backoff_max_ms=200),
    )


async def wait_until(condition: Callable[[], bool], limit: float = 5.0) -> None:
    """Poll ``condition`` until it is true, or fail the test after ``limit`` seconds."""
    deadline = time.monotonic() + limit
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.02)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
