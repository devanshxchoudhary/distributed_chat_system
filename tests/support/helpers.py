"""Small helpers shared by the tests."""

from __future__ import annotations

import asyncio
import random
import socket
import time
from collections.abc import Callable
from pathlib import Path

from dchat.node.config import NodeConfig, Timeouts


def node_config(
    name: str,
    rank: int,
    tmp_path: Path,
    seeds: tuple[str, ...] = (),
    port: int = 0,
    *,
    udp_port: int | None = None,
    cluster: str = "distributed-chat",
) -> NodeConfig:
    """A config for a test node on 127.0.0.1. Port 0 means "any free port".

    UDP discovery is off unless the test passes its own ``udp_port``, so tests
    never hear each other's broadcasts. Time-outs are shorter than in the real
    config files, so the tests run fast.
    """
    return NodeConfig(
        cluster=cluster,
        node_id=name,
        rank=rank,
        bind_host="127.0.0.1",
        advertise_host="127.0.0.1",
        tcp_port=port,
        db_path=str(tmp_path / f"{name}.db"),
        log_dir=str(tmp_path / "logs"),
        seeds=seeds,
        udp_discovery=udp_port is not None,
        udp_port=udp_port or 9100,
        timeouts=Timeouts(
            connect_ms=500,
            backoff_start_ms=20,
            backoff_max_ms=200,
            discover_ms=600,
            heartbeat_ms=100,
            delayed_ms=300,
            leader_timeout_ms=600,
            election_answer_ms=300,
            coordinator_wait_ms=900,
            retransmit_ms=300,
        ),
    )


async def wait_until(condition: Callable[[], bool], limit: float = 5.0) -> None:
    """Poll ``condition`` until it is true, or fail the test after ``limit`` seconds."""
    deadline = time.monotonic() + limit
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.02)


_given: set[int] = set()  # never hand out the same port twice in one run


def free_port() -> int:
    """A free TCP port below the range that systems use for outgoing connections.

    A port from that range could be taken by any connection before the node binds it.
    """
    while True:
        port = random.randrange(20_000, 32_000)
        if port in _given:
            continue
        with socket.socket() as sock:
            try:
                sock.bind(("127.0.0.1", port))
            except OSError:
                continue
        _given.add(port)
        return port


def free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("", 0))
        return int(sock.getsockname()[1])


def broadcast_works(port: int) -> bool:
    """Can this machine send a UDP broadcast to itself? (Not on every laptop or container.)"""
    with (
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as rx,
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as tx,
    ):
        rx.bind(("", port))
        rx.settimeout(1.0)
        tx.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        try:
            tx.sendto(b"probe", ("255.255.255.255", port))
            return rx.recv(16) == b"probe"
        except OSError:
            return False
