"""R1: three independent node processes, each with its own ports, find each other by HELLO.

This is the phase 1 acceptance test from the blueprint: "3 node processes
exchange HELLO". It starts real OS processes and reads their JSON log files.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import pytest

from tests.support.helpers import broadcast_works, free_port, free_udp_port

ROOT = Path(__file__).resolve().parents[2]


def write_config(
    tmp_path: Path,
    name: str,
    rank: int,
    port: int,
    seeds: list[str],
    *,
    udp_port: int | None = None,
    cluster: str = "distributed-chat",
) -> Path:
    """Write a TOML file for one test node. UDP discovery is off unless a port is given."""
    path = tmp_path / f"{name}.toml"
    seed_list = ", ".join(f'"{s}"' for s in seeds)
    udp = f"udp_port = {udp_port}\n" if udp_port else "udp_discovery = false\n"
    path.write_text(
        f'cluster = "{cluster}"\n'
        f'node_id = "{name}"\nrank = {rank}\nbind_host = "127.0.0.1"\n'
        f'advertise_host = "127.0.0.1"\ntcp_port = {port}\n{udp}'
        f'db_path = "{(tmp_path / name).as_posix()}.db"\n'
        f'log_dir = "{(tmp_path / "logs").as_posix()}"\nseeds = [{seed_list}]\n',
        encoding="utf-8",
    )
    return path


def log_records(log_file: Path) -> list[dict[str, Any]]:
    if not log_file.exists():
        return []
    return [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines()]


def accepted_hellos(log_file: Path) -> set[str]:
    if not log_file.exists():
        return set()
    peers = set()
    for line in log_file.read_text(encoding="utf-8").splitlines():
        record = json.loads(line)
        if record["event"] == "hello_accepted":
            peers.add(record["msg"].split()[3])  # "HELLO accepted from node-b (...)"
    return peers


def test_three_processes_exchange_hello(tmp_path: Path) -> None:
    names = ["node-a", "node-b", "node-c"]
    ports = {n: free_port() for n in names}
    procs: dict[str, subprocess.Popen[bytes]] = {}
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    try:
        for rank, name in enumerate(names, start=1):
            # Each node only knows the nodes started before it; HELLO fills in the rest.
            seeds = [f"127.0.0.1:{ports[n]}" for n in names[: rank - 1]]
            config = write_config(tmp_path, name, rank, ports[name], seeds)
            procs[name] = subprocess.Popen(
                [sys.executable, "-m", "dchat.node", "--config", str(config)],
                env=env,
                stderr=subprocess.PIPE,
            )

        logs = tmp_path / "logs"
        deadline = time.monotonic() + 15
        want = {n: set(names) - {n} for n in names}
        got: dict[str, set[str]] = {}
        while time.monotonic() < deadline:
            got = {n: accepted_hellos(logs / f"{n}.jsonl") for n in names}
            if got == want:
                break
            time.sleep(0.1)
        assert got == want
        assert all(p.poll() is None for p in procs.values()), "a node exited early"
    finally:
        for p in procs.values():
            p.send_signal(signal.SIGINT)
        for name, p in procs.items():
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
                raise AssertionError(f"{name} did not shut down cleanly") from None

    for name, p in procs.items():
        assert p.returncode == 0, f"{name} exited with {p.returncode}"
        assert '"event": "node_stopped"' in (logs / f"{name}.jsonl").read_text(encoding="utf-8")


def last_view(log_file: Path) -> int | None:
    """The number of the last group view this node logged ("group view 5 (leader ...")."""
    views = [r["msg"] for r in log_records(log_file) if r["event"] == "view_installed"]
    return int(views[-1].split()[2]) if views else None


def test_node_d_started_last_finds_the_cluster_by_udp_broadcast(tmp_path: Path) -> None:
    """Phase 2 acceptance, with real processes: D has no seeds and finds A, B, C by broadcast."""
    udp_port = free_udp_port()
    if not broadcast_works(udp_port):
        pytest.skip("UDP broadcast does not reach this machine itself")
    cluster = f"test-{uuid.uuid4().hex[:8]}"
    names = ["node-a", "node-b", "node-c", "node-d"]
    ports = {n: free_port() for n in names}
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    procs: dict[str, subprocess.Popen[bytes]] = {}
    logs = tmp_path / "logs"
    try:
        for rank, name in enumerate(names, start=1):
            seeds = [f"127.0.0.1:{ports[n]}" for n in names[: rank - 1] if name != "node-d"]
            config = write_config(
                tmp_path, name, rank, ports[name], seeds, udp_port=udp_port, cluster=cluster
            )
            procs[name] = subprocess.Popen(
                [sys.executable, "-m", "dchat.node", "--config", str(config)], env=env
            )
            if name == "node-c":
                time.sleep(4)  # let A, B and C settle first, so D really is the late one

        deadline = time.monotonic() + 20
        views: dict[str, int | None] = {}
        while time.monotonic() < deadline:
            views = {n: last_view(logs / f"{n}.jsonl") for n in names}
            if None not in views.values() and len(set(views.values())) == 1:
                break
            time.sleep(0.2)
        assert None not in views.values() and len(set(views.values())) == 1, views
        finished = [
            r["msg"]
            for r in log_records(logs / "node-d.jsonl")
            if r["event"] == "discovery_finished"
        ]
        assert finished and "through UDP broadcast" in finished[0]
    finally:
        for p in procs.values():
            p.send_signal(signal.SIGINT)
        for p in procs.values():
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
