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
from pathlib import Path

from tests.support.helpers import free_port

ROOT = Path(__file__).resolve().parents[2]


def write_config(tmp_path: Path, name: str, rank: int, port: int, seeds: list[str]) -> Path:
    path = tmp_path / f"{name}.toml"
    seed_list = ", ".join(f'"{s}"' for s in seeds)
    path.write_text(
        f'node_id = "{name}"\nrank = {rank}\nbind_host = "127.0.0.1"\n'
        f'advertise_host = "127.0.0.1"\ntcp_port = {port}\n'
        f'db_path = "{(tmp_path / name).as_posix()}.db"\n'
        f'log_dir = "{(tmp_path / "logs").as_posix()}"\nseeds = [{seed_list}]\n',
        encoding="utf-8",
    )
    return path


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
