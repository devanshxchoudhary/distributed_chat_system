"""Start, kill and cut off real node processes on this machine.

Shared by ``simulate_failure.py`` (one command per failure) and ``demo.py`` (the
same in a browser). Every node is its own OS process with its own SQLite file.
The class talks to a node only through its HTTP API and its log file.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any

from failover_trial import free_port, wait_for

ROOT = Path(__file__).resolve().parent.parent


class LocalCluster:
    def __init__(self, workdir: Path, names: list[str]) -> None:
        self.workdir = workdir
        self.names = names
        self.tcp = {n: free_port() for n in names}
        self.api = {n: free_port() for n in names}
        self.procs: dict[str, subprocess.Popen[bytes]] = {}
        self.sides: list[list[str]] = []  # the simulated network split; empty = no split
        self.cluster = f"local-{os.getpid()}-{self.tcp[names[0]]}"
        workdir.mkdir(parents=True, exist_ok=True)

    # -- processes ------------------------------------------------------------------------------
    def start(self, name: str) -> None:
        env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
        with open(self.workdir / f"{name}.out", "ab") as out:
            self.procs[name] = subprocess.Popen(
                [sys.executable, "-m", "dchat.node", "--allow-fault-commands"]
                + ["--config", str(self._write_config(name))],
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=out,
            )

    def start_all(self) -> None:
        for name in self.names:
            self.start(name)

    def _write_config(self, name: str) -> Path:
        seeds = ", ".join(f'"127.0.0.1:{p}"' for n, p in self.tcp.items() if n != name)
        path = self.workdir / f"{name}.toml"
        path.write_text(
            f'cluster = "{self.cluster}"\nnode_id = "{name}"\nrank = {self.names.index(name) + 1}\n'
            f'bind_host = "127.0.0.1"\nadvertise_host = "127.0.0.1"\n'
            f"tcp_port = {self.tcp[name]}\napi_port = {self.api[name]}\nudp_discovery = false\n"
            f'db_path = "{(self.workdir / name).as_posix()}.db"\n'
            f'log_dir = "{(self.workdir / "logs").as_posix()}"\nseeds = [{seeds}]\n',
            encoding="utf-8",
        )
        return path

    def running(self, name: str) -> bool:
        return name in self.procs and self.procs[name].poll() is None

    def kill(self, name: str) -> None:
        """kill -9: the process gets no chance to save or say anything."""
        self.procs[name].kill()
        self.procs[name].wait()

    def stop_all(self) -> None:
        for proc in self.procs.values():
            if proc.poll() is None:
                proc.terminate()
        for proc in self.procs.values():
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()

    # -- one node's HTTP API ----------------------------------------------------------------------
    def call(self, name: str, path: str, body: dict[str, Any] | None = None) -> Any:
        """GET (or POST ``body``). Returns None if the node does not answer."""
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.api[name]}{path}",
            data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
        )
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # never by proxy
        try:
            with opener.open(request, timeout=1.0) as answer:
                return json.load(answer)
        except (urllib.error.URLError, OSError, ValueError):
            return None

    def status(self, name: str) -> dict[str, Any]:
        """The node's status, or {} if it is not running (or not ready yet)."""
        return (self.call(name, "/api/status") or {}) if self.running(name) else {}

    def say(self, name: str, content: str, username: str | None = None) -> bool:
        body = {"username": username or f"user-{name}", "content": content}
        return self.call(name, "/api/messages", body) is not None

    def history(self, name: str) -> list[tuple[int, str]]:
        """Everything this node has delivered: (number, text)."""
        found: list[tuple[int, str]] = []
        while True:
            after = found[-1][0] if found else 0
            page = self.call(name, f"/api/messages?after={after}&limit=500") or []
            if not page:
                return found
            found += [(m["seq"], m["content"]) for m in page]

    # -- the network ------------------------------------------------------------------------------
    def split(self, *sides: list[str]) -> None:
        """Nodes on different sides can no longer reach each other. No sides = healed."""
        self.sides = [list(side) for side in sides]
        for name in self.names:
            self.apply_split(name)

    def apply_split(self, name: str) -> None:
        mine = next((s for s in self.sides if name in s), self.names)
        if self.running(name):
            self.call(name, "/api/cut", {"nodes": [n for n in self.names if n not in mine]})

    # -- waiting ----------------------------------------------------------------------------------
    def leader(self, among: list[str] | None = None) -> str | None:
        """The leader these nodes agree on, once it has a majority and numbers messages."""
        states = [self.status(n) for n in among or self.names]
        leaders = {s.get("leader") for s in states}
        if len(leaders) != 1 or not all(s.get("role") in ("leader", "backup") for s in states):
            return None
        return leaders.pop() if all(s["majority"] for s in states) else None

    def wait(self, check: Callable[[], bool], what: str, limit: float = 30.0) -> float:
        started = time.monotonic()
        wait_for(check, limit, what)
        return time.monotonic() - started
