"""Measure leader failover with real processes (R7 acceptance, blueprint PR 4).

Acceptance: "killing the leader gives a new Bully leader within 5 s in 20 of 20 runs".

    python scripts/failover_trial.py --runs 20

One run:
1. Start node-a, node-b and node-c as three separate OS processes on free ports,
   with the real time-outs (HEARTBEAT every 500 ms, leader suspected after 2 s,
   ANSWER wait 1 s). UDP is off; every node gets the others as TCP seeds.
2. Wait until all three follow node-c (the highest rank) in the same epoch.
3. Kill node-c with SIGKILL, like a crash: no goodbye message, the socket just dies.
4. Read the JSON log files until node-a and node-b follow the same new leader in a
   newer epoch, and report the time from the kill to the moment the last of them
   knew (each log line has a timestamp). Then check for 1 s that the leader does
   not change again. A run passes if the new leader is node-b (the highest rank
   still alive) and the time is at most 5 s.

Expected time: about 2 s (leader suspected) + 1 s (nobody higher answers) = 3 s.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
NAMES = ["node-a", "node-b", "node-c"]
LIMIT_S = 5.0


@dataclass(frozen=True)
class Trial:
    old_leader: str
    old_epoch: int
    new_leader: str
    new_epoch: int
    seconds: float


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


def write_config(workdir: Path, name: str, rank: int, ports: dict[str, int], cluster: str) -> Path:
    seeds = ", ".join(f'"127.0.0.1:{p}"' for n, p in ports.items() if n != name)
    path = workdir / f"{name}.toml"
    path.write_text(
        f'cluster = "{cluster}"\nnode_id = "{name}"\nrank = {rank}\n'
        f'bind_host = "127.0.0.1"\nadvertise_host = "127.0.0.1"\ntcp_port = {ports[name]}\n'
        f'udp_discovery = false\ndb_path = "{(workdir / name).as_posix()}.db"\n'
        f'log_dir = "{(workdir / "logs").as_posix()}"\nseeds = [{seeds}]\n',
        encoding="utf-8",
    )
    return path


def leader_from_log(log_file: Path) -> tuple[str | None, int, float]:
    """Who this node follows according to its log: (leader, epoch, time it learned that)."""
    leader, epoch, ts = None, 0, 0.0
    if not log_file.exists():
        return leader, epoch, ts
    for line in log_file.read_text(encoding="utf-8").splitlines():
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            continue  # a line that is still being written
        if record.get("event") == "election_won":
            leader, epoch, ts = record["node"], record["epoch"], record["ts"]
        elif record.get("event") == "leader_changed":
            leader, epoch, ts = record["peer"], record["epoch"], record["ts"]
    return leader, epoch, ts


def wait_for(check: Callable[[], bool], limit: float, what: str) -> None:
    deadline = time.monotonic() + limit
    while not check():
        if time.monotonic() > deadline:
            raise RuntimeError(f"timed out waiting for {what}")
        time.sleep(0.05)


def run_trial(workdir: Path, cluster: str) -> Trial:
    ports = {name: free_port() for name in NAMES}
    logs = workdir / "logs"
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    procs: dict[str, subprocess.Popen[bytes]] = {}
    try:
        for rank, name in enumerate(NAMES, start=1):
            config = write_config(workdir, name, rank, ports, cluster)
            procs[name] = subprocess.Popen(
                [sys.executable, "-m", "dchat.node", "--config", str(config)],
                env=env,
                stderr=subprocess.DEVNULL,
            )

        def views() -> dict[str, tuple[str | None, int, float]]:
            return {n: leader_from_log(logs / f"{n}.jsonl") for n in procs}

        def settled_on_c() -> bool:
            v = views()
            return len({(lead, ep) for lead, ep, _ in v.values()}) == 1 and all(
                lead == "node-c" for lead, _, _ in v.values()
            )

        wait_for(settled_on_c, 30, "node-c to lead all three nodes")
        old_epoch = views()["node-c"][1]

        killed_at = time.time()
        procs["node-c"].kill()  # SIGKILL: a crash, not a clean stop
        procs["node-c"].wait()
        survivors = ["node-a", "node-b"]

        def new_leader_agreed() -> bool:
            v = views()
            pairs = {(v[n][0], v[n][1]) for n in survivors}
            return len(pairs) == 1 and v["node-a"][1] > old_epoch

        wait_for(new_leader_agreed, 15, "a new leader after the kill")
        v = views()
        new_leader, new_epoch, _ = v["node-a"]
        knew_at = max(v[n][2] for n in survivors)
        time.sleep(1.0)  # the first agreed leader must stay: no second change right after
        if views() != v:
            raise RuntimeError(f"leader changed again after agreeing: {v} -> {views()}")
        return Trial("node-c", old_epoch, str(new_leader), new_epoch, knew_at - killed_at)
    finally:
        for proc in procs.values():
            if proc.poll() is None:
                proc.terminate()
        for proc in procs.values():
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()


def good(trial: Trial) -> bool:
    """Bully must pick the highest rank still alive (node-b), within the time limit."""
    return trial.new_leader == "node-b" and trial.seconds <= LIMIT_S


def main() -> int:
    parser = argparse.ArgumentParser(description="Kill the leader N times and time the failover.")
    parser.add_argument("--runs", type=int, default=20)
    args = parser.parse_args()
    results: list[Trial] = []
    print(f"{'run':>3}  {'killed':<7} {'new leader':<10} {'epoch':<8} seconds")
    for run in range(1, args.runs + 1):
        with tempfile.TemporaryDirectory() as tmp:
            trial = run_trial(Path(tmp), f"failover-{os.getpid()}-{run}")
        results.append(trial)
        ok = "ok" if good(trial) else "FAILED"
        print(
            f"{run:>3}  {trial.old_leader:<7} {trial.new_leader:<10} "
            f"{trial.old_epoch}->{trial.new_epoch:<5} {trial.seconds:5.2f}  {ok}"
        )
    times = [t.seconds for t in results]
    passed = sum(1 for t in results if good(t))
    print(
        f"\n{passed} of {len(times)} runs had node-b as new leader within {LIMIT_S:.0f} s "
        f"(min {min(times):.2f} s, mean {sum(times) / len(times):.2f} s, max {max(times):.2f} s)"
    )
    return 0 if passed == len(times) else 1


if __name__ == "__main__":
    sys.exit(main())
