"""Check total order with real processes and real TCP (R10 to R14, R18; blueprint PR 5).

    python scripts/order_check.py                       # 3 senders x 100 messages
    python scripts/order_check.py --kill node-a         # ... and kill -9 a backup halfway

What it does:
1. Start node-a, node-b and node-c as three separate OS processes on free ports,
   with the real time-outs. Each is started with ``--chat user-<name>``, so every
   line written to its terminal input is a chat message from that user.
2. Write ``--messages`` lines into each of the three at the same time (300 in all).
3. With ``--kill``, once the first halves are delivered, the other two keep
   sending and that node is killed with SIGKILL, like a crash. Its SQLite file
   is then opened to check it is intact and holds only messages that agree with
   the others (same number, same message). Then it is restarted, catches up on
   what it missed, and sends its second half.
4. Wait until every node has delivered all messages, then open the three SQLite
   files and compare: same numbers, same messages, same order, no gaps, no
   duplicates. The node processes are stopped and the temporary folder deleted.

The script prints one line per node and "ok" or "FAILED". Exit code 0 means ok.
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from failover_trial import NAMES, free_port, wait_for, write_config

ROOT = Path(__file__).resolve().parent.parent

Row = tuple[int, str]  # (seq, message content)


def read_db(path: Path) -> tuple[list[Row], int]:
    """(every stored message in number order, delivered_seq) from one node's SQLite file."""
    conn = sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True)
    try:
        rows = conn.execute("SELECT seq, content FROM messages ORDER BY seq").fetchall()
        state = conn.execute("SELECT delivered_seq FROM node_state").fetchone()
        return [(int(s), str(c)) for s, c in rows], int(state[0]) if state else 0
    finally:
        conn.close()


def delivered(path: Path) -> int:
    if not path.exists():
        return 0
    try:
        return read_db(path)[1]
    except sqlite3.Error:
        return 0  # the node is still creating the file


def start_node(name: str, config: Path) -> subprocess.Popen[bytes]:
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    return subprocess.Popen(
        [sys.executable, "-m", "dchat.node", "--config", str(config), "--chat", f"user-{name}"],
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def type_lines(proc: subprocess.Popen[bytes], name: str, numbers: range) -> None:
    assert proc.stdin is not None
    for n in numbers:
        proc.stdin.write(f"message {n} from {name}\n".encode())
    proc.stdin.flush()


def run_check(workdir: Path, cluster: str, messages: int, kill: str | None) -> list[str]:
    """Run once. Returns a list of problems (empty means everything is ok)."""
    ports = {name: free_port() for name in NAMES}
    configs = {
        name: write_config(workdir, name, rank, ports, cluster)
        for rank, name in enumerate(NAMES, start=1)
    }
    dbs = {name: workdir / f"{name}.db" for name in NAMES}
    total = messages * len(NAMES)
    problems: list[str] = []
    procs = {name: start_node(name, configs[name]) for name in NAMES}
    try:
        half = messages // 2
        for name, proc in procs.items():
            type_lines(proc, name, range(1, half + 1))
        rest = range(half + 1, messages + 1)
        if kill:
            # Wait until the first halves are delivered everywhere, so nothing typed on the
            # node we kill is still waiting in its memory. Then keep the others sending.
            first = half * len(NAMES)
            wait_for(lambda: delivered(dbs[kill]) >= first, 60, f"{kill} to deliver {first}")
            for name, proc in procs.items():
                if name != kill:
                    type_lines(proc, name, rest)
            time.sleep(0.05)  # let the new burst start arriving
            procs[kill].kill()  # SIGKILL in the middle of the traffic: no clean shutdown
            procs[kill].wait()
            rows, _ = read_db(dbs[kill])  # the file opens: SQLite survived the crash
            print(f"killed {kill} with SIGKILL; its database holds {len(rows)} messages")
            others = sorted(name for name in NAMES if name != kill)
            wait_for(lambda: all(delivered(dbs[n]) >= len(rows) for n in others), 60, "the others")
            reference = dict(read_db(dbs[others[0]])[0])
            if any(reference.get(seq) != content for seq, content in rows):
                problems.append(f"{kill}'s database disagrees with the others after the kill")
            procs[kill] = start_node(kill, configs[kill])
            type_lines(procs[kill], kill, rest)
        else:
            for name, proc in procs.items():
                type_lines(proc, name, rest)
        wait_for(lambda: all(delivered(p) >= total for p in dbs.values()), 120, "delivery")
    except RuntimeError as exc:
        problems.append(str(exc))
    finally:
        for proc in procs.values():
            if proc.poll() is None:
                proc.terminate()
        for proc in procs.values():
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()

    histories = {name: read_db(path)[0] for name, path in dbs.items()}
    first = histories[NAMES[0]]
    for name, rows in histories.items():
        numbers = f"{rows[0][0]}..{rows[-1][0]}" if rows else "none"
        print(f"{name}: {len(rows)} messages, numbers {numbers}")
        if rows != first:
            problems.append(f"{name} has a different history from {NAMES[0]}")
    if [seq for seq, _ in first] != list(range(1, total + 1)):
        problems.append(f"numbers are not exactly 1..{total}")
    contents = [content for _, content in first]
    if len(set(contents)) != len(contents):
        problems.append("a message is stored twice")
    expected = {f"message {n} from {name}" for name in NAMES for n in range(1, messages + 1)}
    if set(contents) != expected:
        problems.append(f"{len(expected - set(contents))} message(s) missing")
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description="Check total order with three real nodes.")
    parser.add_argument("--messages", type=int, default=100, help="messages per sender")
    parser.add_argument("--kill", choices=NAMES[:2], help="kill -9 this backup halfway")
    args = parser.parse_args()
    started = time.monotonic()
    with tempfile.TemporaryDirectory() as tmp:
        problems = run_check(Path(tmp), f"order-{os.getpid()}", args.messages, args.kill)
    seconds = time.monotonic() - started
    if problems:
        for problem in problems:
            print(f"FAILED: {problem}")
        return 1
    total = args.messages * len(NAMES)
    print(f"ok: all three nodes stored and delivered the same {total} messages in the same")
    print(f"order, numbers 1..{total}, no gaps, no duplicates ({seconds:.1f} s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
