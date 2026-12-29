"""One command per failure scenario, with real processes and real TCP (R15 to R17, R23).

    python scripts/simulate_failure.py leader-crash    # kill -9 the leader in a burst of messages
    python scripts/simulate_failure.py backup-crash    # kill -9 a backup; it fetches what it missed
    python scripts/simulate_failure.py partition       # split 2 + 1; the single one is silent
    python scripts/simulate_failure.py all-crash       # kill -9 everybody; the history survives

Each scenario starts node-a, node-b and node-c in a temporary folder, causes the
failure, tells what happens, and checks the result. The last line is ``ok`` or
``FAILED``; exit code 0 means ok. Add ``--keep DIR`` to keep the logs and databases.
"""

from __future__ import annotations

import argparse
import sys
import tempfile
import time
from pathlib import Path

from local_cluster import LocalCluster

A, B, C = NAMES = ["node-a", "node-b", "node-c"]
BURST = 100  # messages per sender


class Failed(Exception):
    pass


def tell(text: str) -> None:
    print(f"  {text}", flush=True)


def check(ok: bool, text: str) -> None:
    if not ok:
        raise Failed(text)
    tell(f"checked: {text}")


def texts(net: LocalCluster, name: str) -> list[str]:
    return [text for _, text in net.history(name)]


def same_history_everywhere(net: LocalCluster, expected: set[str]) -> None:
    """All nodes: the same messages under the same numbers 1..N, all expected ones, none twice."""

    def equal() -> bool:
        done = {net.status(n).get("delivered_seq") for n in NAMES}
        return len(done) == 1 and None not in done and expected <= set(texts(net, A))

    net.wait(equal, "all nodes to have the same history")
    histories = [net.history(n) for n in NAMES]
    check(histories[0] == histories[1] == histories[2], "all three nodes have the same history")
    numbers, contents = zip(*histories[0], strict=True)
    check(list(numbers) == list(range(1, len(numbers) + 1)), f"numbers 1..{len(numbers)}, no gap")
    check(len(set(contents)) == len(contents), "no message is there twice")
    check(expected <= set(contents), f"all {len(expected)} expected messages are there")


def leader_crash(net: LocalCluster) -> None:
    sent = {f"message {i} from {n}" for i in range(BURST) for n in (A, B)}
    for i in range(BURST):
        for name in (A, B):
            net.say(name, f"message {i} from {name}")
        if i == BURST // 2:
            net.kill(C)
            killed_at = time.monotonic()
            seen = {n: net.history(n) for n in (A, B)}
            tell(f"killed the leader {C} in the middle of the burst (kill -9)")
            tell(f"already delivered: {len(seen[A])} on {A}, {len(seen[B])} on {B}")
    net.wait(lambda: net.leader([A, B]) == B, f"{B} to lead")
    status = net.status(B)
    seconds = time.monotonic() - killed_at
    tell(f"{B} leads in epoch {status['epoch']} after {seconds:.1f} s, state collected")
    net.wait(lambda: sent <= set(texts(net, A)), "every message to arrive")
    for name in (A, B):
        now = dict(net.history(name))
        check(
            all(now.get(seq) == text for seq, text in seen[A] + seen[B]),
            f"every message delivered before the crash has the same number on {name}",
        )
    net.start(C)
    tell(f"restarted {C}")
    net.wait(lambda: net.leader() == C, f"{C} to catch up and take over again")
    tell(f"{C} caught up and leads again in epoch {net.status(C)['epoch']}")
    same_history_everywhere(net, sent)


def backup_crash(net: LocalCluster) -> None:
    net.say(A, "before")
    net.wait(lambda: texts(net, A) == ["before"], "the first message")
    net.kill(A)
    tell(f"killed the backup {A} (kill -9)")
    missed = {f"missed {i}" for i in range(4 * BURST)}
    for text in sorted(missed):
        net.say(B, text)
    net.wait(lambda: missed <= set(texts(net, B)), "the others to go on without it")
    tell(f"{B} and {C} are still a majority: they delivered {len(missed)} more messages")
    net.start(A)
    net.wait(lambda: net.leader() == C, f"{A} to come back")
    log = (net.workdir / "logs" / f"{A}.jsonl").read_text(encoding="utf-8")
    check('"event": "sync_request"' in log, f"{A} asked for what it missed with SYNC_REQUEST")
    same_history_everywhere(net, {"before"} | missed)


def partition(net: LocalCluster) -> None:
    net.say(A, "before")
    net.wait(lambda: all(texts(net, n) == ["before"] for n in NAMES), "the first message")
    net.split([C], [A, B])
    tell(f"network split: {C} (the leader) alone, {A} and {B} together")
    net.wait(lambda: net.leader([A, B]) == B, f"{B} to lead the big side")
    net.wait(lambda: net.status(C).get("majority") is False, f"{C} to notice")
    tell(f"big side: {B} leads in epoch {net.status(B)['epoch']} with a majority (2 of 3)")
    tell(f"small side: {C} still thinks it leads, but says NO MAJORITY (1 of 3)")
    net.say(C, "from the small side")
    during = [f"big side {i}" for i in range(10)]
    for text in during:
        net.say(A, text)
        net.wait(lambda text=text: text in texts(net, B), "the big side to deliver")  # type: ignore[misc]
    time.sleep(2)
    check(texts(net, A) == texts(net, B) == ["before", *during], "the big side goes on chatting")
    check(texts(net, C) == ["before"], "the single node delivered nothing")
    check(net.status(C)["waiting_messages"] == 1, "its message waits, it is not lost")
    net.split()
    tell("network healed")
    net.wait(lambda: net.leader() == C, "one leader again")
    same_history_everywhere(net, {"before", "from the small side", *during})


def all_crash(net: LocalCluster) -> None:
    sent = {f"message {i} from {n}" for i in range(20) for n in NAMES}
    for text in sorted(sent):
        net.say(text.split()[-1], text)
    net.wait(lambda: all(sent <= set(texts(net, n)) for n in NAMES), "every message")
    before = net.history(A)
    for name in NAMES:
        net.kill(name)
    tell("killed all three nodes (kill -9)")
    net.start(C)
    net.wait(lambda: net.status(C).get("role") == "leader", f"{C} to win its election")
    net.say(C, "alone")
    time.sleep(3)
    check(texts(net, C) == [t for _, t in before], f"{C} alone remembers it is only 1 of 3")
    net.start(A)
    net.start(B)
    net.wait(lambda: net.leader() == C, "the group to be back")
    check(net.history(A)[: len(before)] == before, "the old history is unchanged")
    same_history_everywhere(net, sent | {"alone"})


SCENARIOS = {
    "leader-crash": leader_crash,
    "backup-crash": backup_crash,
    "partition": partition,
    "all-crash": all_crash,
}


def run(scenario: str, workdir: Path) -> bool:
    started = time.monotonic()
    net = LocalCluster(workdir, NAMES)
    print(f"{scenario}:")
    try:
        net.start_all()
        net.wait(lambda: net.leader() == C, f"{C} to lead")
        tell(f"three nodes are running, {C} leads in epoch {net.status(C)['epoch']}")
        SCENARIOS[scenario](net)
    except (Failed, RuntimeError) as exc:
        print(f"FAILED: {exc}")
        for name in NAMES:
            print(f"  {name}: {net.status(name) or 'not running'}")
        return False
    finally:
        net.stop_all()
    print(f"ok: {scenario} ({time.monotonic() - started:.1f} s)")
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description="Cause one failure and check the recovery.")
    parser.add_argument("scenario", choices=SCENARIOS)
    parser.add_argument("--keep", type=Path, metavar="DIR", help="keep logs and databases here")
    args = parser.parse_args()
    if args.keep:
        return 0 if run(args.scenario, args.keep) else 1
    with tempfile.TemporaryDirectory() as tmp:
        return 0 if run(args.scenario, Path(tmp)) else 1


if __name__ == "__main__":
    sys.exit(main())
