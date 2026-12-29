"""Safety and recovery under random crashes, network splits and message loss (R15 to R17).

Each run plays 40 (fake) seconds in which nodes are killed and restarted, the
network splits and heals, messages are lost and users keep typing. Then
everything is repaired and the group must recover by itself.

What must hold, whatever happened:

* no two nodes ever deliver different messages under the same number (checked
  at every single delivery, see ``FakeCluster.truth``);
* no delivered message is ever lost, also when all nodes were down;
* every node ends with the same history, each number delivered once and in order;
* every message whose sender node did not crash before it was delivered is
  there, exactly once.

``DCHAT_RANDOM_RUNS=500`` runs more seeds.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from tests.support.fake_cluster import FakeCluster

RUNS = int(os.environ.get("DCHAT_RANDOM_RUNS", "20"))


@pytest.mark.parametrize("seed", range(1, RUNS + 1))
def test_random_crashes_and_splits_never_lose_or_change_a_message(
    tmp_path: Path, seed: int
) -> None:
    size = 3 if seed % 3 else 5
    names = [f"node-{c}" for c in "abcde"[:size]]
    net = FakeCluster(names, tmp_path, seed=seed, drop=0.05, slow=0.1)
    rng = net.rng
    net.run_until(lambda: net.leader() == names[-1])  # one group has formed

    waiting: dict[str, set[str]] = {n: set() for n in names}  # typed on a node, not yet safe
    crashes = splits = typed = 0
    for _ in range(80):  # 80 x 0.5 s
        action = rng.random()
        if action < 0.12 and net.nodes:
            name = rng.choice(sorted(net.nodes))
            waiting[name].clear()  # what was only in its memory may be lost
            net.crash(name)
            crashes += 1
        elif action < 0.30 and len(net.nodes) < size:
            cut = {n: node.conns.cut for n, node in net.nodes.items()}
            name = rng.choice([n for n in names if n not in net.nodes])
            net.start(name).conns.cut = {n for n in cut if name in cut[n]}
        elif action < 0.40:
            side = rng.sample(names, rng.randint(1, size - 1))
            net.split(side, [n for n in names if n not in side])
            splits += 1
        elif action < 0.50:
            net.heal()
        for name in sorted(net.nodes):
            if rng.random() < 0.5:
                typed += 1
                text = f"{typed} from {name}"
                waiting[name].add(text)
                net.say(name, text)
        net.run(0.5)
    assert crashes and splits and typed  # the run really was a rough one

    delivered_before_repair = dict(net.truth)
    for name in names:
        if name not in net.nodes:
            net.start(name)
    net.heal()
    net.drop = net.slow = 0
    net.run_until(
        lambda: (
            net.leader() == names[-1]
            and not any(len(node.replicator.outbox) for node in net.nodes.values())
            and len({node.replicator.delivered_seq for node in net.nodes.values()}) == 1
        ),
        limit=60,
    )

    history = net.texts(names[0])
    assert all(net.texts(n) == history for n in names)
    assert len(history) == len(set(history))  # nothing twice
    assert set().union(*waiting.values()) <= set(history)  # nothing lost
    ids = {e.seq: e.message.message_id for e in net.nodes[names[0]].db.entries()}
    assert delivered_before_repair.items() <= ids.items()
    for name in names:
        assert net.seen_by[name] == list(range(1, len(history) + 1))  # in order, once
        assert net.nodes[name].replicator.conflicts == 0
