"""R17 over real TCP: the small side of a network split delivers nothing (blueprint D6).

Three nodes with real sockets. The split is simulated inside the nodes: they throw
away everything to and from the other side (``Connections.cut``), while the TCP
connections stay open, like with a pulled network cable.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from dchat.node.node_manager import NodeManager
from tests.support.cluster import NAMES, same_view, start_abc
from tests.support.helpers import wait_until


def split(nodes: dict[str, NodeManager], *sides: set[str]) -> None:
    for side in sides:
        for name in side:
            nodes[name].conns.cut = set(nodes) - side


def texts(node: NodeManager) -> list[str]:
    return [e.message.content for e in node.delivered]


@pytest.mark.parametrize("alone", ["node-c", "node-a"], ids=["leader-alone", "backup-alone"])
async def test_the_single_node_delivers_nothing_until_the_split_heals(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str, alone: str
) -> None:
    await start_abc(nodes, tmp_path, cluster)
    nodes["node-a"].submit("alice", "before")
    await wait_until(lambda: all(texts(n) == ["before"] for n in nodes.values()))

    pair = set(nodes) - {alone}
    split(nodes, {alone}, pair)
    lonely = nodes[alone]
    boss = nodes[max(pair)]
    # Bully's known weakness: both sides have a leader. Only one of them may number.
    await wait_until(lambda: lonely.role == boss.role == "leader")
    await wait_until(lambda: not lonely.status()["majority"] and boss.status()["majority"])

    lonely.submit("lonely", "from the small side")
    for n in range(5):
        boss.submit("boss", f"during {n}")
    during = ["before"] + [f"during {n}" for n in range(5)]
    await wait_until(lambda: all(texts(nodes[n]) == during for n in pair))
    assert texts(lonely) == ["before"]  # nothing new
    assert lonely.db.last_seq() == 1  # not even numbered
    assert lonely.status()["waiting_messages"] == 1  # but kept for later

    split(nodes, set(nodes))
    everything = [*during, "from the small side"]
    await wait_until(lambda: all(texts(n) == everything for n in nodes.values()))
    await wait_until(lambda: same_view(nodes, "node-c", {n: "healthy" for n in NAMES[:3]}))
    assert all(n.replicator.conflicts == 0 for n in nodes.values())
