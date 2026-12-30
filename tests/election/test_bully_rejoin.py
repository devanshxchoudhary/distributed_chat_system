"""R8: a restarted (or new) higher-rank node takes over by Bully, but only after syncing.

Real TCP sockets, nodes in this process, short time-outs (tests/support/helpers.py).
"Syncing" in phase 3 means: the node follows the current leader's epoch and is
in that leader's group view. Phase 5 adds copying the chat history to this step.
"""

from __future__ import annotations

from pathlib import Path

from dchat.node.node_manager import NodeManager
from tests.support.cluster import NAMES, same_view, start, start_abc
from tests.support.helpers import wait_until

ORDER = ["discovery_finished", "leader_changed", "synced", "election_won"]


def steps(node: NodeManager) -> list[str]:
    """The node's election-related events, in the order they happened."""
    return [e.kind for e in node.events.after(0) if e.kind in ORDER]


async def test_restarted_highest_node_syncs_first_then_takes_over(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster)
    a, b = nodes["node-a"], nodes["node-b"]
    await nodes.pop("node-c").stop()
    after_crash = {"node-a": "healthy", "node-b": "healthy", "node-c": "offline"}
    await wait_until(lambda: same_view(nodes, "node-b", after_crash))
    b_epoch = b.epoch

    c = await start(nodes, "node-c", tmp_path, cluster, seeds=(a.tcp_addr, b.tcp_addr))
    await wait_until(lambda: same_view(nodes, "node-c", {n: "healthy" for n in NAMES[:3]}))

    # It found node-b as leader, followed it, got in sync, and only then won an election.
    assert steps(c) == ORDER
    follow = next(e for e in c.events.after(0) if e.kind == "leader_changed")
    assert (follow.detail["peer"], follow.detail["epoch"]) == ("node-b", b_epoch)
    assert c.epoch > b_epoch
    assert a.epoch == b.epoch == c.epoch


async def test_new_node_with_the_highest_rank_takes_over_after_syncing(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster)
    c_epoch = nodes["node-c"].epoch
    d = await start(nodes, "node-d", tmp_path, cluster, seeds=(nodes["node-a"].tcp_addr,))
    await wait_until(lambda: same_view(nodes, "node-d", {n: "healthy" for n in NAMES}))
    assert steps(d) == ORDER
    assert d.epoch == c_epoch + 1


async def test_restarted_lower_node_just_rejoins_without_an_election(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster)
    c = nodes["node-c"]
    epoch = c.epoch
    await nodes.pop("node-a").stop()
    await wait_until(lambda: c.status()["members"]["node-a"] == "offline")
    a = await start(nodes, "node-a", tmp_path, cluster, seeds=(c.tcp_addr,))
    await wait_until(lambda: same_view(nodes, "node-c", {n: "healthy" for n in NAMES[:3]}))
    assert steps(a) == ["discovery_finished", "leader_changed", "synced"]
    assert c.epoch == epoch  # nobody held an election
    assert a.bully.elections_started == 0
