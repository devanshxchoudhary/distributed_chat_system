"""R16: a restarted node catches up with SYNC_REQUEST, over real TCP."""

from __future__ import annotations

from pathlib import Path

from dchat.node.node_manager import NodeManager
from tests.support.cluster import start, start_abc
from tests.support.helpers import wait_until


async def test_restarted_backup_fetches_450_missed_messages_in_batches(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster)
    b, c = nodes["node-b"], nodes["node-c"]
    await nodes.pop("node-a").stop()
    for n in range(450):
        c.submit("carol", f"message {n}")
    await wait_until(lambda: b.replicator.delivered_seq == 450, limit=20)

    a = await start(nodes, "node-a", tmp_path, cluster, seeds=(c.tcp_addr,))
    await wait_until(lambda: a.replicator.delivered_seq == 450, limit=10)
    assert a.replicator.synced_by_batch > 100  # it came in batches of up to 200 ...
    assert a.replicator.nacks_sent == 0  # ... and not by asking for single gaps
    assert [e.message for e in a.db.entries()] == [e.message for e in c.db.entries()]
    await wait_until(lambda: a.role == "backup")


async def test_all_three_nodes_restart_and_keep_the_history(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster)
    for n in range(10):
        nodes["node-a"].submit("alice", f"before {n}")
    await wait_until(lambda: all(n.replicator.delivered_seq == 10 for n in nodes.values()))
    for name in ("node-a", "node-b", "node-c"):
        await nodes.pop(name).stop()

    await start_abc(nodes, tmp_path, cluster)
    nodes["node-b"].submit("bob", "after")
    await wait_until(lambda: all(n.replicator.delivered_seq == 11 for n in nodes.values()))
    texts = [e.message.content for e in nodes["node-c"].db.entries()]
    assert texts == [f"before {n}" for n in range(10)] + ["after"]
