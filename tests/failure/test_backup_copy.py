"""R14 with real TCP: every backup holds the full history in its own SQLite file.

Three nodes in this process, real sockets, short time-outs (tests/support/helpers.py).
"""

from __future__ import annotations

from pathlib import Path

from dchat.node.node_manager import NodeManager
from tests.support.cluster import NAMES, same_view, start, start_abc
from tests.support.helpers import wait_until


def history(node: NodeManager) -> list[tuple[int, str]]:
    return [(e.seq, e.message.content) for e in node.db.entries()]


def delivered(node: NodeManager) -> list[tuple[int, str]]:
    return [(e.seq, e.message.content) for e in node.delivered]


async def test_messages_from_every_node_reach_every_database_in_one_order(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster)
    for n in range(10):
        for name, node in nodes.items():
            node.submit(name, f"{name} says {n}")
    await wait_until(lambda: all(n.replicator.delivered_seq == 30 for n in nodes.values()))

    order = delivered(nodes["node-c"])
    assert [seq for seq, _ in order] == list(range(1, 31))
    for node in nodes.values():
        assert delivered(node) == order  # same order everywhere (total order)
        assert history(node) == order  # and the full history in every database (R14)
        assert node.status()["committed_seq"] == 30


async def test_restarted_backup_keeps_its_history_and_catches_up(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster)
    c = nodes["node-c"]
    for n in range(5):
        c.submit("carol", f"before {n}")
    await wait_until(lambda: all(n.replicator.delivered_seq == 5 for n in nodes.values()))
    a_uuid = nodes["node-a"].node_uuid

    await nodes.pop("node-a").stop()
    for n in range(5):
        c.submit("carol", f"while a is down {n}")
    await wait_until(lambda: c.replicator.delivered_seq == 10)  # b and c are a majority

    a = await start(nodes, "node-a", tmp_path, cluster, seeds=(c.tcp_addr,))
    assert a.node_uuid == a_uuid  # same identity: it came from SQLite
    assert len(a.db.entries()) == 5  # its old history is still there
    await wait_until(lambda: same_view(nodes, "node-c", {n: "healthy" for n in NAMES[:3]}))
    c.submit("carol", "after a is back")
    # The new MULTICAST shows node-a the gap 6..10; it NACKs and gets them.
    await wait_until(lambda: a.replicator.delivered_seq == 11)
    assert history(a) == history(c)
    assert [seq for seq, _ in delivered(a)] == list(range(6, 12))  # 1..5 were delivered before


async def test_epoch_is_saved_and_a_restarted_node_never_reuses_it(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster)
    c = nodes["node-c"]
    epoch = c.epoch
    assert c.db.load_state().epoch == epoch  # saved when it won
    assert nodes["node-a"].db.load_state().epoch == epoch  # and by everyone who heard it
    await nodes.pop("node-c").stop()
    await nodes.pop("node-b").stop()
    await nodes.pop("node-a").stop()

    # node-c alone again: it has no peers to learn the old epoch from, but its file has it.
    alone = await start(nodes, "node-c", tmp_path, cluster)
    assert alone.bully.highest_epoch_seen == epoch
    await wait_until(lambda: alone.role == "leader")
    assert alone.epoch == epoch + 1


async def test_returning_highest_node_fetches_missed_messages_before_it_takes_over(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster)
    a, b = nodes["node-a"], nodes["node-b"]
    for n in range(3):
        a.submit("alice", f"first {n}")
    await wait_until(lambda: all(n.replicator.delivered_seq == 3 for n in nodes.values()))
    await nodes.pop("node-c").stop()
    await wait_until(lambda: b.role == "leader")
    for n in range(5):
        a.submit("alice", f"while c is down {n}")
    await wait_until(lambda: a.replicator.delivered_seq == b.replicator.delivered_seq == 8)

    c = await start(nodes, "node-c", tmp_path, cluster, seeds=(a.tcp_addr, b.tcp_addr))
    await wait_until(lambda: same_view(nodes, "node-c", {n: "healthy" for n in NAMES[:3]}))
    synced = next(e for e in c.events.after(0) if e.kind == "synced")
    assert synced.detail["leader"] == "node-b"
    assert history(c) == history(b)  # it caught up on 4..8 before leading

    c.submit("carol", "carol leads again")
    await wait_until(lambda: all(n.replicator.delivered_seq == 9 for n in nodes.values()))
    assert history(a) == history(b) == history(c)
    assert history(c)[-1] == (9, "carol leads again")  # numbering went on after 8
