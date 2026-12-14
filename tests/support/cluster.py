"""Start several in-process nodes with real TCP sockets, for the network and election tests.

Each test uses its own cluster name, so tests never hear each other. Time-outs
are short (see ``node_config`` in helpers.py): heartbeat 100 ms, leader
suspected after 600 ms, ANSWER wait 300 ms, COORDINATOR wait 900 ms.
"""

from __future__ import annotations

import uuid
from pathlib import Path

from dchat.node.node_manager import NodeManager
from tests.support.helpers import node_config, wait_until

NAMES = ["node-a", "node-b", "node-c", "node-d"]


def new_cluster_name() -> str:
    return f"test-{uuid.uuid4().hex[:8]}"


async def start(
    nodes: dict[str, NodeManager],
    name: str,
    tmp_path: Path,
    cluster: str,
    *,
    seeds: tuple[str, ...] = (),
    udp_port: int | None = None,
) -> NodeManager:
    """Start node ``name`` (rank = its position in NAMES) and add it to ``nodes``."""
    rank = NAMES.index(name) + 1
    config = node_config(name, rank, tmp_path, seeds, udp_port=udp_port, cluster=cluster)
    node = NodeManager(config)
    await node.start()
    nodes[name] = node
    return node


def same_view(nodes: dict[str, NodeManager], leader: str, members: dict[str, str]) -> bool:
    """Every node is settled (leader or backup) and shows the same view, led by ``leader``."""
    views = {n.view.view_id for n in nodes.values()}
    return (
        len(views) == 1
        and all(n.leader_id == leader for n in nodes.values())
        and all(n.role in ("leader", "backup") for n in nodes.values())
        and all(n.status()["members"] == members for n in nodes.values())
    )


async def start_abc(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str, udp_port: int | None = None
) -> None:
    """Start node-a, node-b and node-c and wait until node-c (the highest rank) leads."""
    a = await start(nodes, "node-a", tmp_path, cluster, udp_port=udp_port)
    b = await start(nodes, "node-b", tmp_path, cluster, seeds=(a.tcp_addr,), udp_port=udp_port)
    await start(
        nodes, "node-c", tmp_path, cluster, seeds=(a.tcp_addr, b.tcp_addr), udp_port=udp_port
    )
    healthy = {n: "healthy" for n in NAMES[:3]}
    await wait_until(lambda: same_view(nodes, "node-c", healthy))
