"""R4, R5, R6 with real TCP and UDP sockets: the phase 2 acceptance tests.

Each test uses its own cluster name and its own UDP port, so tests never hear
each other's broadcasts. Time-outs are short (see tests/support/helpers.py):
heartbeat 100 ms, delayed after 300 ms, suspected after 600 ms, discovery 600 ms.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from dchat.node.node_manager import NodeManager
from tests.support.helpers import broadcast_works, free_udp_port, node_config, wait_until

NAMES = ["node-a", "node-b", "node-c", "node-d"]


@pytest.fixture
async def nodes() -> AsyncIterator[dict[str, NodeManager]]:
    started: dict[str, NodeManager] = {}
    yield started
    for node in started.values():
        await node.stop()


@pytest.fixture
def cluster() -> str:
    return f"test-{uuid.uuid4().hex[:8]}"


@pytest.fixture
def udp_port() -> int:
    port = free_udp_port()
    if not broadcast_works(port):
        pytest.skip("UDP broadcast does not reach this machine itself")
    return port


async def start(
    nodes: dict[str, NodeManager],
    name: str,
    tmp_path: Path,
    cluster: str,
    *,
    seeds: tuple[str, ...] = (),
    udp_port: int | None = None,
) -> NodeManager:
    rank = NAMES.index(name) + 1
    config = node_config(name, rank, tmp_path, seeds, udp_port=udp_port, cluster=cluster)
    node = NodeManager(config)
    await node.start()
    nodes[name] = node
    return node


def same_view(nodes: dict[str, NodeManager], leader: str, members: dict[str, str]) -> bool:
    """Every node has finished discovery and shows the same view, led by ``leader``."""
    views = {n.view.view_id for n in nodes.values()}
    return (
        len(views) == 1
        and all(n.leader_id == leader for n in nodes.values())
        and all(n.status()["members"] == members for n in nodes.values())
    )


async def start_abc(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str, udp_port: int | None
) -> None:
    a = await start(nodes, "node-a", tmp_path, cluster, udp_port=udp_port)
    b = await start(nodes, "node-b", tmp_path, cluster, seeds=(a.tcp_addr,), udp_port=udp_port)
    await start(
        nodes, "node-c", tmp_path, cluster, seeds=(a.tcp_addr, b.tcp_addr), udp_port=udp_port
    )
    healthy = {n: "healthy" for n in NAMES[:3]}
    await wait_until(lambda: same_view(nodes, "node-c", healthy))


async def test_node_d_started_last_finds_the_cluster_by_udp_broadcast(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str, udp_port: int
) -> None:
    await start_abc(nodes, tmp_path, cluster, udp_port)
    d = await start(nodes, "node-d", tmp_path, cluster, udp_port=udp_port)  # no seeds at all
    healthy = {n: "healthy" for n in NAMES}
    await wait_until(lambda: same_view(nodes, "node-d", healthy))
    assert d.found_via == "UDP broadcast"
    assert d.role == "leader"
    assert {n.role for name, n in nodes.items() if name != "node-d"} == {"backup"}


async def test_with_broadcast_off_node_d_finds_the_cluster_through_a_seed(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster, udp_port=None)
    seed = nodes["node-a"].tcp_addr  # node-d knows only node-a; it learns b and c from it
    d = await start(nodes, "node-d", tmp_path, cluster, seeds=(seed,))
    healthy = {n: "healthy" for n in NAMES}
    await wait_until(lambda: same_view(nodes, "node-d", healthy))
    assert d.found_via == "TCP"
    assert d.udp is None


async def test_view_numbers_only_grow_and_survive_a_new_leader(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster, udp_port=None)
    before = nodes["node-a"].view.view_id
    await start(nodes, "node-d", tmp_path, cluster, seeds=(nodes["node-a"].tcp_addr,))
    await wait_until(lambda: same_view(nodes, "node-d", {n: "healthy" for n in NAMES}))
    assert nodes["node-d"].view.view_id > before


async def test_crashed_leader_stays_in_the_view_as_offline(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster, udp_port=None)
    view_before = nodes["node-a"].view.view_id
    await nodes.pop("node-c").stop()
    remaining = {"node-a": "healthy", "node-b": "healthy", "node-c": "offline"}
    await wait_until(lambda: same_view(nodes, "node-b", remaining))
    assert nodes["node-a"].view.view_id > view_before


async def test_silent_member_turns_delayed_then_suspected_in_everyones_view(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster, udp_port=None)
    a = nodes["node-a"]
    # node-a's TCP links stay open, but it stops answering heartbeats (like a frozen process).
    a._on_heartbeat = lambda env: None  # type: ignore[method-assign]
    leader = nodes["node-c"]
    seen: set[str] = set()

    def a_status_on_leader() -> str:
        status = leader.status()["members"]["node-a"]
        seen.add(status)
        return status

    await wait_until(lambda: a_status_on_leader() == "suspected")
    assert "delayed" in seen  # it went healthy -> delayed -> suspected, not straight to red
    b = nodes["node-b"]
    await wait_until(lambda: b.status()["members"]["node-a"] == "suspected")
    assert b.view.view_id == leader.view.view_id


async def test_node_of_another_cluster_is_not_discovered(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str, udp_port: int
) -> None:
    await start(nodes, "node-a", tmp_path, cluster, udp_port=udp_port)
    other = await start(nodes, "node-b", tmp_path, cluster + "-other", udp_port=udp_port)
    await wait_until(lambda: other.role != "discovering")
    assert other.found_via is None
    assert other.leader_id == "node-b"
    assert nodes["node-a"].status()["members"] == {"node-a": "healthy"}


async def test_silent_leader_is_passed_over_and_leads_again_when_it_talks(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster, udp_port=None)
    c = nodes["node-c"]
    real_tick = c._leader_tick
    c._leader_tick = lambda now: None  # type: ignore[method-assign]  # no more HEARTBEATs
    # The backups suspect node-c and follow node-b, the next highest rank.
    await wait_until(lambda: all(nodes[n].leader_id == "node-b" for n in ("node-a", "node-b")))
    await wait_until(lambda: nodes["node-a"].status()["members"].get("node-c") == "suspected")
    c._leader_tick = real_tick  # type: ignore[method-assign]  # node-c "wakes up"
    await wait_until(lambda: same_view(nodes, "node-c", {n: "healthy" for n in NAMES[:3]}))
