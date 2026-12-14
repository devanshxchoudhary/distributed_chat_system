"""R4, R5, R6 with real TCP and UDP sockets: the phase 2 acceptance tests.

Each test uses its own cluster name and its own UDP port, so tests never hear
each other's broadcasts. Time-outs are short (see tests/support/helpers.py):
heartbeat 100 ms, delayed after 300 ms, suspected after 600 ms, discovery 600 ms.
The Bully election tests are in tests/election/.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from dchat.node.node_manager import NodeManager
from tests.support.cluster import NAMES, same_view, start, start_abc
from tests.support.helpers import broadcast_works, free_udp_port, wait_until


@pytest.fixture
def udp_port() -> int:
    port = free_udp_port()
    if not broadcast_works(port):
        pytest.skip("UDP broadcast does not reach this machine itself")
    return port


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
    a._on_heartbeat = lambda env, now: None  # type: ignore[method-assign]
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
    await wait_until(lambda: other.role == "leader")  # nobody answered: it elects itself
    assert other.found_via is None
    assert other.leader_id == "node-b"
    assert nodes["node-a"].status()["members"] == {"node-a": "healthy"}
