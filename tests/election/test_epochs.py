"""R9: epochs. Every new leader has a newer epoch; messages from older epochs are ignored."""

from __future__ import annotations

from pathlib import Path

from dchat.election.bully import Bully, is_newer
from dchat.node.node_manager import NodeManager
from dchat.protocol.messages import MessageType, make_envelope
from tests.support.cluster import NAMES, same_view, start_abc
from tests.support.helpers import wait_until


def lone_bully(rank: int = 1) -> Bully:
    return Bully("node-x", rank, send=lambda *args: None, peers=dict)


def test_epoch_decides_and_rank_only_breaks_a_tie() -> None:
    assert is_newer(5, 1, 4, 3)  # newer epoch wins, even from a lower rank
    assert not is_newer(4, 3, 5, 1)
    assert is_newer(4, 3, 4, 2)  # same epoch on two sides of a split: higher rank wins
    assert not is_newer(4, 2, 4, 2)


def test_a_claim_from_an_older_epoch_is_ignored() -> None:
    b = lone_bully()
    assert b.on_claim("node-c", 3, 5, coordinator=True) == "new"
    assert b.on_claim("node-d", 4, 4, coordinator=True) == "old"  # higher rank, older epoch
    assert (b.leader_id, b.epoch) == ("node-c", 5)


def test_a_newer_claim_replaces_the_leader_even_from_a_lower_rank() -> None:
    b = lone_bully()
    b.on_claim("node-c", 3, 5, coordinator=True)
    assert b.on_claim("node-b", 2, 6, coordinator=False) == "new"  # e.g. a HEARTBEAT
    assert (b.leader_id, b.leader_rank, b.epoch) == ("node-b", 2, 6)


def test_the_next_epoch_is_above_every_epoch_ever_seen() -> None:
    b = lone_bully(rank=9)
    b.saw_epoch(41)  # e.g. from a DISCOVER_REPLY or a COORDINATOR while discovering
    b.start_election(0.0, "test")
    assert b.tick(5.0)  # nobody higher: won
    assert b.epoch == 42


def test_only_coordinator_ends_an_election_a_heartbeat_does_not() -> None:
    b = lone_bully()
    b.on_claim("node-c", 3, 5, coordinator=True)
    b.start_election(0.0, "leader looked silent")
    assert b.on_claim("node-c", 3, 5, coordinator=False) == "same"
    assert b.phase == "electing"  # the election runs to the end, as in the lecture
    assert b.on_claim("node-c", 3, 5, coordinator=True) == "same"
    assert b.phase == "idle"


async def test_old_epoch_heartbeat_and_view_are_dropped_by_a_real_node(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster)
    a = nodes["node-a"]
    view_before = a.view.view_id
    for msg_type, payload in [
        (MessageType.HEARTBEAT, {"view_id": 999, "rank": 2}),
        (
            MessageType.GROUP_VIEW,
            {"view_id": 999, "leader_id": "node-b", "members": [nodes["node-b"].me().model_dump()]},
        ),
    ]:
        old = make_envelope(msg_type, cluster=cluster, sender="node-b", epoch=0, payload=payload)
        a._on_message(old, a.clock.now(), udp_from=None)
    assert a.leader_id == "node-c"
    assert a.view.view_id == view_before
    assert a.old_epoch_ignored == 2


async def test_frozen_leader_is_replaced_and_its_old_epoch_is_ignored_when_it_wakes_up(
    nodes: dict[str, NodeManager], tmp_path: Path, cluster: str
) -> None:
    await start_abc(nodes, tmp_path, cluster)
    c = nodes["node-c"]
    old_epoch = c.epoch
    real_handle = c.handle
    c.handle = lambda event: None  # type: ignore[method-assign]  # node-c freezes: no events at all
    # The backups miss its heartbeats, hold a Bully election, and node-b wins a newer epoch.
    await wait_until(lambda: all(nodes[n].leader_id == "node-b" for n in ("node-a", "node-b")))
    b_epoch = nodes["node-b"].epoch
    assert b_epoch > old_epoch
    c.handle = real_handle  # type: ignore[method-assign]  # node-c wakes up, still "leader"
    assert c.role == "leader"
    c._on_tick(c.clock.now())  # its first timer tick: HEARTBEAT in its old epoch goes out
    # Its old-epoch HEARTBEATs are ignored; it follows node-b, syncs, then takes over by Bully.
    await wait_until(lambda: same_view(nodes, "node-c", {n: "healthy" for n in NAMES[:3]}))
    assert c.epoch > b_epoch
    assert nodes["node-a"].old_epoch_ignored > 0


def test_after_a_restart_the_last_leader_is_accepted_but_no_older_one() -> None:
    """Phase 5: the node remembers on disk which leader it followed last."""
    a = Bully("node-a", 1, send=lambda *args: None, peers=dict)
    a.restore(epoch=4, leader_rank=2, highest_epoch_seen=5)
    assert a.leader_id is None
    assert a.on_claim("node-c", 3, 3, coordinator=True) == "old"
    assert a.on_claim("node-b", 2, 4, coordinator=False) == "new"  # the one it followed
    assert a.epoch == 4


def test_a_leader_that_hears_of_a_newer_epoch_wins_again_above_it() -> None:
    sent: list[MessageType] = []
    c = Bully("node-c", 3, send=lambda to, kind, payload: sent.append(kind), peers=dict)
    c.start_election(0.0, "test")
    assert c.tick(1.0) and c.epoch == 1
    c.saw_epoch(6)  # an asker followed somebody in epoch 6 while we were cut off
    c.on_election(2.0, "node-a", 1)
    assert sent == [MessageType.ANSWER]  # it does not announce its old epoch again
    assert c.tick(3.0) and c.epoch == 7
