"""R7: the Bully election (lecture 12) with ELECTION, ANSWER, COORDINATOR and time-outs.

These tests run ``election/bully.py`` on an in-memory network with a manual
clock (tests/support/fake_bully_net.py), so every run gives the same result.
"""

from __future__ import annotations

from dchat.protocol.messages import MessageType
from tests.support.fake_bully_net import FakeBullyNet


def four_nodes() -> FakeBullyNet:
    net = FakeBullyNet()
    for rank, name in enumerate(["node-a", "node-b", "node-c", "node-d"], start=1):
        net.add(name, rank)
    return net


def test_highest_alive_rank_wins_and_everyone_follows_it() -> None:
    net = four_nodes()
    net.crash("node-d")  # the old leader is gone
    net.nodes["node-a"].start_election(net.clock.now(), "test")
    net.run(5.0)
    assert net.leaders() == {"node-a": "node-c", "node-b": "node-c", "node-c": "node-c"}
    assert all(net.nodes[n].epoch == 1 for n in net.alive)
    assert all(net.nodes[n].phase == "idle" for n in net.alive)


def test_election_goes_only_to_higher_ranks_and_answers_come_back() -> None:
    net = four_nodes()
    net.crash("node-d")
    net.nodes["node-a"].start_election(net.clock.now(), "test")
    net.run(5.0)
    elections = net.sent(MessageType.ELECTION)
    assert ("node-a", "node-b") in elections and ("node-a", "node-c") in elections
    assert all(net.nodes[s].rank < net.nodes[t].rank for s, t in elections)
    assert ("node-b", "node-a") in net.sent(MessageType.ANSWER)
    assert ("node-c", "node-b") in net.sent(MessageType.ANSWER)


def test_nobody_higher_means_we_win_after_the_answer_time_out_not_before() -> None:
    net = FakeBullyNet(answer_timeout=1.0)
    a = net.add("node-a", 1)
    a.start_election(net.clock.now(), "test")
    net.run(0.9)
    assert a.phase == "electing" and a.leader_id is None
    net.run(0.2)
    assert a.is_leader and a.epoch == 1


def test_answer_without_coordinator_restarts_the_election_after_three_seconds() -> None:
    net = FakeBullyNet(answer_timeout=1.0, coordinator_timeout=3.0)
    a = net.add("node-a", 1)
    b = net.add("node-b", 2)
    a.start_election(net.clock.now(), "test")
    net.deliver()  # ELECTION reaches node-b
    net.deliver()  # its ANSWER reaches node-a
    assert a.phase == "waiting"
    net.crash("node-b")  # node-b dies before it can send COORDINATOR
    net.run(2.9)
    assert a.phase == "waiting"
    net.run(0.2)  # 3 s are up: node-a starts again, and now nobody higher answers
    assert a.elections_started == 2
    net.run(1.1)
    assert a.is_leader
    assert b.leader_id is None  # it never got to lead


def test_a_live_leader_answers_election_and_announces_itself_again() -> None:
    net = four_nodes()
    net.nodes["node-a"].start_election(net.clock.now(), "first")
    net.run(5.0)
    assert set(net.leaders().values()) == {"node-d"}
    epoch = net.nodes["node-d"].epoch
    net.log.clear()
    net.nodes["node-a"].start_election(net.clock.now(), "node-a had a hiccup")
    net.run(5.0)
    assert set(net.leaders().values()) == {"node-d"}
    assert net.nodes["node-d"].epoch == epoch  # no new election was won, so no new epoch
    assert ("node-d", "node-a") in net.sent(MessageType.COORDINATOR)


def test_each_new_leader_gets_a_newer_epoch() -> None:
    net = four_nodes()
    net.nodes["node-a"].start_election(net.clock.now(), "start")
    net.run(5.0)
    assert net.nodes["node-a"].epoch == 1
    net.crash("node-d")
    net.nodes["node-a"].start_election(net.clock.now(), "node-d silent")
    net.run(5.0)
    assert net.leaders()["node-a"] == "node-c"
    assert net.nodes["node-a"].epoch == 2
    net.crash("node-c")
    net.nodes["node-a"].start_election(net.clock.now(), "node-c silent")
    net.run(5.0)
    assert net.leaders() == {"node-a": "node-b", "node-b": "node-b"}
    assert net.nodes["node-b"].epoch == 3


def test_everyone_starting_at_once_still_agrees_on_one_leader() -> None:
    net = four_nodes()
    for node in net.nodes.values():
        node.start_election(net.clock.now(), "start-up")
    net.run(5.0)
    assert set(net.leaders().values()) == {"node-d"}
    assert len({net.nodes[n].epoch for n in net.alive}) == 1


def test_a_lower_rank_cannot_stop_a_higher_nodes_election() -> None:
    """Found by the 20-run failover trial: node-a must never end up leading over node-b."""
    net = FakeBullyNet()
    a = net.add("node-a", 1)
    b = net.add("node-b", 2)
    b.start_election(net.clock.now(), "leader silent")
    # node-a did not reach node-b and won on its own; its COORDINATOR reaches node-b
    # while node-b's own election is still running.
    assert b.on_claim("node-a", 1, 2, coordinator=True) == "lower"
    assert b.phase == "electing"
    net.run(1.1)  # node-b wins with an epoch above the one it just saw, and tells node-a
    assert b.is_leader and b.epoch == 3
    assert a.leader_id == "node-b" and a.epoch == 3


def test_a_takeover_election_is_not_stopped_by_the_lower_leaders_messages() -> None:
    net = FakeBullyNet()
    d = net.add("node-d", 4)
    d.on_claim("node-c", 3, 2, coordinator=True)  # node-d follows node-c and is now in sync
    d.start_election(net.clock.now(), "we outrank leader node-c and are now in sync")
    assert d.on_claim("node-c", 3, 2, coordinator=False) == "same"  # its HEARTBEAT: still ours
    assert d.on_claim("node-c", 3, 2, coordinator=True) == "same"
    assert d.phase == "electing"  # neither message stops the takeover
    net.run(1.1)
    assert d.is_leader and d.epoch == 3


def test_a_node_that_may_not_start_yet_only_answers() -> None:
    """A syncing node answers ELECTION but does not start its own election (R8)."""
    net = FakeBullyNet()
    a = net.add("node-a", 1)
    c = net.add("node-c", 3)
    c.on_election(net.clock.now(), "node-a", 1, may_start=False)
    net.deliver()
    assert c.phase == "idle" and c.elections_started == 0
    assert ("node-c", "node-a") in net.sent(MessageType.ANSWER)
    assert a.leader_id is None
