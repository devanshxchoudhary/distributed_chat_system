"""R13: a message is committed (and delivered) only once a majority has stored it."""

from __future__ import annotations

import pytest

from dchat.replication.primary_backup import committed_up_to, majority
from tests.support.fake_chat_net import FakeChatNet


@pytest.mark.parametrize(("members", "needed"), [(1, 1), (2, 2), (3, 2), (4, 3), (5, 3), (7, 4)])
def test_majority_formula(members: int, needed: int) -> None:
    assert majority(members) == needed


def test_committed_up_to_needs_a_majority_holding_every_number_below() -> None:
    assert committed_up_to([5, 0], members=3) == 0  # leader alone: 1 of 3
    assert committed_up_to([5, 3], members=3) == 3  # leader + one backup holding 1..3
    assert committed_up_to([5, 3, 4], members=3) == 4
    assert committed_up_to([5, 3, 4], members=4) == 3  # 4 members need 3 copies
    assert committed_up_to([5], members=4) == 0  # unknown members count as "nothing"


def test_leader_alone_commits_nothing_in_a_group_of_three() -> None:
    net = FakeChatNet(["node-a", "node-b", "node-c"])
    net.step()  # everybody has answered the leader once
    net.alive -= {"node-a", "node-b"}  # now both backups are cut off
    net.submit("node-c", 1)
    leader = net.nodes["node-c"]
    assert leader.sequencer.last_seq == 1  # numbered and saved ...
    net.step(3.0)
    assert leader.committed_seq == 0  # ... but not committed
    assert net.delivered["node-c"] == []  # so nobody sees it


def test_leader_stops_numbering_after_2_s_without_a_majority() -> None:
    """R17: the message waits, and is numbered once a majority answers again."""
    net = FakeChatNet(["node-a", "node-b", "node-c"])
    net.step()
    net.alive -= {"node-a", "node-b"}
    net.step(2.1)
    leader = net.nodes["node-c"]
    assert not leader.may_number(net.clock.now())
    net.submit("node-c", 1)
    assert leader.sequencer.last_seq == 0  # not even numbered
    assert len(leader.outbox) == 1  # but kept
    net.alive.add("node-b")
    net.run_until(lambda: len(net.delivered["node-c"]) == len(net.delivered["node-b"]) == 1)
    assert len(leader.outbox) == 0


def test_a_backup_is_told_when_there_is_no_majority() -> None:
    names = ["node-a", "node-b", "node-c", "node-d"]
    net = FakeChatNet(names)
    net.step()
    net.alive -= {"node-a", "node-b"}  # 2 of 4 are left: not a majority
    net.step(2.1)
    net.submit("node-c", 1)  # node-c is a backup, node-d leads
    for _ in range(5):
        net.step()
    assert net.nodes["node-d"].sequencer.last_seq == 0
    assert len(net.nodes["node-c"].outbox) == 1
    net.alive |= {"node-a"}
    net.run_until(lambda: all(len(net.delivered[n]) == 1 for n in ("node-a", "node-c", "node-d")))


def test_one_backup_is_enough_in_a_group_of_three() -> None:
    net = FakeChatNet(["node-a", "node-b", "node-c"])
    net.alive.discard("node-a")
    net.submit("node-c", 1)
    net.run_until(lambda: len(net.delivered["node-c"]) == len(net.delivered["node-b"]) == 1)
    assert net.delivered["node-a"] == []


def test_a_crashed_member_still_counts_in_the_majority() -> None:
    """Group of four with two members gone: 2 of 4 is not a majority, so nothing commits."""
    net = FakeChatNet(["node-a", "node-b", "node-c", "node-d"])
    net.alive -= {"node-a", "node-b"}
    net.submit("node-d", 1)
    net.step(3.0)
    assert net.nodes["node-d"].committed_seq == 0
    net.alive.add("node-b")  # now 3 of 4 can store it
    net.run_until(lambda: len(net.delivered["node-d"]) == 1)
