"""R6: the failure detector turns silence into healthy, delayed, suspected or offline."""

from __future__ import annotations

import pytest

from dchat.election.heartbeat import FailureDetector, HeartbeatTimer
from dchat.election.leader_rule import pick_leader
from dchat.node.clock import ManualClock


def test_silence_moves_a_peer_from_healthy_to_delayed_to_suspected() -> None:
    clock = ManualClock()
    fd = FailureDetector(delayed_after=1.0, suspected_after=2.0)
    fd.heard("node-b", clock.now())
    seen = []
    for _ in range(5):  # 0 s, 0.6 s, 1.2 s, 1.8 s, 2.4 s
        seen.append(fd.status("node-b", clock.now(), connected=True))
        clock.advance(0.6)
    assert seen == ["healthy", "healthy", "delayed", "delayed", "suspected"]


def test_hearing_again_makes_a_peer_healthy_again() -> None:
    clock = ManualClock()
    fd = FailureDetector()
    fd.heard("node-b", 0.0)
    clock.advance(3.0)
    assert fd.status("node-b", clock.now(), connected=True) == "suspected"
    fd.heard("node-b", clock.now())
    assert fd.status("node-b", clock.now(), connected=True) == "healthy"


def test_closed_connection_means_offline() -> None:
    fd = FailureDetector()
    fd.heard("node-b", 0.0)
    assert fd.status("node-b", 0.1, connected=False) == "offline"


def test_watch_counts_silence_from_when_we_started_watching() -> None:
    fd = FailureDetector(delayed_after=1.0, suspected_after=2.0)
    fd.watch("node-b", 10.0)
    assert fd.status("node-b", 10.5, connected=True) == "healthy"
    fd.watch("node-b", 11.0)  # already watched: the clock is not restarted
    assert fd.status("node-b", 12.5, connected=True) == "suspected"


def test_time_outs_must_be_in_order() -> None:
    with pytest.raises(ValueError):
        FailureDetector(delayed_after=2.0, suspected_after=1.0)


def test_heartbeat_timer_fires_every_interval() -> None:
    timer = HeartbeatTimer(0.5)
    fired = [timer.due(t / 10) for t in range(0, 12)]  # 0.0 s to 1.1 s
    assert [t / 10 for t, f in enumerate(fired) if f] == [0.0, 0.5, 1.0]


def test_stand_in_leader_rule_picks_the_highest_reachable_rank() -> None:
    assert pick_leader("node-a", 1, {}) == "node-a"
    assert pick_leader("node-a", 1, {"node-b": 2, "node-c": 3}) == "node-c"
    assert pick_leader("node-d", 4, {"node-b": 2, "node-c": 3}) == "node-d"
