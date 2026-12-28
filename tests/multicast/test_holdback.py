"""R12: the hold-back queue delivers in number order, and only committed messages."""

from __future__ import annotations

from dchat.messaging.holdback import HoldbackQueue


def test_out_of_order_messages_wait_for_the_gap() -> None:
    q = HoldbackQueue()
    for seq in (3, 1, 4):
        q.add(seq)
    q.commit(4)
    assert q.stored_seq == 1
    assert q.deliverable() == [1]  # 2 is missing, so 3 and 4 wait
    assert q.missing(limit=100) == (2, 2)
    q.add(2)
    assert q.deliverable() == [2, 3, 4]
    assert q.missing(limit=100) is None


def test_nothing_is_delivered_before_it_is_committed() -> None:
    q = HoldbackQueue()
    q.add(1)
    q.add(2)
    assert q.deliverable() == []
    q.commit(1)
    assert q.deliverable() == [1]
    q.commit(2)
    assert q.deliverable() == [2]
    assert q.deliverable() == []  # never twice


def test_a_commit_number_above_what_we_hold_shows_a_gap() -> None:
    q = HoldbackQueue()
    q.add(1)
    q.commit(5)  # the leader says 1..5 are committed; we only have 1
    assert q.deliverable() == [1]
    assert q.missing(limit=100) == (2, 5)
    assert q.missing(limit=2) == (2, 3)  # a NACK asks for at most ``limit`` numbers


def test_restart_rebuilds_the_queue_from_saved_numbers() -> None:
    q = HoldbackQueue(delivered_seq=2, committed_seq=4, stored=[3, 4, 6])
    assert q.stored_seq == 4
    assert q.deliverable() == [3, 4]
    assert q.missing(limit=100) == (5, 5)


def test_removing_a_replaced_message_reopens_its_gap() -> None:
    q = HoldbackQueue()
    for seq in (1, 2, 3):
        q.add(seq)
    q.remove(2)
    assert q.stored_seq == 1
    assert q.missing(limit=100) == (2, 2)
