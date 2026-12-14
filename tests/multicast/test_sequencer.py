"""R10: the leader numbers each message exactly once; duplicates get their old number."""

from __future__ import annotations

from pathlib import Path

from dchat.messaging.sequencer import Sequencer
from dchat.protocol.messages import ChatMessage
from dchat.storage.database import Database


def msg(message_id: str) -> ChatMessage:
    return ChatMessage(message_id=message_id, client_id="c", username="alice", content="hi")


def test_numbers_are_1_2_3_and_saved() -> None:
    db = Database(":memory:", "node-c")
    seq = Sequencer(db)
    assert [seq.number(msg(f"m{i}"), epoch=1) for i in range(3)] == [
        (1, True),
        (2, True),
        (3, True),
    ]
    assert [e.message.message_id for e in db.entries()] == ["m0", "m1", "m2"]


def test_a_duplicate_keeps_its_number_and_is_not_stored_twice() -> None:
    db = Database(":memory:", "node-c")
    seq = Sequencer(db)
    seq.number(msg("m1"), epoch=1)
    seq.number(msg("m2"), epoch=1)
    assert seq.number(msg("m1"), epoch=1) == (1, False)
    assert seq.last_seq == 2
    assert len(db.entries()) == 2


def test_numbering_and_duplicate_check_survive_a_restart(tmp_path: Path) -> None:
    path = str(tmp_path / "node-c.db")
    db = Database(path, "node-c")
    Sequencer(db).number(msg("m1"), epoch=1)
    db.close()
    db = Database(path, "node-c")
    seq = Sequencer(db)
    assert seq.number(msg("m1"), epoch=2) == (1, False)
    assert seq.number(msg("m2"), epoch=2) == (2, True)
