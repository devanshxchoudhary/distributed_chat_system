"""R18 and R1: each node's own SQLite file, saved for real, and kept across restarts."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from dchat.protocol.messages import ChatMessage
from dchat.storage.database import Database, Entry


def entry(seq: int, message_id: str, epoch: int = 1) -> Entry:
    message = ChatMessage(message_id=message_id, client_id="c", username="bob", content="hey")
    return Entry(seq, epoch, message)


def test_new_file_gets_tables_wal_and_full_sync(tmp_path: Path) -> None:
    db = Database(str(tmp_path / "sub" / "node-a.db"), "node-a")  # the folder is created too
    assert db.conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    assert db.conn.execute("PRAGMA synchronous").fetchone()[0] == 2  # 2 = FULL
    tables = {r[0] for r in db.conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"schema_version", "node_state", "messages"} <= tables
    state = db.load_state()
    assert (state.epoch, state.committed_seq, state.delivered_seq) == (0, 0, 0)


def test_uuid_epoch_and_numbers_survive_a_restart(tmp_path: Path) -> None:
    path = str(tmp_path / "node-a.db")
    db = Database(path, "node-a")
    first_uuid = db.load_state().node_uuid
    db.save_epoch(7)
    db.save_committed(3)
    db.save_delivered(2)
    db.insert(entry(1, "m1"))
    db.close()

    db = Database(path, "node-a")
    state = db.load_state()
    assert state.node_uuid == first_uuid
    assert (state.epoch, state.committed_seq, state.delivered_seq) == (7, 3, 2)
    assert db.get(1) == entry(1, "m1")


def test_message_id_is_unique(tmp_path: Path) -> None:
    db = Database(":memory:", "node-a")
    db.insert(entry(1, "m1"))
    assert db.seq_of("m1") == 1
    with pytest.raises(sqlite3.IntegrityError):
        db.insert(entry(2, "m1"))
    assert db.last_seq() == 1  # the failed insert left nothing behind


def test_replace_swaps_a_message_in_one_transaction() -> None:
    db = Database(":memory:", "node-a")
    db.insert(entry(1, "old", epoch=1))
    db.insert(entry(2, "moved", epoch=1))
    freed = db.replace(entry(1, "moved", epoch=2))  # "moved" now has number 1
    assert freed == [2]
    assert [(e.seq, e.message.message_id, e.epoch) for e in db.entries()] == [(1, "moved", 2)]


def test_entries_and_seqs_after() -> None:
    db = Database(":memory:", "node-a")
    for seq in (1, 2, 4):
        db.insert(entry(seq, f"m{seq}"))
    assert [e.seq for e in db.entries(2, 4)] == [2, 4]
    assert db.seqs_after(1) == [2, 4]
    assert db.last_seq() == 4
