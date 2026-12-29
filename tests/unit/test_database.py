"""R18 and R1: each node's own SQLite file, saved for real, and kept across restarts."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from dchat.protocol.messages import ChatMessage, MemberInfo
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
    db.replace([entry(1, "moved", epoch=2)])  # "moved" now has number 1, and 2 is free
    assert [(e.seq, e.message.message_id, e.epoch) for e in db.entries()] == [(1, "moved", 2)]


def test_entries_and_last_seq() -> None:
    db = Database(":memory:", "node-a")
    for seq in (1, 2, 4):
        db.insert(entry(seq, f"m{seq}"))
    assert [e.seq for e in db.entries(2, 4)] == [2, 4]
    assert [e.seq for e in db.entries(1, limit=2)] == [1, 2]
    assert db.last_seq() == 4


def test_only_committed_or_our_leaders_messages_are_confirmed() -> None:
    """Phase 5: a leftover of an older leader stays on disk but does not count."""
    db = Database(":memory:", "node-a")
    db.insert(entry(1, "m1", epoch=1))  # committed
    db.insert(entry(2, "m2", epoch=1))  # from the old leader, never committed
    db.insert(Entry(3, 2, entry(3, "m3").message, leader_rank=2))  # from our leader
    db.insert(Entry(4, 2, entry(4, "m4").message, leader_rank=3))  # same epoch, other leader
    assert db.confirmed_after(0, 1, (2, 2)) == [1, 3]


def test_the_group_view_and_the_last_leader_survive_a_restart(tmp_path: Path) -> None:
    path = str(tmp_path / "node-a.db")
    db = Database(path, "node-a")
    assert db.load_view() == (0, [])
    members = [
        MemberInfo(node_id=n, rank=r, uuid=f"u{r}", tcp_addr=f"h:{r}", api_port=0)
        for r, n in enumerate(["node-a", "node-b"], start=1)
    ]
    db.save_view(7, members)
    db.save_leader(4, 2)
    db.close()
    db = Database(path, "node-a")
    view_id, loaded = db.load_view()
    assert view_id == 7
    assert [m.node_id for m in loaded] == ["node-a", "node-b"]
    assert {m.status for m in loaded} == {"offline"}  # until we hear from them
    assert (db.load_state().leader_epoch, db.load_state().leader_rank) == (4, 2)


def test_a_phase_4_database_is_upgraded_and_keeps_its_messages(tmp_path: Path) -> None:
    path = str(tmp_path / "old.db")
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE schema_version (version INTEGER NOT NULL);
        INSERT INTO schema_version VALUES (1);
        CREATE TABLE node_state (id INTEGER PRIMARY KEY CHECK (id = 1), node_id TEXT NOT NULL,
          node_uuid TEXT NOT NULL, epoch INTEGER NOT NULL DEFAULT 0,
          committed_seq INTEGER NOT NULL DEFAULT 0, delivered_seq INTEGER NOT NULL DEFAULT 0);
        INSERT INTO node_state VALUES (1, 'node-a', 'my-uuid', 3, 1, 1);
        CREATE TABLE messages (seq INTEGER PRIMARY KEY, epoch INTEGER NOT NULL,
          message_id TEXT NOT NULL UNIQUE, client_id TEXT NOT NULL, username TEXT NOT NULL,
          content TEXT NOT NULL, client_ts REAL);
        INSERT INTO messages VALUES (1, 3, 'm1', 'c', 'bob', 'hey', NULL);
        """
    )
    conn.commit()
    conn.close()
    db = Database(path, "node-a")
    assert db.entries() == [entry(1, "m1", epoch=3)]
    assert db.load_state().node_uuid == "my-uuid"
    assert db.conn.execute("SELECT version FROM schema_version").fetchall() == [(2,)]
