"""One SQLite file per node (R1, R18; blueprint section 8).

Every node has its OWN database file (``db_path`` in its TOML config). The
files are never shared over the network: the nodes copy messages to each
other with our own protocol (MULTICAST), and each node saves its copy here.

SQLite is ordinary infrastructure, not a distributed algorithm. We use the
``sqlite3`` module of the Python standard library.

Two settings make "saved" really mean saved (R18):

* ``journal_mode=WAL``: a crash in the middle of a write never corrupts the file.
* ``synchronous=FULL``: a write is on the disk before ``commit()`` returns.
  So when we send an ACK, the message survives even ``kill -9`` or a power cut.

Tables:

``node_state``  exactly one row: our uuid, the highest epoch we have seen,
                and how far we have committed and delivered.
``messages``    the replicated, numbered chat history. ``seq`` is the number
                the leader gave the message; ``message_id`` is UNIQUE, so the
                same message can never be stored twice (duplicate detection
                that also survives a restart).

A message counts as committed when ``seq <= node_state.committed_seq``.
"""

from __future__ import annotations

import sqlite3
import uuid
from dataclasses import dataclass
from pathlib import Path

from dchat.protocol.messages import ChatMessage

SCHEMA_VERSION = 1

SCHEMA = """
CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL);

CREATE TABLE IF NOT EXISTS node_state (          -- exactly one row
  id             INTEGER PRIMARY KEY CHECK (id = 1),
  node_id        TEXT    NOT NULL,
  node_uuid      TEXT    NOT NULL,               -- created once, kept across restarts
  epoch          INTEGER NOT NULL DEFAULT 0,     -- the highest epoch we have seen
  committed_seq  INTEGER NOT NULL DEFAULT 0,     -- 1..committed_seq are committed
  delivered_seq  INTEGER NOT NULL DEFAULT 0      -- 1..delivered_seq were delivered here
);

CREATE TABLE IF NOT EXISTS messages (            -- the replicated, ordered history
  seq         INTEGER PRIMARY KEY,               -- the sequencer's number: 1, 2, 3 ...
  epoch       INTEGER NOT NULL,                  -- epoch of the leader that sent it to us
  message_id  TEXT    NOT NULL UNIQUE,           -- duplicate detection
  client_id   TEXT    NOT NULL,
  username    TEXT    NOT NULL,
  content     TEXT    NOT NULL,
  client_ts   REAL                               -- shown only, never used for ordering
);
"""


@dataclass(frozen=True)
class Entry:
    """One numbered message as stored in the database."""

    seq: int
    epoch: int
    message: ChatMessage


@dataclass(frozen=True)
class NodeState:
    node_uuid: str
    epoch: int
    committed_seq: int
    delivered_seq: int


class Database:
    def __init__(self, path: str, node_id: str) -> None:
        """Open (or create) the node's database. ``":memory:"`` is for tests."""
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.conn = sqlite3.connect(path, isolation_level=None)  # we BEGIN/COMMIT ourselves
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self._create_tables(node_id)

    def _create_tables(self, node_id: str) -> None:
        """Create the tables on first start; on later starts this changes nothing."""
        with self._transaction():
            for statement in SCHEMA.split(";"):
                if statement.strip():
                    self.conn.execute(statement)
            if self.conn.execute("SELECT COUNT(*) FROM schema_version").fetchone()[0] == 0:
                self.conn.execute("INSERT INTO schema_version VALUES (?)", (SCHEMA_VERSION,))
            self.conn.execute(
                "INSERT OR IGNORE INTO node_state (id, node_id, node_uuid) VALUES (1, ?, ?)",
                (node_id, str(uuid.uuid4())),
            )

    def _transaction(self) -> _Transaction:
        return _Transaction(self.conn)

    def close(self) -> None:
        self.conn.close()

    # -- node_state -----------------------------------------------------------------------------
    def load_state(self) -> NodeState:
        row = self.conn.execute(
            "SELECT node_uuid, epoch, committed_seq, delivered_seq FROM node_state WHERE id = 1"
        ).fetchone()
        return NodeState(row[0], row[1], row[2], row[3])

    def save_epoch(self, epoch: int) -> None:
        self._set("epoch", epoch)

    def save_committed(self, seq: int) -> None:
        self._set("committed_seq", seq)

    def save_delivered(self, seq: int) -> None:
        self._set("delivered_seq", seq)

    def _set(self, column: str, value: int) -> None:
        # ``column`` is always one of the three names above, never user input.
        with self._transaction():
            self.conn.execute(f"UPDATE node_state SET {column} = ? WHERE id = 1", (value,))

    # -- messages -------------------------------------------------------------------------------
    def insert(self, entry: Entry) -> None:
        """Save one numbered message. The caller has checked that seq and message_id are new."""
        with self._transaction():
            self._insert(entry)

    def replace(self, entry: Entry) -> list[int]:
        """Put ``entry`` in place of whatever holds its seq or its message_id, in ONE transaction.

        Used when a newer leader's message must replace an uncommitted one from an
        older epoch. Returns the other seq numbers that were freed (now empty).
        """
        with self._transaction():
            freed = [
                row[0]
                for row in self.conn.execute(
                    "SELECT seq FROM messages WHERE message_id = ? AND seq != ?",
                    (entry.message.message_id, entry.seq),
                )
            ]
            self.conn.execute(
                "DELETE FROM messages WHERE seq = ? OR message_id = ?",
                (entry.seq, entry.message.message_id),
            )
            self._insert(entry)
        return freed

    def _insert(self, entry: Entry) -> None:
        m = entry.message
        self.conn.execute(
            "INSERT INTO messages (seq, epoch, message_id, client_id, username, content, client_ts)"
            " VALUES (?, ?, ?, ?, ?, ?, ?)",
            (entry.seq, entry.epoch, m.message_id, m.client_id, m.username, m.content, m.client_ts),
        )

    def get(self, seq: int) -> Entry | None:
        row = self.conn.execute(_SELECT + " WHERE seq = ?", (seq,)).fetchone()
        return _entry(row) if row else None

    def seq_of(self, message_id: str) -> int | None:
        """The number a message_id is stored under, or None. This is the duplicate check."""
        row = self.conn.execute(
            "SELECT seq FROM messages WHERE message_id = ?", (message_id,)
        ).fetchone()
        return int(row[0]) if row else None

    def entries(self, from_seq: int = 1, to_seq: int | None = None) -> list[Entry]:
        """Stored messages with from_seq <= seq <= to_seq, in number order."""
        top = to_seq if to_seq is not None else 2**62
        rows = self.conn.execute(
            _SELECT + " WHERE seq BETWEEN ? AND ? ORDER BY seq", (from_seq, top)
        ).fetchall()
        return [_entry(row) for row in rows]

    def seqs_after(self, seq: int) -> list[int]:
        """Every stored number above ``seq``, in order (used to rebuild the hold-back queue)."""
        rows = self.conn.execute("SELECT seq FROM messages WHERE seq > ? ORDER BY seq", (seq,))
        return [int(row[0]) for row in rows]

    def last_seq(self) -> int:
        """The highest stored number, 0 if there are no messages."""
        row = self.conn.execute("SELECT MAX(seq) FROM messages").fetchone()
        return int(row[0] or 0)


_SELECT = "SELECT seq, epoch, message_id, client_id, username, content, client_ts FROM messages"


def _entry(row: tuple[int, int, str, str, str, str, float | None]) -> Entry:
    seq, epoch, message_id, client_id, username, content, client_ts = row
    message = ChatMessage(
        message_id=message_id,
        client_id=client_id,
        username=username,
        content=content,
        client_ts=client_ts,
    )
    return Entry(seq, epoch, message)


class _Transaction:
    """``with db._transaction():`` runs the block as one transaction (all or nothing)."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    def __enter__(self) -> None:
        self.conn.execute("BEGIN IMMEDIATE")

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.conn.execute("COMMIT" if exc_type is None else "ROLLBACK")
