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

``node_state``  exactly one row: our uuid, the highest epoch we have seen, the
                newest leader we have followed (its epoch and rank), and how
                far we have committed and delivered.
``messages``    the replicated, numbered chat history. ``seq`` is the number
                the leader gave the message; ``message_id`` is UNIQUE, so the
                same message can never be stored twice (duplicate detection
                that also survives a restart).

``group_view``  the members we know (phase 5). A node that restarts alone still
                knows how big the group is, so it cannot mistake itself for a
                majority.

Each message carries a *stamp*: the epoch and rank of the leader that last sent
it to us. A new leader compares stamps when it collects state (phase 5,
``replication/recovery.py``).

A message counts as committed when ``seq <= node_state.committed_seq``.
"""

from __future__ import annotations

import sqlite3
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from dchat.protocol.messages import ChatMessage, MemberInfo

SCHEMA_VERSION = 2  # 2 = phase 5: leader stamps and the saved group view

SCHEMA = """
CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL);

CREATE TABLE IF NOT EXISTS node_state (          -- exactly one row
  id             INTEGER PRIMARY KEY CHECK (id = 1),
  node_id        TEXT    NOT NULL,
  node_uuid      TEXT    NOT NULL,               -- created once, kept across restarts
  epoch          INTEGER NOT NULL DEFAULT 0,     -- the highest epoch we have seen
  leader_epoch   INTEGER NOT NULL DEFAULT 0,     -- the newest leader we have followed:
  leader_rank    INTEGER NOT NULL DEFAULT 0,     -- we never follow an older one again
  committed_seq  INTEGER NOT NULL DEFAULT 0,     -- 1..committed_seq are committed
  delivered_seq  INTEGER NOT NULL DEFAULT 0      -- 1..delivered_seq were delivered here
);

CREATE TABLE IF NOT EXISTS messages (            -- the replicated, ordered history
  seq         INTEGER PRIMARY KEY,               -- the sequencer's number: 1, 2, 3 ...
  epoch       INTEGER NOT NULL,                  -- stamp: epoch of the leader that sent it
  leader_rank INTEGER NOT NULL DEFAULT 0,        -- stamp: rank of that leader
  message_id  TEXT    NOT NULL UNIQUE,           -- duplicate detection
  client_id   TEXT    NOT NULL,
  username    TEXT    NOT NULL,
  content     TEXT    NOT NULL,
  client_ts   REAL                               -- shown only, never used for ordering
);

CREATE TABLE IF NOT EXISTS group_view (          -- the members of our newest group view
  node_id     TEXT    PRIMARY KEY,
  node_uuid   TEXT    NOT NULL,
  rank        INTEGER NOT NULL,
  tcp_addr    TEXT    NOT NULL,
  api_port    INTEGER NOT NULL,
  view_id     INTEGER NOT NULL
);
"""


@dataclass(frozen=True)
class Entry:
    """One numbered message as stored in the database."""

    seq: int
    epoch: int
    message: ChatMessage
    leader_rank: int = 0

    @property
    def stamp(self) -> tuple[int, int]:
        """Which leader sent it to us: (epoch, leader rank). A higher stamp is newer."""
        return self.epoch, self.leader_rank


@dataclass(frozen=True)
class NodeState:
    node_uuid: str
    epoch: int
    committed_seq: int
    delivered_seq: int
    leader_epoch: int = 0
    leader_rank: int = 0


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
            self._upgrade_from_phase_4()
            if self.conn.execute("SELECT COUNT(*) FROM schema_version").fetchone()[0] == 0:
                self.conn.execute("INSERT INTO schema_version VALUES (?)", (SCHEMA_VERSION,))
            self.conn.execute(
                "INSERT OR IGNORE INTO node_state (id, node_id, node_uuid) VALUES (1, ?, ?)",
                (node_id, str(uuid.uuid4())),
            )

    def _upgrade_from_phase_4(self) -> None:
        """A database made by phase 4 (schema version 1) lacks three columns; add them."""
        columns = {
            "node_state": ["leader_epoch", "leader_rank"],
            "messages": ["leader_rank"],
        }
        for table, wanted in columns.items():
            have = {row[1] for row in self.conn.execute(f"PRAGMA table_info({table})")}
            for column in wanted:
                if column not in have:
                    self.conn.execute(
                        f"ALTER TABLE {table} ADD COLUMN {column} INTEGER NOT NULL DEFAULT 0"
                    )
        self.conn.execute("UPDATE schema_version SET version = ?", (SCHEMA_VERSION,))

    def _transaction(self) -> _Transaction:
        return _Transaction(self.conn)

    def close(self) -> None:
        self.conn.close()

    # -- node_state -----------------------------------------------------------------------------
    def load_state(self) -> NodeState:
        row = self.conn.execute(
            "SELECT node_uuid, epoch, committed_seq, delivered_seq, leader_epoch, leader_rank"
            " FROM node_state WHERE id = 1"
        ).fetchone()
        return NodeState(*row)

    def save_epoch(self, epoch: int) -> None:
        self._set("epoch", epoch)

    def save_leader(self, epoch: int, rank: int) -> None:
        """Remember the leader we follow now, before we answer it (phase 5).

        After a restart we refuse every leader older than this one. Without that, a
        node could forget it already reported to a new leader and help the old one.
        """
        with self._transaction():
            self.conn.execute(
                "UPDATE node_state SET leader_epoch = ?, leader_rank = ? WHERE id = 1",
                (epoch, rank),
            )

    def save_committed(self, seq: int) -> None:
        self._set("committed_seq", seq)

    def save_delivered(self, seq: int) -> None:
        self._set("delivered_seq", seq)

    def _set(self, column: str, value: int) -> None:
        # ``column`` is always one of the three names above, never user input.
        with self._transaction():
            self.conn.execute(f"UPDATE node_state SET {column} = ? WHERE id = 1", (value,))

    # -- group view (phase 5) -------------------------------------------------------------------
    def save_view(self, view_id: int, members: Iterable[MemberInfo]) -> None:
        with self._transaction():
            self.conn.execute("DELETE FROM group_view")
            self.conn.executemany(
                "INSERT INTO group_view VALUES (?, ?, ?, ?, ?, ?)",
                [(m.node_id, m.uuid, m.rank, m.tcp_addr, m.api_port, view_id) for m in members],
            )

    def load_view(self) -> tuple[int, list[MemberInfo]]:
        """(view number, members). Everyone starts as offline until we hear from them."""
        rows = self.conn.execute(
            "SELECT node_id, node_uuid, rank, tcp_addr, api_port, view_id FROM group_view"
        ).fetchall()
        members = [
            MemberInfo(
                node_id=r[0], uuid=r[1], rank=r[2], tcp_addr=r[3], api_port=r[4], status="offline"
            )
            for r in rows
        ]
        return max((r[5] for r in rows), default=0), members

    # -- messages -------------------------------------------------------------------------------
    def insert(self, entry: Entry) -> None:
        """Save one numbered message. The caller has checked that seq and message_id are new."""
        with self._transaction():
            self._insert(entry)

    def replace(self, entries: Iterable[Entry]) -> None:
        """Save messages, each in place of whatever holds its seq or its message_id.

        All in ONE transaction. Used when a newer leader's messages replace
        uncommitted ones from an older leader. The caller has checked that nothing
        committed is replaced.
        """
        with self._transaction():
            for entry in entries:
                self.conn.execute(
                    "DELETE FROM messages WHERE seq = ? OR message_id = ?",
                    (entry.seq, entry.message.message_id),
                )
                self._insert(entry)

    def replace_after(self, seq: int, entries: Iterable[Entry]) -> None:
        """New leader (phase 5): everything after ``seq`` becomes exactly ``entries``."""
        with self._transaction():
            self.conn.execute("DELETE FROM messages WHERE seq > ?", (seq,))
            for entry in entries:
                self._insert(entry)

    def _insert(self, entry: Entry) -> None:
        m = entry.message
        self.conn.execute(
            "INSERT INTO messages"
            " (seq, epoch, leader_rank, message_id, client_id, username, content, client_ts)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (entry.seq, entry.epoch, entry.leader_rank)
            + (m.message_id, m.client_id, m.username, m.content, m.client_ts),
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

    def entries(self, from_seq: int = 1, to_seq: int | None = None, limit: int = -1) -> list[Entry]:
        """Stored messages with from_seq <= seq <= to_seq, in number order (-1 = no limit)."""
        top = to_seq if to_seq is not None else 2**62
        rows = self.conn.execute(
            _SELECT + " WHERE seq BETWEEN ? AND ? ORDER BY seq LIMIT ?", (from_seq, top, limit)
        ).fetchall()
        return [_entry(row) for row in rows]

    def confirmed_after(self, seq: int, committed: int, stamp: tuple[int, int]) -> list[int]:
        """Stored numbers above ``seq`` that we may count as "we have it", in order.

        Those are the committed ones, and the ones the leader with this ``stamp`` sent
        us. Anything else is left over from an older leader: it stays on disk (the
        next new leader may need it) but it does not count until our leader confirms it.
        """
        rows = self.conn.execute(
            "SELECT seq FROM messages WHERE seq > ?"
            " AND (seq <= ? OR (epoch = ? AND leader_rank = ?)) ORDER BY seq",
            (seq, committed, *stamp),
        )
        return [int(row[0]) for row in rows]

    def last_seq(self) -> int:
        """The highest stored number, 0 if there are no messages."""
        row = self.conn.execute("SELECT MAX(seq) FROM messages").fetchone()
        return int(row[0] or 0)


_SELECT = (
    "SELECT seq, epoch, leader_rank, message_id, client_id, username, content, client_ts"
    " FROM messages"
)


def _entry(row: tuple[int, int, int, str, str, str, str, float | None]) -> Entry:
    seq, epoch, leader_rank, message_id, client_id, username, content, client_ts = row
    message = ChatMessage(
        message_id=message_id,
        client_id=client_id,
        username=username,
        content=content,
        client_ts=client_ts,
    )
    return Entry(seq, epoch, message, leader_rank)


class _Transaction:
    """``with db._transaction():`` runs the block as one transaction (all or nothing)."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    def __enter__(self) -> None:
        self.conn.execute("BEGIN IMMEDIATE")

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.conn.execute("COMMIT" if exc_type is None else "ROLLBACK")
