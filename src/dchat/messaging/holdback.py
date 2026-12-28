"""The hold-back queue: store in any order, deliver in number order (R12, lecture 10).

Messages can arrive out of order or with gaps: a MULTICAST may be lost and
come again later as a retransmission. So a node does not show a message the
moment it arrives. It keeps ("holds back") the stored message until

1. every lower number has been delivered (no gaps, strict number order), and
2. the message is committed: a majority of the group has stored it (R13).

Four numbers describe the queue::

    delivered_seq <= stored_seq,   delivered_seq <= committed_seq

``delivered_seq``  1..delivered_seq have been delivered (shown) here
``stored_seq``     1..stored_seq are all stored here, with no gap (and confirmed, see below)
``committed_seq``  the leader said 1..committed_seq are on a majority
``waiting``        stored numbers above delivered_seq (the queue itself)

Phase 5: only *confirmed* numbers are in the queue: committed ones, and ones our
present leader sent us. When the leader changes, the queue is rebuilt from
SQLite (``Database.confirmed_after``), so a leftover message of an older leader
is never acknowledged or delivered by mistake.

The messages themselves are in SQLite; this class only tracks numbers, so it
has no database, no sockets and no clock, and the tests can drive it directly.
"""

from __future__ import annotations


class HoldbackQueue:
    def __init__(
        self, *, delivered_seq: int = 0, committed_seq: int = 0, stored: list[int] | None = None
    ) -> None:
        self.delivered_seq = delivered_seq
        self.committed_seq = max(committed_seq, delivered_seq)
        self.waiting: set[int] = {s for s in stored or [] if s > delivered_seq}
        self.stored_seq = delivered_seq
        self._advance()

    def has(self, seq: int) -> bool:
        return seq <= self.delivered_seq or seq in self.waiting

    def add(self, seq: int) -> None:
        """A message with this number is now stored here."""
        if seq > self.delivered_seq:
            self.waiting.add(seq)
            self._advance()

    def commit(self, up_to: int) -> bool:
        """The leader says 1..up_to are committed. Returns True if that is news."""
        if up_to <= self.committed_seq:
            return False
        self.committed_seq = up_to
        return True

    def deliverable(self) -> list[int]:
        """Take out every number that may be delivered now, lowest first."""
        top = min(self.committed_seq, self.stored_seq)
        ready = list(range(self.delivered_seq + 1, top + 1))
        for seq in ready:
            self.waiting.discard(seq)
        self.delivered_seq = max(self.delivered_seq, top)
        return ready

    def missing(self, limit: int) -> tuple[int, int] | None:
        """The first gap we know of, as (from_seq, to_seq), at most ``limit`` numbers long.

        We know a number exists when we hold a higher one, or when the leader
        said it is committed. Returns None when nothing is missing.
        """
        known_top = max(self.committed_seq, max(self.waiting, default=0))
        if known_top <= self.stored_seq:
            return None
        start = self.stored_seq + 1
        next_held = min((s for s in self.waiting if s > start), default=known_top + 1)
        end = min(next_held - 1, start + limit - 1)
        return start, end

    def _advance(self) -> None:
        while self.stored_seq + 1 in self.waiting:
            self.stored_seq += 1
