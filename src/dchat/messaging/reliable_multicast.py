"""Reliable multicast, the leader's side: who has what, and what to send again (R11, lecture 10).

The leader sends every MULTICAST over TCP to each member one by one (lecture
10 builds multicast out of one-to-one sends). Messages can still get lost, for
example while a connection is being re-established. Four mechanisms make sure
every member gets every message exactly once:

1. **ACK.** A member that has saved a message answers ACK. The ACK also says
   how far the member has everything with no gap (``stored_seq``), and so
   does every HEARTBEAT_ACK. That way one lost ACK is repaired by the next.
2. **Retransmission.** If a member is behind and has made no progress for
   1 s (``retransmit_ms``), the leader sends the missing messages again,
   at most ``WINDOW`` of them at a time.
3. **NACK.** A member that notices a gap (it got #45 but not #44, or a
   HEARTBEAT says #44 is committed) asks for it at once with NACK(44, 44).
4. **Duplicate detection.** Retransmissions mean a member can get a number
   twice. It keeps one copy (same number, same message_id) and ACKs again.

This class is the bookkeeping for 1 and 2. It has no sockets and no clock.
"""

from __future__ import annotations

WINDOW = 100  # resend at most this many messages to one member per round


class AckTracker:
    def __init__(self, retransmit_after: float) -> None:
        self.retransmit_after = retransmit_after
        self.stored: dict[str, int] = {}  # member -> it has 1..n with no gap
        self._waiting_since: dict[str, float] = {}  # member -> last progress (or resend)
        self._window_end: dict[str, int] = {}  # member -> last number of the batch we resent

    def reset(self) -> None:
        """A new leader starts with no knowledge of its members."""
        self.stored.clear()
        self._waiting_since.clear()
        self._window_end.clear()

    def forget(self, member: str) -> None:
        """The member has just (re)connected; it tells us itself how far it is."""
        self.stored.pop(member, None)
        self._waiting_since.pop(member, None)
        self._window_end.pop(member, None)

    def heard(self, member: str, stored_seq: int, now: float) -> bool:
        """A member reported ``stored_seq`` (in an ACK or HEARTBEAT_ACK). True if it is news."""
        old = self.stored.get(member)
        if old is not None and stored_seq <= old:
            return False
        self.stored[member] = stored_seq
        self._waiting_since[member] = now
        return True

    def sent_new(self, member: str, seq: int, now: float) -> None:
        """We multicast the new number ``seq``. If the member was up to date, start its timer."""
        if self.stored.get(member) == seq - 1:
            self._waiting_since[member] = now

    def resend_range(self, member: str, last_seq: int, now: float) -> tuple[int, int] | None:
        """Which numbers to send ``member`` again now, as (from_seq, to_seq), or None.

        Only for a member that has told us where it stands, is behind, and has
        made no progress for ``retransmit_after`` seconds.
        """
        have = self.stored.get(member)
        if have is None or have >= last_seq:
            return None
        if now - self._waiting_since.get(member, now) < self.retransmit_after:
            return None
        return self._window(member, have, last_seq, now)

    def fetching(self, member: str, now: float) -> None:
        """The member fetches batches itself (SYNC_REQUEST), so do not resend to it as well."""
        self._window_end.pop(member, None)
        self._waiting_since[member] = now

    def first_window(self, member: str, last_seq: int, now: float) -> tuple[int, int]:
        """A new leader sends the first batch a member may be missing without waiting 1 s."""
        return self._window(member, self.stored.get(member, 0), last_seq, now)

    def next_window(self, member: str, last_seq: int, now: float) -> tuple[int, int] | None:
        """The member has acknowledged a whole resent batch: the next batch, at once."""
        have = self.stored.get(member, 0)
        end = self._window_end.get(member)
        if end is None or have < end:
            return None
        del self._window_end[member]
        return self._window(member, have, last_seq, now) if have < last_seq else None

    def _window(self, member: str, have: int, last_seq: int, now: float) -> tuple[int, int]:
        end = min(last_seq, have + WINDOW)
        self._waiting_since[member] = now
        self._window_end[member] = end
        return have + 1, end
