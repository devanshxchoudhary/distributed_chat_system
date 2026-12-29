"""A new leader collects the group's state before it numbers anything (R15; lectures 13, 14).

The problem: the old leader may have crashed in the middle of a message. Number
105 may already be on a majority (then some user has seen it, and it must keep
its number) while the new leader itself has never heard of it.

The solution (blueprint section 7.2):

1. The new leader sends STATE_QUERY to every node it can reach.
2. Each one answers STATE_REPORT: what it has on disk after the numbers the
   leader already knows to be committed.
3. The leader waits for reports from a **majority of the group view**, itself
   included. A committed message is on a majority, and two majorities always
   share a member, so at least one report contains it.
4. ``choose_history`` merges the reports. If two nodes hold different messages
   under one number, the one with the newer **stamp** (epoch, leader rank) wins.
5. The leader saves the result under its own stamp, sends it to everybody with
   the old numbers, and only then numbers new messages after the highest one.

This file has no sockets and no clock. ``primary_backup.py`` sends the messages.
"""

from __future__ import annotations

from collections.abc import Iterable
from itertools import count

from dchat.protocol.messages import MAX_BATCH, MemberInfo, StateReportPayload
from dchat.storage.database import Entry

MAX_BATCH_BYTES = 500_000  # keeps one batch well below the 1 MiB frame limit


def batch(entries: list[Entry]) -> tuple[list[Entry], bool]:
    """The first entries that fit into one message, and whether some were left out."""
    size = 0
    for index, entry in enumerate(entries):
        size += len(entry.message.model_dump_json().encode()) + 100  # 100 for the other fields
        if index >= MAX_BATCH or (index > 0 and size > MAX_BATCH_BYTES):
            return entries[:index], True
    return entries, False


def choose_history(base: int, found: Iterable[Entry]) -> list[Entry]:
    """Merge everything the reports contain into one history after number ``base``.

    * Two messages under one number: the newer stamp wins.
    * One message under two numbers: only the newer one counts.
    * At the first number nobody holds, the history ends. A number is only ever
      committed together with every number below it, so nothing after a hole can
      have been committed, and nobody has seen it.
    """
    by_seq: dict[int, Entry] = {}
    newest_of: dict[str, Entry] = {}  # message_id -> its newest entry
    for entry in found:
        if entry.seq not in by_seq or entry.stamp > by_seq[entry.seq].stamp:
            by_seq[entry.seq] = entry
        known = newest_of.get(entry.message.message_id)
        if known is None or entry.stamp > known.stamp:
            newest_of[entry.message.message_id] = entry
    history: list[Entry] = []
    for seq in count(base + 1):
        chosen = by_seq.get(seq)
        if chosen is None or newest_of[chosen.message.message_id].seq != seq:
            return history
        history.append(chosen)
    raise AssertionError("unreachable: count() never ends")


class StateCollector:
    """The reports a new leader has received so far."""

    def __init__(self, base: int, now: float) -> None:
        self.base = base  # we hold 1..base and know they are committed
        self.started = now
        self.entries: list[Entry] = []
        self.committed: dict[str, int] = {}  # node -> committed_seq, once its report is complete
        self.members: dict[str, MemberInfo] = {}  # everybody any report mentioned
        self._next: dict[str, int] = {}  # node -> the next number we need from it

    def next_seq(self, node_id: str) -> int:
        """Where the next STATE_QUERY to this node starts (a long report comes in batches)."""
        return self._next.get(node_id, self.base + 1)

    def add(self, node_id: str, report: StateReportPayload) -> bool:
        """Take in one STATE_REPORT. Returns True if this node must be asked for more."""
        if node_id in self.committed or report.from_seq != self.next_seq(node_id):
            return False  # a repeated answer; we have this batch already
        self.entries += [Entry(e.seq, e.epoch, e.message, e.leader_rank) for e in report.entries]
        for member in report.members:
            self.members.setdefault(member.node_id, member)
        if report.more and report.entries:
            self._next[node_id] = report.entries[-1].seq + 1
            return True
        self.committed[node_id] = report.committed_seq
        return False
