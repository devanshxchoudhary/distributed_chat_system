"""Bully leader election with epochs (R7, R8, R9; lecture 12, Garcia-Molina 1982).

Every node has a fixed ``rank`` from its config. The highest rank that is
alive becomes leader. Three messages do the work:

``ELECTION``     "I think the leader is gone." Sent to every peer with a HIGHER rank.
``ANSWER``       "I am alive and higher than you; I take over from here."
``COORDINATOR``  "I am the leader now, in epoch N." Sent by the winner to everyone.

How one election runs on one node (blueprint section 7.1):

1. Something starts it: the leader is silent for 2 s, discovery found no
   leader, or this node has just synced with a lower-ranked leader.
2. Send ELECTION to every connected higher-ranked peer. Phase ``electing``.
3. No ANSWER within 1 s: nobody higher is alive, so we win. The epoch goes
   up by one and is saved, and COORDINATOR goes to every peer.
4. An ANSWER came: someone higher takes over. Phase ``waiting``. If its
   COORDINATOR does not arrive within 3 s, start again from step 2.

Epochs (R9). Every leader has an epoch number. A winner takes the highest
epoch it has ever seen plus one, so each new leader has a newer epoch than
the last one. Two leaders cut off from each other could still pick the same
number, so an epoch is compared together with the leader's rank:
``(epoch, rank)``. A message claiming leadership with an older pair than the
leader we follow is ignored. That is how a deposed leader that wakes up again
is stopped from interfering.

This file has no sockets and no clock. It gets a ``send`` function and a
``peers`` function from the node, and the time as an argument, so the tests
can run whole elections in memory (tests/election/test_bully.py).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Literal

from pydantic import BaseModel

from dchat.protocol.messages import (
    AnswerPayload,
    CoordinatorPayload,
    ElectionPayload,
    MessageType,
)

Phase = Literal["idle", "electing", "waiting"]
ClaimResult = Literal["old", "lower", "same", "new"]

SendFn = Callable[[str, MessageType, BaseModel], None]  # (to node_id, type, payload)
PeersFn = Callable[[], dict[str, int]]  # node_id -> rank of every peer we can talk to now


def is_newer(epoch: int, rank: int, than_epoch: int, than_rank: int) -> bool:
    """Is leader ``(epoch, rank)`` newer than ``(than_epoch, than_rank)``?

    The epoch decides; the rank only breaks a tie between two leaders that
    picked the same epoch number on two sides of a network split.
    """
    return (epoch, rank) > (than_epoch, than_rank)


class Bully:
    def __init__(
        self,
        node_id: str,
        rank: int,
        *,
        send: SendFn,
        peers: PeersFn,
        answer_timeout: float = 1.0,
        coordinator_timeout: float = 3.0,
        log: logging.LoggerAdapter[logging.Logger] | logging.Logger | None = None,
        save_epoch: Callable[[int], None] | None = None,
        save_leader: Callable[[int, int], None] | None = None,
    ) -> None:
        self.node_id = node_id
        self.rank = rank
        self._send = send
        self._peers = peers
        self.answer_timeout = answer_timeout
        self.coordinator_timeout = coordinator_timeout
        self.log = log or logging.getLogger(f"dchat.bully.{node_id}")
        self._save_epoch = save_epoch or (lambda epoch: None)  # phase 4: SQLite
        self._save_leader = save_leader or (lambda epoch, rank: None)  # phase 5: SQLite

        self.phase: Phase = "idle"
        self.leader_id: str | None = None  # the leader we follow (or ourselves)
        self.leader_rank = 0
        self.epoch = 0  # the epoch of that leader
        self.highest_epoch_seen = 0  # the newest epoch any message has shown us
        self._deadline = 0.0  # when the current phase times out
        self.elections_started = 0  # for the dashboard and the tests

    @property
    def is_leader(self) -> bool:
        return self.leader_id == self.node_id

    def restore(self, epoch: int, leader_rank: int, highest_epoch_seen: int) -> None:
        """After a restart (phase 5): what we knew before, read from SQLite.

        We do not follow anybody yet, but we refuse leaders older than the last one we
        followed. That leader itself (the same epoch and rank) is accepted again.
        """
        self.epoch, self.leader_rank = epoch, leader_rank
        self.highest_epoch_seen = highest_epoch_seen

    # -- starting an election -------------------------------------------------------------------
    def start_election(self, now: float, why: str) -> None:
        """Step 2: send ELECTION to every higher-ranked peer and wait for an ANSWER."""
        higher = sorted(n for n, r in self._peers().items() if r > self.rank)
        self.elections_started += 1
        self.phase = "electing"
        self._deadline = now + self.answer_timeout
        self.log.info(
            "starting an election (%s); ELECTION to %s",
            why,
            ", ".join(higher) or "nobody (no higher rank is reachable)",
            extra={"event": "election_started"},
        )
        for node_id in higher:
            self._send(node_id, MessageType.ELECTION, ElectionPayload(rank=self.rank))

    # -- the three messages ---------------------------------------------------------------------
    def on_election(
        self, now: float, sender: str, sender_rank: int, *, may_start: bool = True
    ) -> None:
        """A lower-ranked node is holding an election. We are alive, so we say so.

        ``may_start`` is False while the node is still syncing with a live leader: it
        answers, but does not start its own election before it is in sync (R8). If
        that leader really is gone, the node's own 2 s leader time-out starts one.
        """
        if sender_rank >= self.rank:
            # Only lower ranks send ELECTION to us; anything else is a config mistake.
            self.log.warning("ELECTION from %s with rank %d >= ours; ignored", sender, sender_rank)
            return
        self.log.info(
            "ELECTION from %s (rank %d); sending ANSWER",
            sender,
            sender_rank,
            extra={"event": "election_received", "peer": sender},
        )
        self._send(sender, MessageType.ANSWER, AnswerPayload(rank=self.rank))
        if self.is_leader and self.phase == "idle" and self.highest_epoch_seen > self.epoch:
            # Somebody was elected after us and is gone again, so the asker refuses our old
            # epoch. Win again with a newer one instead of repeating the old one (phase 5).
            self.start_election(now, f"epoch {self.highest_epoch_seen} was used after ours")
        elif self.is_leader:
            # We already lead: tell it again instead of holding a new election.
            self._send(sender, MessageType.COORDINATOR, CoordinatorPayload(rank=self.rank))
        elif self.phase == "idle" and may_start:
            self.start_election(now, f"ELECTION from {sender}")

    def on_answer(self, now: float, sender: str) -> None:
        """A higher-ranked node is alive and takes over. Wait for its COORDINATOR."""
        if self.phase != "electing":
            return  # a late ANSWER; nothing to do
        self.log.info(
            "ANSWER from %s; waiting up to %.1f s for its COORDINATOR",
            sender,
            self.coordinator_timeout,
            extra={"event": "answer_received", "peer": sender},
        )
        self.phase = "waiting"
        self._deadline = now + self.coordinator_timeout

    def on_claim(
        self, sender: str, sender_rank: int, epoch: int, *, coordinator: bool
    ) -> ClaimResult:
        """``sender`` says it leads in ``epoch``: a COORDINATOR, or a HEARTBEAT.

        Returns ``"old"`` (ignored: older than the leader we follow), ``"lower"``
        (ignored: a lower rank, while our own election runs), ``"same"`` (the
        leader we already follow) or ``"new"`` (we follow ``sender`` now).
        """
        self.saw_epoch(epoch)
        if sender == self.leader_id and epoch == self.epoch:
            if coordinator and sender_rank > self.rank:
                # Our leader answered our ELECTION with COORDINATOR again: it is alive and
                # higher than us, so our election is over. (A HEARTBEAT does not end an
                # election: the election always runs to the end, as in the lecture.)
                self.phase = "idle"
            return "same"
        if self.phase != "idle" and sender_rank < self.rank:
            # We are alive, higher, and already electing: we will win with an epoch above
            # this one (we just saw it), and everyone then follows us. That is Bully.
            return "lower"
        back_again = self.leader_id is None and (epoch, sender_rank) == (
            self.epoch,
            self.leader_rank,
        )  # we restarted, and the leader we followed before is still there
        if not back_again and not is_newer(epoch, sender_rank, self.epoch, self.leader_rank):
            return "old"
        self.leader_id, self.leader_rank, self.epoch = sender, sender_rank, epoch
        self._save_leader(epoch, sender_rank)  # on disk before we answer it
        self.phase = "idle"
        return "new"

    def saw_epoch(self, epoch: int) -> None:
        """Remember the newest epoch any message showed us, so our next epoch is above it.

        It is also saved (in SQLite), so after a restart we still never pick an old number.
        """
        if epoch > self.highest_epoch_seen:
            self.highest_epoch_seen = epoch
            self._save_epoch(epoch)

    # -- time-outs ------------------------------------------------------------------------------
    def tick(self, now: float) -> bool:
        """Check the time-outs. Returns True if this node has just won the election."""
        if self.phase == "electing" and now >= self._deadline:
            self._win()
            return True
        if self.phase == "waiting" and now >= self._deadline:
            self.start_election(now, f"no COORDINATOR within {self.coordinator_timeout:.1f} s")
        return False

    def _win(self) -> None:
        """Step 3: nobody higher answered. New epoch, and COORDINATOR to everyone."""
        self.epoch = max(self.epoch, self.highest_epoch_seen) + 1
        self.saw_epoch(self.epoch)  # saved to disk before anyone hears of it
        self.leader_id, self.leader_rank = self.node_id, self.rank
        self._save_leader(self.epoch, self.rank)
        self.phase = "idle"
        peers = sorted(self._peers())
        self.log.info(
            "no higher rank answered: we are the leader, epoch %d; COORDINATOR to %s",
            self.epoch,
            ", ".join(peers) or "nobody yet",
            extra={"event": "election_won"},
        )
        for node_id in peers:
            self._send(node_id, MessageType.COORDINATOR, CoordinatorPayload(rank=self.rank))
