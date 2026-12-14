"""Primary-backup replication with majority commit (R10 to R14, R18; lectures 10 and 13).

The leader of the Bully election is also the **primary** and the **sequencer**.
Every other member of the group view is a **backup** that keeps a full copy of
the chat history in its own SQLite file (R14).

The life of one chat message (blueprint section 7.3):

1. A user types a message on any node. That node keeps it in its outbox and
   sends CLIENT_FORWARD to the leader (or handles it itself if it leads).
2. The leader checks the ``message_id`` (duplicate?), gives it the next number,
   **saves it**, and answers CLIENT_ACK to the node that forwarded it.
3. The leader sends MULTICAST(seq, message) to every member, one TCP send each.
4. Each member **saves it to SQLite first**, then answers ACK (R18). A member
   that notices a gap sends NACK; the leader also resends to members that
   make no progress for 1 s (``messaging/reliable_multicast.py``).
5. When a **majority** of the group view (the leader included) has stored every
   number up to N with no gap, 1..N are committed (R13). The leader sends
   COMMIT(N), and every HEARTBEAT repeats it.
6. Each node delivers committed messages from its hold-back queue, strictly in
   number order (R12, ``messaging/holdback.py``).

Why a majority? Crashed members stay in the view, so the majority never shrinks
by itself. Any two majorities share at least one member, so a committed message
is always on at least one node of any later majority. Phase 5 uses exactly
that when a new leader collects state.

Like ``election/bully.py``, this class has no sockets and no clock: it gets a
``send`` function and the time from the node. So the tests run it on an
in-memory network that loses 20% of all messages (tests/support/fake_chat_net.py).
"""

from __future__ import annotations

import logging
from collections.abc import Callable

from pydantic import BaseModel

from dchat.messaging.holdback import HoldbackQueue
from dchat.messaging.outbox import Outbox
from dchat.messaging.reliable_multicast import AckTracker
from dchat.messaging.sequencer import Sequencer
from dchat.protocol.messages import (
    MAX_RANGE,
    AckPayload,
    ChatMessage,
    ClientAckPayload,
    ClientForwardPayload,
    CommitPayload,
    MessageType,
    MulticastPayload,
    NackPayload,
)
from dchat.storage.database import Database, Entry

SendFn = Callable[[str, MessageType, BaseModel], None]  # (to node_id, type, payload)


def majority(members: int) -> int:
    """How many nodes are a majority of ``members``: 3 -> 2, 4 -> 3, 5 -> 3."""
    return members // 2 + 1


def committed_up_to(stored: list[int], members: int) -> int:
    """The highest N such that a majority of the members hold 1..N.

    ``stored`` has one value per member we know about (unknown members are
    left out, which counts as "has nothing"). Sorted from high to low, the
    value at position ``majority - 1`` is held by at least a majority.
    """
    need = majority(members)
    ranked = sorted(stored, reverse=True)
    return ranked[need - 1] if len(ranked) >= need else 0


class Replicator:
    def __init__(
        self,
        node_id: str,
        db: Database,
        *,
        send: SendFn,
        leader: Callable[[], str | None],
        epoch: Callable[[], int],
        members: Callable[[], list[str]],
        reachable: Callable[[str], bool],
        on_deliver: Callable[[Entry], None],
        retransmit_after: float = 1.0,
        log: logging.LoggerAdapter[logging.Logger] | logging.Logger | None = None,
    ) -> None:
        self.node_id = node_id
        self.db = db
        self._send = send
        self._leader = leader
        self._epoch = epoch
        self._members = members
        self._reachable = reachable
        self._on_deliver = on_deliver
        self.retransmit_after = retransmit_after
        self.log = log or logging.getLogger(f"dchat.replication.{node_id}")

        state = db.load_state()
        self.sequencer = Sequencer(db)
        self.holdback = HoldbackQueue(
            delivered_seq=state.delivered_seq,
            committed_seq=state.committed_seq,
            stored=db.seqs_after(state.delivered_seq),
        )
        self.acks = AckTracker(retransmit_after)
        self.outbox = Outbox(retransmit_after)
        self._next_nack = 0.0
        self._heard_leader_commit = False  # has our current leader told us its committed number?

        # Counters for the tests, the logs and (phase 6) the dashboard.
        self.duplicates_ignored = 0
        self.retransmitted = 0
        self.nacks_sent = 0

    # -- small helpers ----------------------------------------------------------------------
    @property
    def is_leader(self) -> bool:
        return self._leader() == self.node_id

    @property
    def stored_seq(self) -> int:
        return self.holdback.stored_seq

    @property
    def committed_seq(self) -> int:
        return self.holdback.committed_seq

    @property
    def delivered_seq(self) -> int:
        return self.holdback.delivered_seq

    @property
    def caught_up(self) -> bool:
        """We hold every message our leader has committed (used by the ``syncing`` state)."""
        return self._heard_leader_commit and self.stored_seq >= self.committed_seq

    def _others(self) -> list[str]:
        return [m for m in self._members() if m != self.node_id]

    # -- 1. a user sends a message (any node) ---------------------------------------------------
    def submit(self, message: ChatMessage, now: float) -> None:
        """Keep the message until the leader has numbered it, and send it there now."""
        self.outbox.add(message, now)
        self._forward(message, now)

    def _forward(self, message: ChatMessage, now: float) -> None:
        leader = self._leader()
        if leader is None:
            return  # no leader yet; tick() tries again
        if leader == self.node_id:
            self._sequence(message, now)
            self.outbox.done(message.message_id)
        else:
            forward = ClientForwardPayload(**message.model_dump())
            self._send(leader, MessageType.CLIENT_FORWARD, forward)

    def new_leader(self, now: float) -> None:
        """We follow a new leader: send it everything still waiting at once."""
        self._heard_leader_commit = False
        for message in self.outbox.all():
            self._forward(message, now)

    def on_client_ack(self, ack: ClientAckPayload) -> None:
        if ack.status in ("accepted", "duplicate") and self.outbox.done(ack.message_id):
            self.log.debug("CLIENT_ACK %s: number %s", ack.status, ack.seq)
        # "not_leader": keep it; it goes to the right leader on the next resend.

    # -- 2 and 3. the leader numbers and multicasts -------------------------------------------
    def become_leader(self) -> None:
        """We won an election: number on from our own history (phase 5 adds state collection)."""
        self.sequencer.restart()
        self.acks.reset()
        self.log.info(
            "sequencer ready: next number %d (committed up to %d)",
            self.sequencer.last_seq + 1,
            self.committed_seq,
            extra={"event": "sequencer_ready"},
        )

    def on_client_forward(self, sender: str, forward: ClientForwardPayload, now: float) -> None:
        message = ChatMessage(**forward.model_dump())
        if not self.is_leader:
            ack = ClientAckPayload(message_id=message.message_id, status="not_leader")
        else:
            seq, is_new = self._sequence(message, now)
            status = "accepted" if is_new else "duplicate"
            ack = ClientAckPayload(message_id=message.message_id, status=status, seq=seq)
        self._send(sender, MessageType.CLIENT_ACK, ack)

    def _sequence(self, message: ChatMessage, now: float) -> tuple[int, bool]:
        seq, is_new = self.sequencer.number(message, self._epoch())  # saved before any send
        if not is_new:
            self.duplicates_ignored += 1
            self.log.info(
                "duplicate message %s ignored; it already has number %d",
                message.message_id[:8],
                seq,
                extra={"event": "duplicate_ignored"},
            )
            return seq, False
        self.holdback.add(seq)
        self.log.info(
            "numbered #%d: %s from %s",
            seq,
            message.message_id[:8],
            message.username,
            extra={"event": "sequenced", "seq": seq},
        )
        multicast = MulticastPayload(seq=seq, message=message)
        for member in self._others():
            self._send(member, MessageType.MULTICAST, multicast)
            self.acks.sent_new(member, seq, now)
        self._try_commit()  # a group of one commits at once
        return seq, True

    # -- 4. a backup stores, ACKs and NACKs ------------------------------------------------------
    def on_multicast(
        self, sender: str, epoch: int, multicast: MulticastPayload, now: float
    ) -> None:
        if self._store(multicast.seq, epoch, multicast.message):
            ack = AckPayload(seq=multicast.seq, stored_seq=self.stored_seq)
            self._send(sender, MessageType.ACK, ack)  # only after the SQLite commit (R18)
        self._ask_for_gap(now)
        self._deliver()

    def _store(self, seq: int, epoch: int, message: ChatMessage) -> bool:
        """Save a message the leader sent. Returns True if we now hold it under ``seq``."""
        here = self.db.get(seq)
        if here is not None and here.message.message_id == message.message_id:
            self.duplicates_ignored += 1  # a retransmission we already have
            return True
        elsewhere = self.db.seq_of(message.message_id)
        if here is None and elsewhere is None:
            self.db.insert(Entry(seq, epoch, message))
            self.holdback.add(seq)
            return True
        # A different message holds this number, or this message holds another number.
        # A newer leader may replace what an older one sent, but only if it was uncommitted.
        displaced = [e for e in (here, self.db.get(elsewhere) if elsewhere else None) if e]
        if all(e.seq > self.committed_seq and e.epoch < epoch for e in displaced):
            for freed in self.db.replace(Entry(seq, epoch, message)):
                self.holdback.remove(freed)
            self.holdback.remove(seq)
            self.holdback.add(seq)
            self.log.warning(
                "#%d replaced by the newer leader's message (epoch %d)",
                seq,
                epoch,
                extra={"event": "replaced", "seq": seq},
            )
            return True
        self.log.error(
            "#%d from the leader conflicts with a message we hold; kept ours (phase 5 resolves)",
            seq,
            extra={"event": "conflict", "seq": seq},
        )
        return False

    def _ask_for_gap(self, now: float) -> None:
        """Send NACK for the first gap we know of, at most once per ``retransmit_after``."""
        gap = self.holdback.missing(MAX_RANGE)
        leader = self._leader()
        if gap is None or leader is None or leader == self.node_id or now < self._next_nack:
            return
        self._next_nack = now + self.retransmit_after
        self.nacks_sent += 1
        self.log.info(
            "gap: missing #%d to #%d; NACK to %s",
            gap[0],
            gap[1],
            leader,
            extra={"event": "nack_sent"},
        )
        self._send(leader, MessageType.NACK, NackPayload(from_seq=gap[0], to_seq=gap[1]))

    # -- leader: ACK, NACK, retransmission, commit --------------------------------------------
    def on_ack(self, sender: str, stored_seq: int, now: float) -> None:
        """From an ACK or a HEARTBEAT_ACK: ``sender`` holds 1..stored_seq."""
        if self.acks.heard(sender, stored_seq, now):
            self._try_commit()

    def on_nack(self, sender: str, nack: NackPayload) -> None:
        entries = self.db.entries(nack.from_seq, nack.to_seq)
        self.log.info(
            "NACK from %s for #%d to #%d; sending %d again",
            sender,
            nack.from_seq,
            nack.to_seq,
            len(entries),
            extra={"event": "nack_received", "peer": sender},
        )
        self._resend(sender, entries)

    def _resend(self, member: str, entries: list[Entry]) -> None:
        for entry in entries:
            self._send(
                member,
                MessageType.MULTICAST,
                MulticastPayload(seq=entry.seq, message=entry.message),
            )
        self.retransmitted += len(entries)

    def _try_commit(self) -> None:
        members = self._members()
        stored = [self.stored_seq] + [
            self.acks.stored[m] for m in self._others() if m in self.acks.stored
        ]
        up_to = min(committed_up_to(stored, len(members)), self.sequencer.last_seq)
        if not self.holdback.commit(up_to):
            return
        self.db.save_committed(up_to)
        self.log.debug("committed up to #%d", up_to)
        for member in self._others():
            self._send(member, MessageType.COMMIT, CommitPayload(up_to_seq=up_to))
        self._deliver()

    # -- 5 and 6. commit news and delivery (every node) -------------------------------------------
    def on_commit(self, up_to: int, now: float) -> None:
        """From COMMIT or a HEARTBEAT: 1..up_to are on a majority."""
        self._heard_leader_commit = True
        if self.holdback.commit(up_to):
            self.db.save_committed(up_to)
        self._ask_for_gap(now)
        self._deliver()

    def _deliver(self) -> None:
        ready = self.holdback.deliverable()
        for seq in ready:
            entry = self.db.get(seq)
            assert entry is not None, f"#{seq} was in the hold-back queue but not in SQLite"
            self._on_deliver(entry)
        if ready:
            self.db.save_delivered(self.delivered_seq)

    def deliver_saved(self) -> None:
        """At start-up: deliver what was committed and stored before a restart."""
        self._deliver()

    # -- timer ----------------------------------------------------------------------------------
    def tick(self, now: float) -> None:
        for message in self.outbox.due(now):
            self._forward(message, now)
        if self.is_leader:
            last = self.sequencer.last_seq
            for member in self._others():
                if not self._reachable(member):
                    continue
                todo = self.acks.resend_range(member, last, now)
                if todo is not None:
                    self.log.info(
                        "%s has only #%d after %.1f s; sending #%d to #%d again",
                        member,
                        todo[0] - 1,
                        self.retransmit_after,
                        todo[0],
                        todo[1],
                        extra={"event": "retransmit", "peer": member},
                    )
                    self._resend(member, self.db.entries(*todo))
        else:
            self._ask_for_gap(now)
