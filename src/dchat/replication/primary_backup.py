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
is always on at least one node of any later majority.

Phase 5 adds what happens around a crash or a network split:

* **A new leader first collects the group's state** (STATE_QUERY, STATE_REPORT,
  see ``replication/recovery.py``) and only then numbers new messages (R15).
* **A node that comes back** fetches what it missed in batches with
  SYNC_REQUEST and SYNC_RESPONSE (R16).
* **A leader that hears from no majority for 2 s stops numbering** and answers
  ``no_majority`` (R17). The messages wait in their sender's outbox.
* **Only confirmed messages count.** After a leader change, a message left over
  from an older leader is not acknowledged, counted or delivered until the new
  leader has sent it again.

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
    MAX_BATCH,
    MAX_RANGE,
    AckPayload,
    ChatMessage,
    ClientAckPayload,
    ClientForwardPayload,
    CommitPayload,
    MemberInfo,
    MessageType,
    MulticastPayload,
    NackPayload,
    StateQueryPayload,
    StateReportPayload,
    StoredMessage,
    SyncRequestPayload,
    SyncResponsePayload,
)
from dchat.replication.recovery import StateCollector, batch, choose_history
from dchat.storage.database import Database, Entry

MAX_EARLY = 1000  # messages a new leader keeps for the moment its state collection is done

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
        stamp: Callable[[], tuple[int, int]],
        members: Callable[[], list[str]],
        reachable: Callable[[str], bool],
        on_deliver: Callable[[Entry], None],
        connected: Callable[[], list[str]] = list,
        known_members: Callable[[], list[MemberInfo]] = list,
        on_recovered: Callable[[list[MemberInfo], float], None] = lambda members, now: None,
        on_answer: Callable[[str, str], None] = lambda message_id, status: None,
        retransmit_after: float = 1.0,
        majority_timeout: float = 2.0,
        log: logging.LoggerAdapter[logging.Logger] | logging.Logger | None = None,
    ) -> None:
        self.node_id = node_id
        self.db = db
        self._send = send
        self._leader = leader
        self._stamp = stamp  # (epoch, rank) of the leader we follow
        self._members = members
        self._reachable = reachable
        self._on_deliver = on_deliver
        self._connected = connected  # every node we have a connection with, member or not
        self._known_members = known_members  # goes into our STATE_REPORT
        self._on_answer = on_answer  # (message_id, status): what the sender's browser is told
        self._on_recovered = on_recovered  # tells the node who is in the group, then we number
        self.retransmit_after = retransmit_after
        self.majority_timeout = majority_timeout
        self.log = log or logging.getLogger(f"dchat.replication.{node_id}")

        self.sequencer = Sequencer(db)
        self.holdback = HoldbackQueue()
        self._rebuild_holdback()
        self.acks = AckTracker(retransmit_after)
        self.outbox = Outbox(retransmit_after)
        self._next_nack = 0.0
        self._heard_leader_commit = False  # has our current leader told us its committed number?

        # Phase 5: recovery and the majority rule.
        self.catching_up = True  # True until we hold all our leader has committed
        self._next_sync = 0.0
        self.collector: StateCollector | None = None  # not None: new leader, still collecting
        self._next_query = 0.0
        self._early: dict[str, tuple[str, ClientForwardPayload]] = {}  # came while collecting
        self._last_answer: dict[str, float] = {}  # member -> when it last confirmed us as leader
        self._majority_lost = False  # only for logging the change once

        # Counters for the tests, the logs and the dashboard.
        self.duplicates_ignored = 0
        self.retransmitted = 0
        self.nacks_sent = 0
        self.conflicts = 0  # must stay 0: two committed messages under one number
        self.synced_by_batch = 0  # messages received in SYNC_RESPONSEs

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

    def has_majority(self, now: float) -> bool:
        """Leader: did a majority (we included) answer us within the last 2 s? (R17)"""
        fresh = [m for m in self._others() if m in self._last_answer]
        alive = [m for m in fresh if now - self._last_answer[m] <= self.majority_timeout]
        return len(alive) + 1 >= majority(len(self._members()))

    def may_number(self, now: float) -> bool:
        """The two safety rules: state collected (R15), and a majority still with us (R17)."""
        return self.is_leader and self.collector is None and self.has_majority(now)

    def _rebuild_holdback(self) -> None:
        """Start the queue again from SQLite with only the confirmed messages in it."""
        state = self.db.load_state()
        confirmed = self.db.confirmed_after(state.delivered_seq, state.committed_seq, self._stamp())
        self.holdback = HoldbackQueue(
            delivered_seq=state.delivered_seq,
            committed_seq=max(state.committed_seq, self.holdback.committed_seq),
            stored=confirmed,
        )

    def _save_committed(self) -> None:
        """Only what we really hold: a number we still miss must not look committed on disk."""
        self.db.save_committed(min(self.committed_seq, self.stored_seq))

    def _others(self) -> list[str]:
        return [m for m in self._members() if m != self.node_id]

    # -- 1. a user sends a message (any node) ---------------------------------------------------
    def submit(self, message: ChatMessage, now: float) -> None:
        """Keep the message until it is delivered here, and send it to the leader now.

        A browser that lost its node sends its unconfirmed messages again. If we have
        delivered one already, there is nothing left to do: the browser gets it by its number.
        """
        seq = self.db.seq_of(message.message_id)
        if seq is not None and seq <= self.delivered_seq:
            self.duplicates_ignored += 1
            self._on_answer(message.message_id, "duplicate")
            return
        self.outbox.add(message, now)
        self._forward(message, now)

    def _forward(self, message: ChatMessage, now: float) -> None:
        leader = self._leader()
        if leader is None:
            return  # no leader yet; tick() tries again
        if leader == self.node_id:
            if self.may_number(now):  # otherwise it waits in the outbox
                _, is_new = self._sequence(message, now)
                self.outbox.numbered(message.message_id)
                self._on_answer(message.message_id, "accepted" if is_new else "duplicate")
            elif self.collector is None:
                self._on_answer(message.message_id, "no_majority")
        else:
            forward = ClientForwardPayload(**message.model_dump())
            self._send(leader, MessageType.CLIENT_FORWARD, forward)

    def new_leader(self, now: float) -> None:
        """We follow a new leader: send it everything still waiting at once."""
        self._heard_leader_commit = False
        self.catching_up = True
        self._next_sync = self._next_nack = 0.0
        self.collector = None
        self._early.clear()
        self._majority_lost = False
        self._rebuild_holdback()  # what an older leader sent us must be confirmed again
        for message in self.outbox.restart():
            self._forward(message, now)

    def on_client_ack(self, ack: ClientAckPayload) -> None:
        if ack.status in ("accepted", "duplicate"):
            self.outbox.numbered(ack.message_id)
            self.log.debug("CLIENT_ACK %s: number %s", ack.status, ack.seq)
        if ack.status != "not_leader":
            self._on_answer(ack.message_id, ack.status)
        # "not_leader" or "no_majority": it stays in the outbox and is sent again every second.

    # -- a new leader collects state first (R15) ---------------------------------------------
    def become_leader(self, now: float) -> None:
        """We won an election. Ask everybody what they have; number nothing until we know."""
        self._rebuild_holdback()
        self.acks.reset()
        self._last_answer.clear()
        self._early.clear()
        self._majority_lost = False
        self.outbox.restart()
        self.sequencer.continue_after(self.stored_seq)
        self.collector = StateCollector(self.stored_seq, now)
        self.log.info(
            "collecting state before numbering: we hold #1 to #%d; STATE_QUERY from #%d on",
            self.stored_seq,
            self.stored_seq + 1,
            extra={"event": "state_query"},
        )
        self._collect(now)

    def _collect(self, now: float) -> None:
        """Ask everyone who has not answered yet (again), and finish if we know enough."""
        if self.collector is None:
            return
        waiting = [n for n in self._connected() if n not in self.collector.committed]
        if now >= self._next_query:
            self._next_query = now + self.retransmit_after / 2
            for node_id in waiting:
                self._query(node_id)
        # Give every connected node a moment to answer, not only the fastest majority: one
        # of them may know members (or a history) that the others do not.
        if not waiting or now - self.collector.started >= self.retransmit_after:
            self._finish_collecting(now)

    def _query(self, node_id: str) -> None:
        assert self.collector is not None
        query = StateQueryPayload(from_seq=self.collector.next_seq(node_id))
        self._send(node_id, MessageType.STATE_QUERY, query)

    def on_state_query(self, sender: str, query: StateQueryPayload) -> None:
        """Any node: tell the new leader what is on our disk from ``from_seq`` on."""
        found = self.db.entries(query.from_seq, limit=MAX_BATCH + 1)
        entries, more = batch(found)
        self._send(
            sender,
            MessageType.STATE_REPORT,
            StateReportPayload(
                from_seq=query.from_seq,
                committed_seq=min(self.committed_seq, self.stored_seq),
                entries=[
                    StoredMessage(
                        seq=e.seq, epoch=e.epoch, leader_rank=e.leader_rank, message=e.message
                    )
                    for e in entries
                ],
                more=more,
                members=self._known_members(),
            ),
        )

    def on_state_report(self, sender: str, report: StateReportPayload, now: float) -> None:
        self._last_answer[sender] = now
        if self.collector is None:
            return  # we have finished already
        new = sender not in self.collector.committed
        if self.collector.add(sender, report):
            self._query(sender)  # a long history comes in several batches
        elif new and sender in self.collector.committed:
            self.log.info(
                "STATE_REPORT from %s: committed up to #%d, %d message(s) after our #%d",
                sender,
                report.committed_seq,
                len(report.entries),
                self.collector.base,
                extra={"event": "state_report", "peer": sender},
            )
        self._collect(now)

    def _finish_collecting(self, now: float) -> None:
        """With reports from a majority: merge them, save the result, and start numbering."""
        collector = self.collector
        assert collector is not None
        group = set(self._members()) | set(collector.members) | {self.node_id}
        if len(collector.committed) + 1 < majority(len(group)):
            return  # not enough reports yet; tick() keeps asking
        base = collector.base
        history = choose_history(base, self.db.entries(base + 1) + collector.entries)
        epoch, rank = self._stamp()
        restamped = [Entry(e.seq, epoch, e.message, rank) for e in history]
        self.db.replace_after(base, restamped)  # on our disk before anybody hears of it
        for entry in restamped:
            self.holdback.add(entry.seq)
        self.sequencer.continue_after(base + len(restamped))
        self.collector = None
        self.log.info(
            "state collected from %d of %d members: %d message(s) recovered, next number %d",
            len(collector.committed) + 1,
            len(group),
            len(restamped),
            self.sequencer.last_seq + 1,
            extra={"event": "recovered"},
        )
        self._on_recovered(list(collector.members.values()), now)
        for member, committed in collector.committed.items():
            self.acks.heard(member, committed, now)
            if committed < self.sequencer.last_seq:
                self._resend(member, self.acks.first_window(member, self.sequencer.last_seq, now))
        self._deliver()  # recovered numbers we already knew to be committed
        self._try_commit()
        for sender, forward in list(self._early.values()):
            self.on_client_forward(sender, forward, now)
        self._early.clear()
        for message in self.outbox.all():
            self._forward(message, now)

    # -- 2 and 3. the leader numbers and multicasts -------------------------------------------
    def on_client_forward(self, sender: str, forward: ClientForwardPayload, now: float) -> None:
        message = ChatMessage(**forward.model_dump())
        if not self.is_leader:
            ack = ClientAckPayload(message_id=message.message_id, status="not_leader")
        elif self.collector is not None and len(self._early) < MAX_EARLY:
            self._early[message.message_id] = (sender, forward)  # numbered when we are ready
            return
        elif not self.may_number(now):
            ack = ClientAckPayload(message_id=message.message_id, status="no_majority")
        else:
            seq, is_new = self._sequence(message, now)
            status = "accepted" if is_new else "duplicate"
            ack = ClientAckPayload(message_id=message.message_id, status=status, seq=seq)
        self._send(sender, MessageType.CLIENT_ACK, ack)

    def _sequence(self, message: ChatMessage, now: float) -> tuple[int, bool]:
        seq, is_new = self.sequencer.number(message, *self._stamp())  # saved before any send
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
    def on_multicast(self, sender: str, multicast: MulticastPayload, now: float) -> None:
        if self._store([multicast]):
            ack = AckPayload(seq=multicast.seq, stored_seq=self.stored_seq)
            self._send(sender, MessageType.ACK, ack)  # only after the SQLite commit (R18)
        self._ask_for_gap(now)
        self._deliver()

    def _store(self, received: list[MulticastPayload]) -> bool:
        """Save messages our leader sent. Returns True if we now hold all of them.

        A message we hold already but only from an older leader gets the new stamp: from
        now on it counts as confirmed. A *different* message from an older leader under
        that number was never committed, so it is replaced (its sender still has it).
        """
        epoch, rank = self._stamp()
        new: list[Entry] = []
        ok = True
        for item in received:
            here = self.db.get(item.seq)
            same = here is not None and here.message.message_id == item.message.message_id
            if self.holdback.has(item.seq):
                if same:
                    self.duplicates_ignored += 1  # a retransmission we already have
                    continue
                ok = False
            else:
                elsewhere = self.db.seq_of(item.message.message_id)
                if elsewhere not in (None, item.seq) and self.holdback.has(elsewhere or 0):
                    ok = False
                else:
                    if here is not None and not same:
                        self.log.warning(
                            "#%d of an older leader was never committed; replaced",
                            item.seq,
                            extra={"event": "replaced", "seq": item.seq},
                        )
                    new.append(Entry(item.seq, epoch, item.message, rank))
                    continue
            self.conflicts += 1
            self.log.error(
                "#%d from the leader conflicts with a committed message we hold; kept ours",
                item.seq,
                extra={"event": "conflict", "seq": item.seq},
            )
        if new:
            self.db.replace(new)
            for entry in new:
                self.holdback.add(entry.seq)
        return ok

    def _ask_for_gap(self, now: float) -> None:
        """Ask the leader for what we miss, at most once per ``retransmit_after``.

        A node that has just come back asks for batches (SYNC_REQUEST); a node that lost
        single messages in normal running sends NACK.
        """
        if self.catching_up:
            self._ask_for_sync(now)
            return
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

    # -- a node that comes back catches up in batches (R16) ------------------------------------
    def _ask_for_sync(self, now: float) -> None:
        leader = self._leader()
        if leader is None or leader == self.node_id or not self._heard_leader_commit:
            return
        if self.caught_up:
            self.catching_up = False
            return
        if now < self._next_sync:
            return
        self._next_sync = now + self.retransmit_after
        self.log.info(
            "we hold #1 to #%d, the leader has committed #%d; SYNC_REQUEST to %s",
            self.stored_seq,
            self.committed_seq,
            leader,
            extra={"event": "sync_request", "peer": leader},
        )
        self._send(leader, MessageType.SYNC_REQUEST, SyncRequestPayload(after_seq=self.stored_seq))

    def on_sync_request(self, sender: str, request: SyncRequestPayload, now: float) -> None:
        """Leader: send the next batch. Only committed messages, so nothing can change later."""
        self.acks.fetching(sender, now)
        found = self.db.entries(request.after_seq + 1, self.delivered_seq, limit=MAX_BATCH + 1)
        entries, _ = batch(found)
        if not entries:
            return  # it knows more than we have committed yet; it asks again
        self.log.info(
            "SYNC_REQUEST from %s after #%d; sending #%d to #%d",
            sender,
            request.after_seq,
            entries[0].seq,
            entries[-1].seq,
            extra={"event": "sync_response", "peer": sender},
        )
        response = SyncResponsePayload(
            entries=[MulticastPayload(seq=e.seq, message=e.message) for e in entries],
            committed_seq=self.committed_seq,
        )
        self._send(sender, MessageType.SYNC_RESPONSE, response)

    def on_sync_response(self, sender: str, response: SyncResponsePayload, now: float) -> None:
        before = self.stored_seq
        if self._store(response.entries) and response.entries:
            self.synced_by_batch += self.stored_seq - before
            ack = AckPayload(seq=response.entries[-1].seq, stored_seq=self.stored_seq)
            self._send(sender, MessageType.ACK, ack)
        if self.stored_seq > before:
            self._next_sync = 0.0  # progress: ask for the next batch at once
        self.on_commit(response.committed_seq, now)

    # -- leader: ACK, NACK, retransmission, commit --------------------------------------------
    def on_ack(self, sender: str, stored_seq: int, now: float) -> None:
        """From an ACK or a HEARTBEAT_ACK: ``sender`` holds 1..stored_seq."""
        self._last_answer[sender] = now
        if self.acks.heard(sender, stored_seq, now) and self.collector is None:
            self._try_commit()
            self._resend(sender, self.acks.next_window(sender, self.sequencer.last_seq, now))

    def on_nack(self, sender: str, nack: NackPayload) -> None:
        # Never send a leftover of an older leader: only what we have confirmed ourselves.
        entries = self.db.entries(nack.from_seq, min(nack.to_seq, self.stored_seq))
        self.log.info(
            "NACK from %s for #%d to #%d; sending %d again",
            sender,
            nack.from_seq,
            nack.to_seq,
            len(entries),
            extra={"event": "nack_received", "peer": sender},
        )
        self._multicast_again(sender, entries)

    def _resend(self, member: str, numbers: tuple[int, int] | None) -> None:
        if numbers is not None:
            self._multicast_again(member, self.db.entries(*numbers))

    def _multicast_again(self, member: str, entries: list[Entry]) -> None:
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
        self._save_committed()
        self.log.debug("committed up to #%d", up_to)
        for member in self._others():
            self._send(member, MessageType.COMMIT, CommitPayload(up_to_seq=up_to))
        self._deliver()

    # -- 5 and 6. commit news and delivery (every node) -------------------------------------------
    def on_commit(self, up_to: int, now: float) -> None:
        """From COMMIT or a HEARTBEAT: 1..up_to are on a majority."""
        self._heard_leader_commit = True
        self.holdback.commit(up_to)
        self._deliver()
        self._ask_for_gap(now)

    def _deliver(self) -> None:
        ready = self.holdback.deliverable()
        if ready:
            self._save_committed()
        for seq in ready:
            entry = self.db.get(seq)
            assert entry is not None, f"#{seq} was in the hold-back queue but not in SQLite"
            self.outbox.done(entry.message.message_id)  # ours or not: it is safe now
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
            self._collect(now)
            self._check_majority(now)
            if self.collector is not None:
                return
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
                    self._resend(member, todo)
        else:
            self._ask_for_gap(now)

    def _check_majority(self, now: float) -> None:
        """R17: log it once when the majority goes away, and once when it is back."""
        if self.has_majority(now):
            if self._majority_lost:
                self._majority_lost = False
                self.log.info("a majority answers again", extra={"event": "majority_back"})
            return
        waited = self.collector is None or now - self.collector.started >= self.majority_timeout
        if not self._majority_lost and waited:
            self._majority_lost = True
            size = len(self._members())
            self.log.warning(
                "NO MAJORITY: fewer than %d of %d members answer us; we number and deliver nothing",
                majority(size),
                size,
                extra={"event": "no_majority"},
            )
