"""An in-memory, LOSSY network of ``Replicator`` objects with a manual clock.

Like ``fake_bully_net.py``: no sockets and no real time, so a run of hundreds
of messages takes well under a second and gives the same result for the same
``seed``. On top of that this network is deliberately bad:

* every message (CLIENT_FORWARD, MULTICAST, ACK, NACK, COMMIT, HEARTBEAT, ...)
  is lost with probability ``drop`` (20% in the acceptance test);
* the messages of one step arrive in a random order (``reorder``), which real
  TCP would never do, so the hold-back queue has to work hard.

The leader is fixed (the last name) and the epoch is 1: elections are not part
of this test. Every ``heartbeat`` seconds the leader sends HEARTBEAT with its
committed number and members answer HEARTBEAT_ACK with their stored number,
exactly as the real node does.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from pydantic import BaseModel

from dchat.node.clock import ManualClock
from dchat.protocol.messages import (
    AckPayload,
    ChatMessage,
    ClientAckPayload,
    ClientForwardPayload,
    CommitPayload,
    HeartbeatAckPayload,
    HeartbeatPayload,
    MessageType,
    MulticastPayload,
    NackPayload,
    StateQueryPayload,
    StateReportPayload,
    SyncRequestPayload,
    SyncResponsePayload,
)
from dchat.replication.primary_backup import Replicator
from dchat.storage.database import Database, Entry

EPOCH = 1
RANK = 9


@dataclass
class Sent:
    sender: str
    to: str
    type: MessageType
    payload: BaseModel


@dataclass
class Counters:
    sent: int = 0
    dropped: int = 0
    by_type: dict[str, int] = field(default_factory=dict)


class FakeChatNet:
    def __init__(
        self,
        names: list[str],
        *,
        drop: float = 0.0,
        reorder: bool = False,
        seed: int = 1,
        retransmit_after: float = 1.0,
        heartbeat: float = 0.5,
    ) -> None:
        self.names = names
        self.leader = names[-1]
        self.clock = ManualClock()
        self.rng = random.Random(seed)
        self.drop = drop
        self.reorder = reorder
        self.heartbeat = heartbeat
        self._next_beat = 0.0
        self.alive = set(names)
        self.in_flight: list[Sent] = []
        self.counters = Counters()
        self.delivered: dict[str, list[Entry]] = {n: [] for n in names}
        self.dbs: dict[str, Database] = {}
        self.nodes: dict[str, Replicator] = {}
        for name in names:
            self.dbs[name] = Database(":memory:", name)
            self.nodes[name] = self._replicator(name, retransmit_after)
        self.nodes[self.leader].become_leader(self.clock.now())

    def _replicator(self, name: str, retransmit_after: float) -> Replicator:
        def send(to: str, msg_type: MessageType, payload: BaseModel) -> None:
            self.send(name, to, msg_type, payload)

        return Replicator(
            name,
            self.dbs[name],
            send=send,
            leader=lambda: self.leader,
            stamp=lambda: (EPOCH, RANK),
            connected=lambda: [n for n in self.names if n != name and n in self.alive],
            members=lambda: list(self.names),
            reachable=lambda member: member in self.alive,
            on_deliver=self.delivered[name].append,
            retransmit_after=retransmit_after,
        )

    # -- the lossy wire -------------------------------------------------------------------------
    def send(self, sender: str, to: str, msg_type: MessageType, payload: BaseModel) -> None:
        if sender not in self.alive:
            return
        self.counters.sent += 1
        self.counters.by_type[msg_type] = self.counters.by_type.get(msg_type, 0) + 1
        if self.rng.random() < self.drop:
            self.counters.dropped += 1
            return
        self.in_flight.append(Sent(sender, to, msg_type, payload))

    def deliver(self) -> None:
        batch, self.in_flight = self.in_flight, []
        if self.reorder:
            self.rng.shuffle(batch)
        now = self.clock.now()
        for msg in batch:
            if msg.to in self.alive:
                self._dispatch(msg, now)

    def _dispatch(self, msg: Sent, now: float) -> None:
        node = self.nodes[msg.to]
        match msg.payload:
            case ClientForwardPayload():
                node.on_client_forward(msg.sender, msg.payload, now)
            case ClientAckPayload():
                node.on_client_ack(msg.payload)
            case MulticastPayload():
                node.on_multicast(msg.sender, msg.payload, now)
            case StateQueryPayload():
                node.on_state_query(msg.sender, msg.payload)
            case StateReportPayload():
                node.on_state_report(msg.sender, msg.payload, now)
            case SyncRequestPayload():
                node.on_sync_request(msg.sender, msg.payload, now)
            case SyncResponsePayload():
                node.on_sync_response(msg.sender, msg.payload, now)
            case AckPayload(stored_seq=stored):
                node.on_ack(msg.sender, stored, now)
            case NackPayload():
                node.on_nack(msg.sender, msg.payload)
            case CommitPayload(up_to_seq=up_to):
                node.on_commit(up_to, now)
            case HeartbeatPayload(committed_seq=committed):
                node.on_commit(committed, now)
                ack = HeartbeatAckPayload(view_id=0, stored_seq=node.stored_seq)
                self.send(msg.to, msg.sender, MessageType.HEARTBEAT_ACK, ack)
            case HeartbeatAckPayload(stored_seq=stored):
                node.on_ack(msg.sender, stored, now)

    # -- time ------------------------------------------------------------------------------------
    def step(self, seconds: float = 0.05) -> None:
        self.deliver()
        self.clock.advance(seconds)
        now = self.clock.now()
        for name in sorted(self.alive):
            self.nodes[name].tick(now)
        if now >= self._next_beat and self.leader in self.alive:
            self._next_beat = now + self.heartbeat
            leader = self.nodes[self.leader]
            beat = HeartbeatPayload(view_id=0, rank=1, committed_seq=leader.committed_seq)
            for name in self.names:
                if name != self.leader:
                    self.send(self.leader, name, MessageType.HEARTBEAT, beat)
        self.deliver()

    def submit(self, name: str, number: int) -> ChatMessage:
        """User ``name`` sends its message number ``number``."""
        message = ChatMessage(
            message_id=f"{name}-{number}",
            client_id=f"client-{name}",
            username=f"user-{name}",
            content=f"message {number} from {name}",
        )
        self.nodes[name].submit(message, self.clock.now())
        return message

    def run_until(self, condition: object, limit: float = 120.0) -> None:
        """Move time forward until ``condition()`` is true, or fail after ``limit`` fake seconds."""
        assert callable(condition)
        end = self.clock.now() + limit
        while not condition():
            if self.clock.now() > end:
                raise AssertionError("condition not met in time")
            self.step()

    def sequence(self, name: str) -> list[tuple[int, str]]:
        """What node ``name`` delivered, as (number, message_id) pairs."""
        return [(e.seq, e.message.message_id) for e in self.delivered[name]]
