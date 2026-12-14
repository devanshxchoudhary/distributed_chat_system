"""An in-memory network of ``Bully`` objects with a manual clock (blueprint: testing seams).

No sockets and no real time: a whole election runs in a few milliseconds and
gives the same result every time. Messages wait in a list until ``run`` moves
time forward and delivers them. A "crashed" node neither sends nor receives.
"""

from __future__ import annotations

from dataclasses import dataclass

from pydantic import BaseModel

from dchat.election.bully import Bully
from dchat.node.clock import ManualClock
from dchat.protocol.messages import (
    AnswerPayload,
    CoordinatorPayload,
    ElectionPayload,
    MessageType,
)


@dataclass
class Sent:
    sender: str
    to: str
    type: MessageType
    epoch: int  # the sender's epoch when it sent (the envelope's epoch)
    payload: BaseModel


class FakeBullyNet:
    def __init__(self, answer_timeout: float = 1.0, coordinator_timeout: float = 3.0) -> None:
        self.clock = ManualClock()
        self.nodes: dict[str, Bully] = {}
        self.alive: set[str] = set()
        self.in_flight: list[Sent] = []
        self.log: list[Sent] = []  # every message ever delivered, for the assertions
        self.answer_timeout = answer_timeout
        self.coordinator_timeout = coordinator_timeout

    def add(self, name: str, rank: int) -> Bully:
        def send(to: str, msg_type: MessageType, payload: BaseModel) -> None:
            if name in self.alive:
                self.in_flight.append(Sent(name, to, msg_type, self.nodes[name].epoch, payload))

        def peers() -> dict[str, int]:
            return {n: b.rank for n, b in self.nodes.items() if n != name and n in self.alive}

        node = Bully(
            name,
            rank,
            send=send,
            peers=peers,
            answer_timeout=self.answer_timeout,
            coordinator_timeout=self.coordinator_timeout,
        )
        self.nodes[name] = node
        self.alive.add(name)
        return node

    def crash(self, name: str) -> None:
        self.alive.discard(name)

    def deliver(self) -> None:
        now = self.clock.now()
        while self.in_flight:
            msg = self.in_flight.pop(0)
            if msg.to not in self.alive:
                continue  # sent to a crashed node: lost
            self.log.append(msg)
            node = self.nodes[msg.to]
            match msg.payload:
                case ElectionPayload(rank=rank):
                    node.on_election(now, msg.sender, rank)
                case AnswerPayload():
                    node.on_answer(now, msg.sender)
                case CoordinatorPayload(rank=rank):
                    node.on_claim(msg.sender, rank, msg.epoch, coordinator=True)

    def run(self, seconds: float, step: float = 0.05) -> None:
        """Move time forward in small steps, checking time-outs and delivering messages."""
        end = self.clock.now() + seconds
        while self.clock.now() < end - 1e-9:
            self.deliver()
            self.clock.advance(step)
            for name in sorted(self.alive):
                self.nodes[name].tick(self.clock.now())
            self.deliver()

    def leaders(self) -> dict[str, str | None]:
        """Who every live node thinks the leader is."""
        return {n: self.nodes[n].leader_id for n in sorted(self.alive)}

    def sent(self, msg_type: MessageType) -> list[tuple[str, str]]:
        return [(m.sender, m.to) for m in self.log if m.type is msg_type]
