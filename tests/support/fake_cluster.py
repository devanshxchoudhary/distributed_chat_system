"""Whole nodes on an in-memory network that can crash, split and lose messages.

Every node is a real ``NodeManager`` (election, replication, recovery, storage),
but there are no sockets and no real time: ``FakeConnections`` replaces the TCP
layer and all nodes share one manual clock. So a test can run a minute of
crashes and network splits in a second or two, and the same ``seed`` always
gives the same run.

The network behaves like TCP between two nodes: messages arrive in order or not
at all. ``drop`` loses some of them and ``slow`` holds a link back now and then.

The most important check is built in: ``truth`` remembers the first message
delivered under every number, by anybody. If any node ever delivers a different
message under that number, the run fails at once.
"""

from __future__ import annotations

import random
import uuid
from pathlib import Path

from dchat.network.connections import PeerDown, PeerUp, Received
from dchat.node.clock import ManualClock
from dchat.node.node_manager import ChatInput, NodeManager, Tick
from dchat.protocol.messages import ChatMessage, Envelope, HelloPayload
from dchat.storage.database import Entry
from tests.support.helpers import node_config

STEP = 0.05


class FakeConnections:
    """What the node manager needs from ``network.connections.Connections``."""

    def __init__(self, cluster: FakeCluster, name: str) -> None:
        self.cluster = cluster
        self.name = name
        self.cut: set[str] = set()
        self.up: dict[str, HelloPayload] = {}

    def send(self, node_id: str, env: Envelope) -> bool:
        if node_id not in self.up or node_id in self.cut:
            return False
        self.cluster.links.setdefault((self.name, node_id), []).append(env)
        return True

    def up_peers(self) -> list[str]:
        return sorted(self.up)

    def is_up(self, node_id: str) -> bool:
        return node_id in self.up

    def up_ranks(self) -> dict[str, int]:
        return {name: hello.rank for name, hello in self.up.items()}

    def dial(self, addr: str) -> None:
        pass


class FakeCluster:
    def __init__(
        self, names: list[str], tmp_path: Path, *, seed: int = 1, drop: float = 0.0, slow: float = 0
    ) -> None:
        self.names = names
        self.tmp_path = tmp_path
        self.rng = random.Random(seed)
        self.drop = drop
        self.slow = slow
        self.clock = ManualClock()
        self.nodes: dict[str, NodeManager] = {}  # only the running ones
        self.links: dict[tuple[str, str], list[Envelope]] = {}
        self.truth: dict[int, str] = {}  # number -> message_id, the first time it was delivered
        self.seen_by: dict[str, list[int]] = {n: [] for n in names}  # numbers, across restarts
        for name in names:
            self.start(name)

    # -- nodes ----------------------------------------------------------------------------------
    def start(self, name: str) -> NodeManager:
        rank = self.names.index(name) + 1
        node = NodeManager(node_config(name, rank, self.tmp_path), clock=self.clock)
        node.db.conn.execute("PRAGMA synchronous=OFF")  # no power cuts here, so be fast
        node.conns = FakeConnections(self, name)  # type: ignore[assignment]
        node.replicator._on_deliver = lambda entry: self._delivered(name, entry)
        self.nodes[name] = node
        node.begin(self.clock.now())
        for other, peer in self.nodes.items():
            if other != name:
                self._connect(node, peer)
                self._connect(peer, node)
        return node

    def _connect(self, node: NodeManager, peer: NodeManager) -> None:
        hello = HelloPayload.model_validate(peer.make_hello().payload)
        node.conns.up[peer.node_id] = hello  # type: ignore[attr-defined]
        node.handle(PeerUp(hello))

    def crash(self, name: str) -> None:
        """Like kill -9: memory and messages in flight are gone, the SQLite file stays."""
        self.nodes.pop(name).db.conn.close()
        for pair in [p for p in self.links if name in p]:
            del self.links[pair]
        for node in self.nodes.values():
            del node.conns.up[name]  # type: ignore[attr-defined]
            node.handle(PeerDown(name))

    def split(self, *sides: list[str]) -> None:
        """Cut the network into these sides. Connections stay open but silent."""
        for side in sides:
            for name in side:
                if name in self.nodes:
                    self.nodes[name].conns.cut = {n for n in self.names if n not in side}

    def heal(self) -> None:
        self.split(self.names)

    # -- time -----------------------------------------------------------------------------------
    def step(self) -> None:
        self.clock.advance(STEP)
        for name in list(self.nodes):
            self.nodes[name].handle(Tick(self.clock.now()))
        for _ in range(3):  # questions and answers can cross within one step
            links, self.links = self.links, {}
            for (sender, to), envelopes in links.items():
                if self.rng.random() < self.slow:
                    self.links[sender, to] = envelopes + self.links.get((sender, to), [])
                    continue
                for env in envelopes:
                    if to in self.nodes and self.rng.random() >= self.drop:
                        self.nodes[to].handle(Received(env))

    def run(self, seconds: float) -> None:
        for _ in range(round(seconds / STEP)):
            self.step()

    def run_until(self, condition: object, limit: float = 30.0) -> None:
        assert callable(condition)
        end = self.clock.now() + limit
        while not condition():
            assert self.clock.now() < end, f"not in time: {self.describe()}"
            self.step()

    # -- chat and checks ------------------------------------------------------------------------
    def say(self, name: str, text: str) -> None:
        message = ChatMessage(
            message_id=str(uuid.uuid4()), client_id=name, username=name, content=text
        )
        self.nodes[name].handle(ChatInput(message))

    def _delivered(self, name: str, entry: Entry) -> None:
        message_id = entry.message.message_id
        first = self.truth.setdefault(entry.seq, message_id)
        assert first == message_id, f"{name} delivered another message as #{entry.seq}"
        self.seen_by[name].append(entry.seq)

    def leader(self) -> str | None:
        """The leader, if all running nodes agree on it and it may number messages."""
        leaders = {n.leader_id for n in self.nodes.values()}
        settled = all(n.role in ("leader", "backup") for n in self.nodes.values())
        if len(leaders) != 1 or not settled:
            return None
        name = leaders.pop()
        ready = name in self.nodes and self.nodes[name].status()["majority"]
        return name if ready else None

    def texts(self, name: str) -> list[str]:
        """The delivered part of the history on this node's disk."""
        node = self.nodes[name]
        return [e.message.content for e in node.db.entries(1, node.replicator.delivered_seq)]

    def describe(self) -> dict[str, object]:
        return {name: node.status() for name, node in self.nodes.items()}
