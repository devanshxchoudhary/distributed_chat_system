"""All TCP links of one node, and the HELLO identity checks (blueprint section 5.3).

``Connections`` owns:
* the ``TcpServer`` that accepts peers dialling us (we read there),
* one ``PeerLink`` per peer address we dial (we write there),
* a table node_id -> PeerInfo learned from HELLO.

How a pair of nodes ends up linked, step by step:
1. Node A dials every seed address and sends HELLO.
2. Node B checks the HELLO (cluster, identity) and learns A's address from it.
3. If B has no outbound link to that address yet, it dials A. Now both
   directions exist.

Everything that changes node state is handed to the node as an event
(peer up, peer down, message), so the node can handle them one at a time.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, field

from dchat.protocol.messages import Envelope, HelloPayload, MessageType

from .tcp_client import PeerLink
from .tcp_server import TcpServer

log = logging.getLogger("dchat.net")


@dataclass
class PeerInfo:
    """What we know about a peer from its HELLO."""

    hello: HelloPayload
    inbound: set[asyncio.StreamWriter] = field(default_factory=set)

    @property
    def up(self) -> bool:
        return bool(self.inbound)


@dataclass(frozen=True)
class PeerUp:
    hello: HelloPayload


@dataclass(frozen=True)
class PeerDown:
    node_id: str


@dataclass(frozen=True)
class Received:
    envelope: Envelope


NetEvent = PeerUp | PeerDown | Received


class Connections:
    def __init__(
        self,
        *,
        cluster: str,
        node_id: str,
        node_uuid: str,
        bind_host: str,
        tcp_port: int,
        make_hello: Callable[[], Envelope],
        emit: Callable[[NetEvent], None],
        connect_timeout: float = 3.0,
        backoff_start: float = 0.1,
        backoff_max: float = 2.0,
    ) -> None:
        self.cluster = cluster
        self.node_id = node_id
        self.node_uuid = node_uuid
        self.peers: dict[str, PeerInfo] = {}
        self.links: dict[str, PeerLink] = {}  # keyed by "host:port"
        # Simulated network split (phase 5, demo and tests only): messages to and from these
        # nodes are thrown away, like with an unplugged cable. The TCP connections stay
        # open but silent, so only the heartbeats can notice it, as in a real split.
        self.cut: set[str] = set()
        self._make_hello = make_hello
        self._emit = emit
        self._link_args = (connect_timeout, backoff_start, backoff_max)
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._own_addrs: set[str] = set()
        self.server = TcpServer(
            bind_host,
            tcp_port,
            check_hello=self.check_hello,
            on_peer_up=self._peer_up,
            on_peer_down=self._peer_down,
            on_envelope=self._received,
        )

    # -- lifecycle --------------------------------------------------------------------------
    async def start(self, own_addr_fn: Callable[[int], str]) -> int:
        port = await self.server.start()
        self._own_addrs.add(own_addr_fn(port))
        return port

    async def stop(self) -> None:
        for task in self._tasks.values():
            task.cancel()
        for task in self._tasks.values():
            with suppress(asyncio.CancelledError):
                await task
        self._tasks.clear()
        await self.server.stop()

    # -- outbound ---------------------------------------------------------------------------
    def dial(self, addr: str) -> None:
        """Make sure we have an outbound link to ``addr`` (does nothing if we already do)."""
        if addr in self.links or addr in self._own_addrs:
            return
        timeout, start, top = self._link_args
        link = PeerLink(
            addr, self._make_hello, connect_timeout=timeout, backoff_start=start, backoff_max=top
        )
        self.links[addr] = link
        self._tasks[addr] = asyncio.get_running_loop().create_task(link.run(), name=f"link-{addr}")
        log.info("dialling %s", addr)

    def send(self, node_id: str, env: Envelope) -> bool:
        """Queue ``env`` for one peer. Returns False if we do not know where the peer is."""
        if node_id in self.cut:
            return False
        peer = self.peers.get(node_id)
        link = self.links.get(peer.hello.tcp_addr) if peer else None
        if link is None:
            log.debug("no link to %s; dropped %s", node_id, env.type)
            return False
        link.enqueue(env)
        return True

    def up_peers(self) -> list[str]:
        return sorted(nid for nid, p in self.peers.items() if p.up)

    def is_up(self, node_id: str) -> bool:
        """True while the peer's own connection to us is open (it is running and reachable)."""
        peer = self.peers.get(node_id)
        return peer is not None and peer.up

    def up_ranks(self) -> dict[str, int]:
        """node_id -> rank for every peer whose connection to us is open."""
        return {nid: p.hello.rank for nid, p in self.peers.items() if p.up}

    # -- inbound ----------------------------------------------------------------------------
    def check_hello(self, env: Envelope, hello: HelloPayload) -> str | None:
        """Return None to accept this HELLO, or a short reason to refuse it."""
        if env.type is not MessageType.HELLO:
            return f"first frame was {env.type}, expected HELLO"
        if env.cluster != self.cluster:
            return f"cluster {env.cluster!r} is not ours ({self.cluster!r})"
        if env.sender != hello.node_id:
            return f"sender {env.sender!r} does not match node_id {hello.node_id!r}"
        if hello.node_id == self.node_id:
            return "that is our own node_id (we dialled ourselves, or two nodes share an id)"
        if hello.node_id in self.cut:
            return "simulated network split"
        known = self.peers.get(hello.node_id)
        if known and known.up and known.hello.uuid != hello.uuid:
            return f"node_id {hello.node_id} is already connected with another uuid"
        return None

    def _peer_up(self, hello: HelloPayload, writer: asyncio.StreamWriter) -> None:
        peer = self.peers.get(hello.node_id)
        if peer is None or peer.hello != hello:
            peer = PeerInfo(hello, inbound=peer.inbound if peer else set())
            self.peers[hello.node_id] = peer
        was_up = peer.up
        peer.inbound.add(writer)
        self.dial(hello.tcp_addr)  # make the link two-way
        if not was_up:
            self._emit(PeerUp(hello))

    def _peer_down(self, hello: HelloPayload, writer: asyncio.StreamWriter) -> None:
        peer = self.peers.get(hello.node_id)
        if peer is None:
            return
        peer.inbound.discard(writer)
        if not peer.up:
            self._emit(PeerDown(hello.node_id))

    async def _received(self, env: Envelope) -> None:
        self._emit(Received(env))
