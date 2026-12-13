"""Start, run and stop one node (requirement R1, blueprint section 3).

One node = one OS process = one asyncio event loop.

All events that change node state go through ONE bounded queue and are
handled one at a time, in the order the log shows them. That means no locks
and no hidden races, and the console log reads like a story.

Phase 1 events: peer up, peer down, message received, and a 50 ms timer tick.
Later phases add the heartbeat, election and multicast handlers to ``handle``.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
import uuid
from contextlib import suppress
from dataclasses import dataclass

from dchat.monitoring.events import EventLog
from dchat.monitoring.logger import NodeLogger
from dchat.network.connections import Connections, NetEvent, PeerDown, PeerUp, Received
from dchat.node.clock import Clock, MonotonicClock
from dchat.node.config import NodeConfig
from dchat.protocol.messages import Envelope, HelloPayload, MessageType, make_envelope

EVENT_QUEUE_MAX = 10_000
TICK_SECONDS = 0.05


@dataclass(frozen=True)
class Tick:
    now: float


NodeEventT = NetEvent | Tick


class NodeManager:
    def __init__(self, config: NodeConfig, clock: Clock | None = None) -> None:
        self.config = config
        self.clock = clock or MonotonicClock()
        self.node_uuid = str(uuid.uuid4())  # saved in SQLite from phase 4 on
        self.role = "starting"  # becomes discovering/backup/leader in later phases
        self.epoch = 0
        self.log = NodeLogger(config.node_id, lambda: (self.role, self.epoch))
        self.events = EventLog()
        self.queue: asyncio.Queue[NodeEventT] = asyncio.Queue(maxsize=EVENT_QUEUE_MAX)
        self.tcp_port = config.tcp_port
        self.conns = Connections(
            cluster=config.cluster,
            node_id=config.node_id,
            node_uuid=self.node_uuid,
            bind_host=config.bind_host,
            tcp_port=config.tcp_port,
            make_hello=self.make_hello,
            emit=self.put_event,
            connect_timeout=config.timeouts.connect_ms / 1000,
            backoff_start=config.timeouts.backoff_start_ms / 1000,
            backoff_max=config.timeouts.backoff_max_ms / 1000,
        )
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []

    # -- helpers ------------------------------------------------------------------------------
    @property
    def tcp_addr(self) -> str:
        return f"{self.config.advertise_host}:{self.tcp_port}"

    def make_hello(self) -> Envelope:
        hello = HelloPayload(
            node_id=self.config.node_id,
            rank=self.config.rank,
            uuid=self.node_uuid,
            tcp_addr=self.tcp_addr,
            api_port=self.config.api_port,
        )
        return make_envelope(
            MessageType.HELLO,
            cluster=self.config.cluster,
            sender=self.config.node_id,
            epoch=self.epoch,
            payload=hello,
        )

    def put_event(self, event: NodeEventT) -> None:
        """Called from network code. Never blocks; a full queue drops the event loudly."""
        try:
            self.queue.put_nowait(event)
        except asyncio.QueueFull:
            self.log.error("event queue full; dropped %s", type(event).__name__)

    # -- lifecycle ----------------------------------------------------------------------------
    async def start(self) -> None:
        self.tcp_port = await self.conns.start(lambda port: f"{self.config.advertise_host}:{port}")
        self.log.info(
            "started: rank %d, TCP %s (listening on %s), uuid %s",
            self.config.rank,
            self.tcp_addr,
            self.config.bind_host,
            self.node_uuid[:8],
            extra={"event": "node_started"},
        )
        self.events.add("node_started", tcp_addr=self.tcp_addr)
        loop = asyncio.get_running_loop()
        self._tasks = [
            loop.create_task(self._event_loop(), name="events"),
            loop.create_task(self._ticker(), name="ticker"),
        ]
        for seed in self.config.seeds:
            self.conns.dial(seed)

    async def stop(self) -> None:
        self.log.info("shutting down", extra={"event": "node_stopping"})
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with suppress(asyncio.CancelledError):
                await task
        await self.conns.stop()
        self.log.info("stopped", extra={"event": "node_stopped"})

    def request_stop(self) -> None:
        self._stop.set()

    async def run_forever(self) -> None:
        """Start, wait for Ctrl+C or SIGTERM, then stop cleanly."""
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):  # Windows has no signal handlers
                loop.add_signal_handler(sig, self.request_stop)
        await self.start()
        try:
            await self._stop.wait()
        finally:
            await self.stop()

    # -- the one place where node state changes ----------------------------------------------
    async def _event_loop(self) -> None:
        while True:
            event = await self.queue.get()
            self.handle(event)

    async def _ticker(self) -> None:
        while True:
            await asyncio.sleep(TICK_SECONDS)
            self.put_event(Tick(self.clock.now()))

    def handle(self, event: NodeEventT) -> None:
        match event:
            case PeerUp(hello):
                self.log.info(
                    "HELLO accepted from %s (rank %d, %s)",
                    hello.node_id,
                    hello.rank,
                    hello.tcp_addr,
                    extra={"event": "hello_accepted", "peer": hello.node_id},
                )
                self.events.add("peer_up", peer=hello.node_id, rank=hello.rank)
            case PeerDown(node_id):
                self.log.warning(
                    "link from %s closed", node_id, extra={"event": "peer_down", "peer": node_id}
                )
                self.events.add("peer_down", peer=node_id)
            case Received(env):
                # Phases 2 to 5 add handlers here (HEARTBEAT, ELECTION, MULTICAST, ...).
                self.log.debug("%s from %s: no handler yet", env.type, env.sender)
            case Tick():
                pass  # timers (heartbeats, election time-outs) hook in here from phase 2
