"""Start, run and stop one node (requirement R1, blueprint sections 3 and 6).

One node = one OS process = one asyncio event loop.

All events that change node state go through ONE bounded queue and are
handled one at a time, in the order the log shows them. That means no locks
and no hidden races, and the console log reads like a story. The network code
(TCP and UDP) only puts events on the queue.

Events: peer up, peer down, TCP message received, UDP datagram received, and a
50 ms timer tick.

What a node does in phase 2 (blueprint section 6, node state machine):

``discovering``
    Broadcasts DISCOVER on UDP every second and sends DISCOVER over TCP to
    every seed it reaches. Dials every member named in the answers. Stops
    after 3 s, or earlier once it is connected to the leader and every member
    named in the answers.
``leader``
    Owns the group view. Adds members on JOIN_REQUEST, copies the failure
    detector's verdicts into the view, sends GROUP_VIEW on every change and
    HEARTBEAT to every connected peer every 500 ms.
``backup``
    Sends JOIN_REQUEST to the leader until the leader's view includes it,
    installs every newer GROUP_VIEW, and answers HEARTBEAT with HEARTBEAT_ACK.

Who is leader is decided by the stand-in rule in ``election/leader_rule.py``
until the Bully election arrives in phase 3.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
import uuid
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel

from dchat.discovery.group_view import GroupView
from dchat.election.heartbeat import FailureDetector, HeartbeatTimer
from dchat.election.leader_rule import pick_leader
from dchat.monitoring.events import EventLog
from dchat.monitoring.logger import NodeLogger
from dchat.network.connections import Connections, NetEvent, PeerDown, PeerUp, Received
from dchat.network.udp_discovery import Addr, UdpDiscovery
from dchat.node.clock import Clock, MonotonicClock
from dchat.node.config import NodeConfig
from dchat.protocol.messages import (
    DiscoverPayload,
    DiscoverReplyPayload,
    Envelope,
    GroupViewPayload,
    HeartbeatAckPayload,
    HeartbeatPayload,
    HelloPayload,
    JoinRequestPayload,
    MemberInfo,
    MessageType,
    PeerStatus,
    make_envelope,
)
from dchat.protocol.validation import payload_as

EVENT_QUEUE_MAX = 10_000
TICK_SECONDS = 0.05
DISCOVER_RESEND_S = 1.0  # UDP may lose a DISCOVER, so we ask again every second
JOIN_RESEND_S = 1.0  # ... and the same for JOIN_REQUEST until the leader's view has us

Role = Literal["discovering", "leader", "backup"]


@dataclass(frozen=True)
class Tick:
    now: float


@dataclass(frozen=True)
class UdpReceived:
    envelope: Envelope
    addr: Addr


NodeEventT = NetEvent | UdpReceived | Tick


class NodeManager:
    def __init__(self, config: NodeConfig, clock: Clock | None = None) -> None:
        self.config = config
        self.clock = clock or MonotonicClock()
        self.node_uuid = str(uuid.uuid4())  # saved in SQLite from phase 4 on
        self.role: Role = "discovering"
        self.epoch = 0  # epochs start counting with the Bully election in phase 3
        self.log = NodeLogger(config.node_id, lambda: (self.role, self.epoch))
        self.events = EventLog()
        self.queue: asyncio.Queue[NodeEventT] = asyncio.Queue(maxsize=EVENT_QUEUE_MAX)
        self.tcp_port = config.tcp_port
        t = config.timeouts
        self.conns = Connections(
            cluster=config.cluster,
            node_id=config.node_id,
            node_uuid=self.node_uuid,
            bind_host=config.bind_host,
            tcp_port=config.tcp_port,
            make_hello=self.make_hello,
            emit=self.put_event,
            connect_timeout=t.connect_ms / 1000,
            backoff_start=t.backoff_start_ms / 1000,
            backoff_max=t.backoff_max_ms / 1000,
        )
        self.udp: UdpDiscovery | None = None
        if config.udp_discovery:
            self.udp = UdpDiscovery(
                port=config.udp_port,
                broadcast_addr=config.broadcast_addr,
                on_discover=lambda env, addr: self.put_event(UdpReceived(env, addr)),
                on_reply=lambda env, addr: self.put_event(UdpReceived(env, addr)),
            )

        # Phase 2 state.
        self.view = GroupView()
        self.leader_id: str | None = None
        self.highest_view_seen = 0  # the highest view number any node has told us about
        self.detector = FailureDetector(
            delayed_after=t.delayed_ms / 1000, suspected_after=t.leader_timeout_ms / 1000
        )
        self.heartbeats = HeartbeatTimer(t.heartbeat_ms / 1000)
        self.found_via: str | None = None  # "UDP broadcast" or "TCP" once someone answered
        self._discover_started = 0.0
        self._next_discover = 0.0
        self._leader_named_in_reply: str | None = None
        self._members_named_in_replies: set[str] = set()  # reachable members we should connect to
        self._last_join_sent = 0.0
        self._leader_status: PeerStatus = "healthy"  # a backup's own judgment of its leader
        self._still_discovering: set[str] = set()  # peers that asked DISCOVER and are not done
        self._passed_over: set[str] = set()  # leaders we stopped following because they went silent

        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []

    # -- helpers ------------------------------------------------------------------------------
    @property
    def node_id(self) -> str:
        return self.config.node_id

    @property
    def tcp_addr(self) -> str:
        return f"{self.config.advertise_host}:{self.tcp_port}"

    def me(self) -> MemberInfo:
        return MemberInfo(
            node_id=self.node_id,
            rank=self.config.rank,
            uuid=self.node_uuid,
            tcp_addr=self.tcp_addr,
            api_port=self.config.api_port,
        )

    def envelope(self, msg_type: MessageType, payload: BaseModel) -> Envelope:
        return make_envelope(
            msg_type,
            cluster=self.config.cluster,
            sender=self.node_id,
            epoch=self.epoch,
            payload=payload,
        )

    def make_hello(self) -> Envelope:
        me = self.me()
        hello = HelloPayload(
            node_id=me.node_id,
            rank=me.rank,
            uuid=me.uuid,
            tcp_addr=me.tcp_addr,
            api_port=me.api_port,
            discovering=self.role == "discovering",
        )
        return self.envelope(MessageType.HELLO, hello)

    def put_event(self, event: NodeEventT) -> None:
        """Called from network code. Never blocks; a full queue drops the event loudly."""
        try:
            self.queue.put_nowait(event)
        except asyncio.QueueFull:
            self.log.error("event queue full; dropped %s", type(event).__name__)

    def status(self) -> dict[str, Any]:
        """A snapshot for tests now, and for the dashboard's /status in phase 6."""
        return {
            "node_id": self.node_id,
            "role": self.role,
            "leader": self.leader_id,
            "view_id": self.view.view_id,
            "members": {m.node_id: m.status for m in self.view.sorted_members()},
            "found_via": self.found_via,
        }

    # -- lifecycle ----------------------------------------------------------------------------
    async def start(self) -> None:
        self.tcp_port = await self.conns.start(lambda port: f"{self.config.advertise_host}:{port}")
        if self.udp is not None:
            await self.udp.start()
        self.log.info(
            "started: rank %d, TCP %s (listening on %s), UDP discovery %s, uuid %s",
            self.config.rank,
            self.tcp_addr,
            self.config.bind_host,
            f"on port {self.config.udp_port}" if self.udp else "off",
            self.node_uuid[:8],
            extra={"event": "node_started"},
        )
        self.events.add("node_started", tcp_addr=self.tcp_addr)
        now = self.clock.now()
        self._discover_started = now
        self._next_discover = now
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
        if self.udp is not None:
            await self.udp.stop()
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
        now = self.clock.now()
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
                self.detector.heard(hello.node_id, now)
                if hello.discovering:
                    self._still_discovering.add(hello.node_id)
                if self.role == "discovering":
                    # The TCP half of discovery: ask every node we reach (a seed, or a
                    # node that dialled us) the same question we broadcast on UDP.
                    self.conns.send(
                        hello.node_id, self.envelope(MessageType.DISCOVER, self._discover())
                    )
                self._update_leader(now)
            case PeerDown(node_id):
                self.log.warning(
                    "link from %s closed", node_id, extra={"event": "peer_down", "peer": node_id}
                )
                self.events.add("peer_down", peer=node_id)
                self._still_discovering.discard(node_id)
                self._passed_over.discard(node_id)
                self._update_leader(now)
            case Received(env):
                self._on_message(env, now, udp_from=None)
            case UdpReceived(env, addr):
                self._on_message(env, now, udp_from=addr)
            case Tick():
                self._on_tick(now)

    def _on_message(self, env: Envelope, now: float, udp_from: Addr | None) -> None:
        if env.cluster != self.config.cluster or env.sender == self.node_id:
            return  # another cluster on the same network, or our own broadcast
        if udp_from is None:
            self.detector.heard(env.sender, now)  # any TCP message shows the peer is alive
            if env.sender in self._passed_over:
                # A leader we gave up on is talking again (for example a frozen process
                # that was resumed). It may lead again.
                self._passed_over.discard(env.sender)
                self._update_leader(now)
        if env.type is MessageType.DISCOVER:
            self._still_discovering.add(env.sender)
        elif env.sender in self._still_discovering and env.type is not MessageType.DISCOVER_REPLY:
            # It sent HEARTBEAT, GROUP_VIEW, JOIN_REQUEST or an ACK, so it finished discovery
            # and may now be picked as leader.
            self._still_discovering.discard(env.sender)
            self._update_leader(now)
        match env.type:
            case MessageType.DISCOVER:
                self._on_discover(env, udp_from)
            case MessageType.DISCOVER_REPLY:
                self._on_discover_reply(env, now, via="UDP broadcast" if udp_from else "TCP")
            case MessageType.JOIN_REQUEST:
                self._on_join_request(env, now)
            case MessageType.GROUP_VIEW:
                self._on_group_view(env)
            case MessageType.HEARTBEAT:
                self._on_heartbeat(env)
            case MessageType.HEARTBEAT_ACK:
                self._on_heartbeat_ack(env)
            case _:
                # Phases 3 to 5 add handlers here (ELECTION, MULTICAST, ...).
                self.log.debug("%s from %s: no handler yet", env.type, env.sender)

    def _on_tick(self, now: float) -> None:
        if self.role == "discovering":
            self._discovery_tick(now)
            return
        self._update_leader(now)
        if self.role == "leader":
            self._leader_tick(now)
        else:
            self._backup_tick(now)

    # -- discovery (R4) -------------------------------------------------------------------------
    def _discover(self) -> DiscoverPayload:
        me = self.me()
        return DiscoverPayload(
            node_id=me.node_id,
            rank=me.rank,
            uuid=me.uuid,
            tcp_addr=me.tcp_addr,
            api_port=me.api_port,
        )

    def _discovery_tick(self, now: float) -> None:
        if self.udp is not None and now >= self._next_discover:
            self.udp.broadcast(self.envelope(MessageType.DISCOVER, self._discover()))
            self.log.debug("broadcast DISCOVER on UDP port %d", self.config.udp_port)
            self._next_discover = now + DISCOVER_RESEND_S
        waited = now - self._discover_started
        # Finish early once we are connected to the leader and every member that was
        # reported reachable; otherwise wait the full discovery time (3 s).
        named = self._members_named_in_replies
        all_connected = all(self.conns.is_up(node_id) for node_id in named)
        if waited >= self.config.timeouts.discover_ms / 1000 or (
            self._leader_named_in_reply is not None and all_connected
        ):
            self._finish_discovery(now)

    def _finish_discovery(self, now: float) -> None:
        if self.found_via is None:
            self.log.info(
                "discovery finished: nobody answered, starting a new group",
                extra={"event": "discovery_finished"},
            )
        else:
            self.log.info(
                "discovery finished: found the cluster through %s, %d peer(s) connected",
                self.found_via,
                len(self.conns.up_peers()),
                extra={"event": "discovery_finished"},
            )
        self.events.add("discovery_finished", found_via=self.found_via)
        self.role = "backup"  # _update_leader sets the real role straight away
        self._update_leader(now)

    def _on_discover(self, env: Envelope, udp_from: Addr | None) -> None:
        asker = payload_as(env, DiscoverPayload)
        self.log.info(
            "DISCOVER from %s (%s) via %s; answering",
            asker.node_id,
            asker.tcp_addr,
            "UDP" if udp_from else "TCP",
            extra={"event": "discover_received", "peer": asker.node_id},
        )
        self.conns.dial(asker.tcp_addr)  # we will need a TCP link with it anyway
        members = {m.node_id: m for m in self.view.sorted_members()}
        members[self.node_id] = self.me()
        leader = None if self.role == "discovering" else self.leader_id
        leader_addr = members[leader].tcp_addr if leader in members else None
        reply = DiscoverReplyPayload(
            leader_id=leader,
            leader_addr=leader_addr,
            view_id=self.view.view_id,
            members=sorted(members.values(), key=lambda m: m.rank),
        )
        out = self.envelope(MessageType.DISCOVER_REPLY, reply)
        if udp_from is not None and self.udp is not None:
            self.udp.reply(out, udp_from)
        else:
            self.conns.send(env.sender, out)

    def _on_discover_reply(self, env: Envelope, now: float, via: str) -> None:
        if self.role != "discovering":
            return  # a late answer; we already know the cluster
        reply = payload_as(env, DiscoverReplyPayload)
        self.log.info(
            "DISCOVER_REPLY from %s via %s: leader %s, view %d, %d member(s)",
            env.sender,
            via,
            reply.leader_id or "unknown",
            reply.view_id,
            len(reply.members),
            extra={"event": "discover_reply", "peer": env.sender},
        )
        if self.found_via is None:
            self.found_via = via
        for member in reply.members:
            if member.node_id != self.node_id:
                self.conns.dial(member.tcp_addr)
                if member.status != "offline":
                    self._members_named_in_replies.add(member.node_id)
        self.highest_view_seen = max(self.highest_view_seen, reply.view_id)
        if reply.leader_id is not None:
            self._leader_named_in_reply = reply.leader_id
            # Start from the cluster's view, so the numbering continues and members
            # that are offline right now are not forgotten.
            if reply.view_id > 0:
                view = GroupViewPayload(
                    view_id=reply.view_id, leader_id=reply.leader_id, members=reply.members
                )
                self.view.accept(view)

    # -- who is leader (stand-in until Bully, phase 3) ------------------------------------------
    def _update_leader(self, now: float) -> None:
        if self.role == "discovering":
            return
        # A peer that is still discovering is not ready to lead, so it is left out.
        reachable = {
            nid: rank
            for nid, rank in self.conns.up_ranks().items()
            if nid not in self._still_discovering
        }
        current = self.leader_id
        if (
            current in reachable
            and self.role == "backup"
            and self.detector.status(current, now, connected=True) == "suspected"
        ):
            # Connected but silent for too long: stop following it until it talks again.
            self.log.warning(
                "leader %s is suspected; following the next highest rank",
                current,
                extra={"event": "leader_suspected", "peer": current},
            )
            self._passed_over.add(current)
        for node_id in self._passed_over:
            reachable.pop(node_id, None)
        new = pick_leader(self.node_id, self.config.rank, reachable)
        if new == current:
            return
        self.leader_id = new
        self.role = "leader" if new == self.node_id else "backup"
        self.log.info(
            "leader is now %s (highest rank we can reach)",
            new,
            extra={"event": "leader_changed", "peer": new},
        )
        self.events.add("leader_changed", leader=new)
        if new == self.node_id:
            self._become_leader(now)
        else:
            self.role = "backup"
            self.detector.heard(new, now)  # give the new leader a fair start
            self._leader_status = "healthy"
            self._send_join(now)

    def _become_leader(self, now: float) -> None:
        self.role = "leader"
        self.view.take_over(self.me(), self.highest_view_seen)
        for member in self.view.sorted_members():
            if member.node_id != self.node_id:
                self.conns.dial(member.tcp_addr)
                self.detector.heard(member.node_id, now)  # silence counts from now
        self.heartbeats.reset()
        self._install_and_send("became leader")

    # -- group view (R5) ------------------------------------------------------------------------
    def _install_and_send(self, why: str) -> None:
        """Leader only: log the new view and send it to every member."""
        self.highest_view_seen = max(self.highest_view_seen, self.view.view_id)
        self._log_view(why)
        out = self.envelope(MessageType.GROUP_VIEW, self.view.payload())
        for member in self.view.sorted_members():
            if member.node_id != self.node_id:
                self.conns.send(member.node_id, out)

    def _log_view(self, why: str) -> None:
        self.log.info(
            "group view %d (leader %s, %s): %s",
            self.view.view_id,
            self.view.leader_id,
            why,
            self.view.describe(),
            extra={"event": "view_installed"},
        )
        self.events.add(
            "view_installed",
            view_id=self.view.view_id,
            leader=self.view.leader_id,
            members={m.node_id: m.status for m in self.view.sorted_members()},
        )

    def _send_join(self, now: float) -> None:
        if self.leader_id is None:
            return
        me = self.me()
        join = JoinRequestPayload(
            node_id=me.node_id,
            rank=me.rank,
            uuid=me.uuid,
            tcp_addr=me.tcp_addr,
            api_port=me.api_port,
        )
        self.conns.send(self.leader_id, self.envelope(MessageType.JOIN_REQUEST, join))
        self._last_join_sent = now

    def _on_join_request(self, env: Envelope, now: float) -> None:
        if self.role != "leader":
            self.log.debug("JOIN_REQUEST from %s but we are not leader; ignored", env.sender)
            return
        join = payload_as(env, JoinRequestPayload)
        member = MemberInfo(
            node_id=join.node_id,
            rank=join.rank,
            uuid=join.uuid,
            tcp_addr=join.tcp_addr,
            api_port=join.api_port,
        )
        self.detector.heard(member.node_id, now)
        if self.view.add_or_update(member):
            self._install_and_send(f"{member.node_id} joined")
        else:  # already in the view: just send it again
            self.conns.send(env.sender, self.envelope(MessageType.GROUP_VIEW, self.view.payload()))

    def _on_group_view(self, env: Envelope) -> None:
        view = payload_as(env, GroupViewPayload)
        self.highest_view_seen = max(self.highest_view_seen, view.view_id)
        if self.role != "backup" or env.sender != self.leader_id:
            self.log.debug(
                "GROUP_VIEW %d from %s ignored (not our leader)", view.view_id, env.sender
            )
            return
        if self.view.accept(view):
            self._log_view(f"from {env.sender}")
            for member in view.members:
                if member.node_id != self.node_id:
                    self.conns.dial(member.tcp_addr)  # every node keeps a link to every member

    # -- heartbeats (R6) ------------------------------------------------------------------------
    def _leader_tick(self, now: float) -> None:
        statuses = {
            m.node_id: self.detector.status(m.node_id, now, connected=self.conns.is_up(m.node_id))
            for m in self.view.sorted_members()
            if m.node_id != self.node_id
        }
        if self.view.set_statuses(statuses):
            self._install_and_send("member status changed")
        if self.heartbeats.due(now):
            # To every connected peer, not only to members: a node that has just finished
            # discovery learns from this HEARTBEAT that we lead, and then sends JOIN_REQUEST.
            beat = self.envelope(MessageType.HEARTBEAT, HeartbeatPayload(view_id=self.view.view_id))
            for node_id in self.conns.up_peers():
                self.conns.send(node_id, beat)

    def _backup_tick(self, now: float) -> None:
        leader = self.leader_id
        if leader is None:
            return
        joined = self.view.leader_id == leader and self.node_id in self.view.members
        if not joined and now - self._last_join_sent >= JOIN_RESEND_S:
            self._send_join(now)
        status = self.detector.status(leader, now, connected=self.conns.is_up(leader))
        if status != self._leader_status:
            self._leader_status = status
            level = self.log.info if status == "healthy" else self.log.warning
            level(
                "leader %s looks %s (last heard %.1f s ago)",
                leader,
                status,
                self.detector.silence(leader, now) or 0.0,
                extra={"event": "leader_health", "peer": leader},
            )
            self.events.add("leader_health", leader=leader, status=status)

    def _on_heartbeat(self, env: Envelope) -> None:
        if self.role != "backup" or env.sender != self.leader_id:
            return
        ack = HeartbeatAckPayload(view_id=self.view.view_id, view_leader=self.view.leader_id)
        self.conns.send(env.sender, self.envelope(MessageType.HEARTBEAT_ACK, ack))

    def _on_heartbeat_ack(self, env: Envelope) -> None:
        if self.role != "leader":
            return
        ack = payload_as(env, HeartbeatAckPayload)
        self.highest_view_seen = max(self.highest_view_seen, ack.view_id)
        mine = self.view.view_id
        if ack.view_id > mine or (ack.view_id == mine and ack.view_leader != self.node_id):
            # The member holds a view we did not make with a number we cannot beat yet
            # (for example from a leader before us). Renumber ours above it and resend.
            self.view.jump_above(ack.view_id)
            self._install_and_send(f"{env.sender} had view {ack.view_id}; renumbered above it")
        elif ack.view_id < mine:
            self.conns.send(env.sender, self.envelope(MessageType.GROUP_VIEW, self.view.payload()))
