"""Start, run and stop one node (requirement R1, blueprint sections 3 and 6).

One node = one OS process = one asyncio event loop.

All events that change node state go through ONE bounded queue and are
handled one at a time, in the order the log shows them. That means no locks
and no hidden races, and the console log reads like a story. The network code
(TCP and UDP) only puts events on the queue.

Events: peer up, peer down, TCP message received, UDP datagram received, a
line of chat typed by the local user, and a 50 ms timer tick.

The six node states (blueprint section 6). ``role`` is worked out from a few
facts in one place (see the ``role`` property), so it can never disagree with them.

``discovering``
    Broadcasts DISCOVER on UDP every second and sends DISCOVER over TCP to
    every seed it reaches. Dials every member named in the answers. Stops
    after 3 s, or earlier once it is connected to the leader and every member
    named in the answers. A leader was named -> ``syncing``; none -> ``electing``.
``syncing``
    Follows a leader but is not in that leader's group view yet, or still
    lacks messages the leader has committed. Sends JOIN_REQUEST until it is in
    the view, and SYNC_REQUEST for what it missed. Then it is in sync -> ``backup``.
    If its own rank is higher than the leader's, it now starts an election and
    takes over (R8), so it never leads with an old history.
``backup``
    Installs every newer GROUP_VIEW and answers HEARTBEAT with HEARTBEAT_ACK.
    Stores each MULTICAST, sends ACK and NACK, delivers committed messages.
    Leader silent for 2 s -> ``electing``.
``electing`` and ``waiting``
    The two phases of a Bully election (``election/bully.py``).
``leader``
    Won the election. Owns the group view, adds members on JOIN_REQUEST,
    sends GROUP_VIEW on every change and HEARTBEAT every 500 ms. First collects
    the group's state (``replication/recovery.py``), then numbers, multicasts and
    commits chat messages (``replication/primary_backup.py``). Without answers
    from a majority it stays leader but numbers nothing.

Epochs (R9): COORDINATOR, HEARTBEAT, GROUP_VIEW, MULTICAST and COMMIT from a
leader older than the one we follow are ignored, and the log says so.

Storage (R18): the node opens its own SQLite file (``db_path``) at start. Its
uuid, the highest epoch it has seen, the last leader it followed and the group's
members are kept there, so all of them survive a restart.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
import time
import uuid
from collections import deque
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel

from dchat.api.server import ApiServer, make_app
from dchat.api.websocket import Hub
from dchat.discovery.group_view import GroupView
from dchat.election.bully import Bully
from dchat.election.heartbeat import FailureDetector, HeartbeatTimer
from dchat.monitoring.events import EventLog
from dchat.monitoring.logger import NodeLogger
from dchat.network.connections import Connections, NetEvent, PeerDown, PeerUp, Received
from dchat.network.udp_discovery import Addr, UdpDiscovery
from dchat.node.clock import Clock, MonotonicClock
from dchat.node.config import NodeConfig, split_addr
from dchat.protocol.messages import (
    AckPayload,
    AnswerPayload,
    ChatMessage,
    ClientAckPayload,
    ClientForwardPayload,
    CommitPayload,
    CoordinatorPayload,
    DiscoverPayload,
    DiscoverReplyPayload,
    ElectionPayload,
    Envelope,
    GroupViewPayload,
    HeartbeatAckPayload,
    HeartbeatPayload,
    HelloPayload,
    JoinRequestPayload,
    MemberInfo,
    MessageType,
    MulticastPayload,
    NackPayload,
    PeerStatus,
    StateQueryPayload,
    StateReportPayload,
    SyncRequestPayload,
    SyncResponsePayload,
    make_envelope,
)
from dchat.protocol.validation import payload_as
from dchat.replication.primary_backup import Replicator
from dchat.storage.database import Database, Entry

EVENT_QUEUE_MAX = 10_000
TICK_SECONDS = 0.05
DISCOVER_RESEND_S = 1.0  # UDP may lose a DISCOVER, so we ask again every second
JOIN_RESEND_S = 1.0  # ... and the same for JOIN_REQUEST until the leader's view has us

Role = Literal["discovering", "syncing", "backup", "electing", "waiting", "leader"]


@dataclass(frozen=True)
class Tick:
    now: float


@dataclass(frozen=True)
class UdpReceived:
    envelope: Envelope
    addr: Addr


@dataclass(frozen=True)
class ChatInput:
    """A user of this node sent a chat message (from its terminal or through the HTTP API)."""

    message: ChatMessage


NodeEventT = NetEvent | UdpReceived | ChatInput | Tick


class NodeManager:
    def __init__(
        self,
        config: NodeConfig,
        clock: Clock | None = None,
        *,
        allow_fault_commands: bool = False,
    ) -> None:
        self.config = config
        self.clock = clock or MonotonicClock()
        self.db = Database(config.db_path, config.node_id)  # this node's own SQLite file
        saved = self.db.load_state()
        self.node_uuid = saved.node_uuid  # created on the first start, then kept
        self._discovering = True  # True until discovery has finished
        self._synced = False  # True once the leader we follow has us in its group view
        self.events = EventLog()  # what happened here, for the dashboard; the logger fills it
        self.log = NodeLogger(
            config.node_id, lambda: (self.role, self.epoch), on_event=self.events.add
        )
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

        self.hub = Hub(self)  # the browsers connected to this node (phase 6)
        self.api: ApiServer | None = None  # web pages, WebSocket and HTTP API
        if config.api_port:
            app = make_app(self, self.hub, allow_fault_commands=allow_fault_commands)
            self.api = ApiServer(app, config.bind_host, config.api_port)

        # Phase 2 state.
        self.view = GroupView()
        self._view_epoch = -1  # the epoch of the leader that sent us our current view
        # The members we knew before a restart, all offline until we hear from them, so a
        # node that restarts alone still knows it is not a majority (phase 5).
        self.highest_view_seen, saved_members = self.db.load_view()
        self.view.learn(saved_members)
        self.detector = FailureDetector(
            delayed_after=t.delayed_ms / 1000, suspected_after=t.leader_timeout_ms / 1000
        )
        self.heartbeats = HeartbeatTimer(t.heartbeat_ms / 1000)
        self._leader_timeout = t.leader_timeout_ms / 1000  # leader silent this long -> election
        self.found_via: str | None = None  # "UDP broadcast" or "TCP" once someone answered
        self._discover_started = 0.0
        self._next_discover = 0.0
        self._leader_named_in_reply: tuple[str, int, int] | None = None  # (id, rank, epoch)
        self._members_named_in_replies: set[str] = set()  # reachable members we should connect to
        self._last_join_sent = 0.0
        self._leader_status: PeerStatus = "healthy"  # a backup's own judgment of its leader

        # Phase 3 state: the Bully election owns the leader id, its rank and the epoch.
        self.bully = Bully(
            config.node_id,
            config.rank,
            send=self._send_payload,
            peers=self._election_peers,
            answer_timeout=t.election_answer_ms / 1000,
            coordinator_timeout=t.coordinator_wait_ms / 1000,
            log=self.log,
            save_epoch=self.db.save_epoch,
            save_leader=self.db.save_leader,
        )
        # Never pick an epoch we used before a restart, never follow an older leader again.
        self.bully.restore(saved.leader_epoch, saved.leader_rank, saved.epoch)
        self.old_epoch_ignored = 0  # how many messages from an older epoch we dropped
        self._old_epoch_logged: set[tuple[str, int]] = set()  # log each old leader only once

        # Phase 4: sequencer, reliable multicast, hold-back queue, majority commit.
        self.replicator = Replicator(
            config.node_id,
            self.db,
            send=self._send_payload,
            leader=lambda: self.leader_id,
            stamp=lambda: (self.bully.epoch, self.bully.leader_rank),
            members=lambda: list(self.view.members),
            reachable=lambda node_id: self.conns.is_up(node_id),
            on_deliver=self._on_deliver,
            connected=lambda: self.conns.up_peers(),
            known_members=self._known_members,
            on_recovered=self._on_recovered,
            on_answer=self.hub.answer,
            retransmit_after=t.retransmit_ms / 1000,
            majority_timeout=t.leader_timeout_ms / 1000,
            log=self.log,
        )
        # The last messages delivered in this run, for the tests.
        self.delivered: deque[Entry] = deque(maxlen=10_000)

        self._leader_has_majority = False  # what our leader's last HEARTBEAT said (phase 5)
        # Who is online at the other nodes (phase 6). Only shown, never used by an algorithm.
        self._users_elsewhere: dict[str, list[str]] = {}
        self._started_at = self.clock.now()
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []

    # -- helpers ------------------------------------------------------------------------------
    @property
    def node_id(self) -> str:
        return self.config.node_id

    @property
    def role(self) -> Role:
        """The node state, worked out from discovery, the election and the sync step."""
        if self._discovering:
            return "discovering"
        if self.bully.phase != "idle":
            return self.bully.phase  # "electing" or "waiting"
        if self.bully.is_leader:
            return "leader"
        return "backup" if self._synced else "syncing"

    @property
    def leader_id(self) -> str | None:
        return self.bully.leader_id

    @property
    def epoch(self) -> int:
        """The epoch of the leader we follow (our own epoch when we lead)."""
        return self.bully.epoch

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

    def _send_payload(self, node_id: str, msg_type: MessageType, payload: BaseModel) -> None:
        self.conns.send(node_id, self.envelope(msg_type, payload))

    def _election_peers(self) -> dict[str, int]:
        """node_id -> rank of every connected peer.

        A peer that is still discovering gets our ELECTION too, but ignores it, so to
        us it looks like a node that did not answer in time. That is the same result
        as leaving it out, without having to track who is still discovering.
        """
        return self.conns.up_ranks()

    def _known_members(self) -> list[MemberInfo]:
        """Everybody we know, ourselves included, for our STATE_REPORT."""
        return sorted([*self.view.others(self.node_id), self.me()], key=lambda m: m.rank)

    def make_hello(self) -> Envelope:
        me = self.me()
        hello = HelloPayload(
            node_id=me.node_id,
            rank=me.rank,
            uuid=me.uuid,
            tcp_addr=me.tcp_addr,
            api_port=me.api_port,
            discovering=self._discovering,
        )
        return self.envelope(MessageType.HELLO, hello)

    def put_event(self, event: NodeEventT) -> None:
        """Called from network code. Never blocks; a full queue drops the event loudly."""
        try:
            self.queue.put_nowait(event)
        except asyncio.QueueFull:
            self.log.error("event queue full; dropped %s", type(event).__name__)

    def status(self) -> dict[str, Any]:
        """A snapshot for the tests and for ``GET /status``."""
        now = self.clock.now()
        role = self.role
        r = self.replicator
        if role == "leader":
            can_deliver = r.may_number(now)
        else:  # a backup only knows what its leader last told it
            fresh = self._leader_status == "healthy" and self._synced
            can_deliver = role == "backup" and fresh and self._leader_has_majority
        return {
            "node_id": self.node_id,
            "rank": self.config.rank,
            "role": role,
            "majority": can_deliver,
            "collecting_state": r.collector is not None,
            "waiting_messages": len(r.outbox),
            "cut_off_from": sorted(self.conns.cut),
            "leader": self.leader_id,
            "epoch": self.epoch,
            "view_id": self.view.view_id,
            "members": {m.node_id: m.status for m in self.view.sorted_members()},
            "found_via": self.found_via,
            "last_seq": self.replicator.sequencer.last_seq,
            "stored_seq": self.replicator.stored_seq,
            "committed_seq": self.replicator.committed_seq,
            "delivered_seq": self.replicator.delivered_seq,
        }

    def dashboard_status(self) -> dict[str, Any]:
        """``GET /status``: the snapshot plus what only the dashboard shows."""
        r = self.replicator
        return {
            **self.status(),
            "run": self.events.run,
            "uptime_s": round(self.clock.now() - self._started_at, 1),
            "nodes": self.web_nodes(),
            "browsers": len(self.hub),
            "users": self.users_online(),
            "counters": {
                "retransmitted": r.retransmitted,
                "duplicates_ignored": r.duplicates_ignored,
                "nacks_sent": r.nacks_sent,
                "synced_by_batch": r.synced_by_batch,
                "conflicts": r.conflicts,
                "old_epoch_ignored": self.old_epoch_ignored,
            },
        }

    def web_nodes(self) -> list[dict[str, Any]]:
        """Every node we know that serves web pages: where a browser can go if we die."""
        members = {m.node_id: m for m in [self.me(), *self.view.sorted_members()]}
        return [
            {
                "node_id": m.node_id,
                "rank": m.rank,
                "host": split_addr(m.tcp_addr)[0],
                "api_port": m.api_port,
                "status": m.status,
            }
            for m in sorted(members.values(), key=lambda m: m.rank)
            if m.api_port
        ]

    def users_online(self) -> dict[str, list[str]]:
        """node_id -> the users whose browsers are connected there.

        We know our own. The rest comes with the heartbeats: members name theirs in
        HEARTBEAT_ACK, and the leader sends the whole list back in HEARTBEAT.
        """
        users = {self.node_id: self.hub.usernames()}
        if self.role == "leader" or self._leader_status == "healthy":
            for node_id, names in self._users_elsewhere.items():
                member = self.view.members.get(node_id)
                if node_id != self.node_id and member and member.status == "healthy":
                    users[node_id] = names
        return {node_id: names for node_id, names in users.items() if names}

    def submit(
        self,
        username: str,
        content: str,
        *,
        message_id: str | None = None,
        client_id: str | None = None,
        client_ts: float | None = None,
    ) -> str:
        """A local user sends a chat message. Returns its message_id.

        A browser chooses the ``message_id`` itself, because it may have to send the same
        message again through another node. The id makes sure it is numbered only once.
        """
        message = ChatMessage(
            message_id=message_id or str(uuid.uuid4()),
            client_id=client_id or f"user-{self.node_id}",
            username=username,
            content=content,
            client_ts=time.time() if client_ts is None else client_ts,
        )
        self.put_event(ChatInput(message))
        return message.message_id

    def messages_after(self, seq: int, limit: int) -> list[dict[str, Any]]:
        """Delivered messages with a number above ``seq``, for the HTTP API."""
        return [
            {
                "seq": e.seq,
                "message_id": e.message.message_id,
                "username": e.message.username,
                "content": e.message.content,
                "client_ts": e.message.client_ts,
            }
            for e in self.entries_after(seq, limit)
        ]

    def entries_after(self, seq: int, limit: int) -> list[Entry]:
        return self.db.entries(seq + 1, self.replicator.delivered_seq, limit)

    def cut_off_from(self, node_ids: set[str]) -> None:
        """Simulate a network split: from now on we cannot reach these nodes (empty = healed)."""
        self.conns.cut = node_ids - {self.node_id}
        self.log.warning(
            "SIMULATED NETWORK SPLIT: cut off from %s",
            ", ".join(sorted(self.conns.cut)) or "nobody (healed)",
            extra={"event": "simulated_split"},
        )

    # -- lifecycle ----------------------------------------------------------------------------
    async def start(self) -> None:
        if self.api is not None:
            await self.api.start()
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
        r = self.replicator
        self.log.info(
            "database %s: %d message(s), committed up to #%d, delivered up to #%d, epoch %d",
            self.config.db_path,
            self.db.last_seq(),
            r.committed_seq,
            r.delivered_seq,
            self.bully.highest_epoch_seen,
            extra={"event": "database_opened"},
        )
        self.begin(self.clock.now())
        loop = asyncio.get_running_loop()
        self._tasks = [
            loop.create_task(self._event_loop(), name="events"),
            loop.create_task(self._ticker(), name="ticker"),
        ]
        for seed in self.config.seeds:
            self.conns.dial(seed)
        for member in self.view.others(self.node_id):
            self.conns.dial(member.tcp_addr)  # who we knew before a restart

    def begin(self, now: float) -> None:
        """The part of starting that needs no sockets (the simulation tests use it too)."""
        self.replicator.deliver_saved()
        self._discover_started = now
        self._next_discover = now

    async def stop(self) -> None:
        self.log.info("shutting down", extra={"event": "node_stopping"})
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with suppress(asyncio.CancelledError):
                await task
        await self.hub.close()  # tells every browser to go to another node
        if self.api is not None:
            await self.api.stop()
        if self.udp is not None:
            await self.udp.stop()
        await self.conns.stop()
        self.db.close()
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
                self.detector.heard(hello.node_id, now)
                self.replicator.acks.forget(hello.node_id)  # it may have restarted
                if self.role == "discovering":
                    # The TCP half of discovery: ask every node we reach (a seed, or a
                    # node that dialled us) the same question we broadcast on UDP.
                    self.conns.send(
                        hello.node_id, self.envelope(MessageType.DISCOVER, self._discover())
                    )
            case PeerDown(node_id):
                self.log.warning(
                    "link from %s closed", node_id, extra={"event": "peer_down", "peer": node_id}
                )
            case Received(env):
                self._on_message(env, now, udp_from=None)
            case UdpReceived(env, addr):
                self._on_message(env, now, udp_from=addr)
            case ChatInput(message):
                self.replicator.submit(message, now)
            case Tick():
                self._on_tick(now)

    def _on_message(self, env: Envelope, now: float, udp_from: Addr | None) -> None:
        if env.cluster != self.config.cluster or env.sender == self.node_id:
            return  # another cluster on the same network, or our own broadcast
        if env.sender in self.conns.cut:
            return  # a simulated network split (see Connections.cut)
        self.bully.saw_epoch(env.epoch)  # so our next epoch is above every epoch in use
        if udp_from is None:
            self.detector.heard(env.sender, now)  # any TCP message shows the peer is alive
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
                self._on_heartbeat(env, now)
            case MessageType.HEARTBEAT_ACK:
                self._on_heartbeat_ack(env)
            case MessageType.ELECTION:
                self._on_election(env, now)
            case MessageType.ANSWER:
                self._on_answer(env, now)
            case MessageType.COORDINATOR:
                self._on_coordinator(env, now)
            case (
                MessageType.CLIENT_FORWARD
                | MessageType.CLIENT_ACK
                | MessageType.MULTICAST
                | MessageType.ACK
                | MessageType.NACK
                | MessageType.COMMIT
                | MessageType.STATE_QUERY
                | MessageType.STATE_REPORT
                | MessageType.SYNC_REQUEST
                | MessageType.SYNC_RESPONSE
            ):
                self._on_chat_message(env, now)
            case _:
                self.log.debug("%s from %s: no handler yet", env.type, env.sender)

    def _on_tick(self, now: float) -> None:
        if self.role == "discovering":
            self._discovery_tick(now)
            return
        if self.bully.tick(now):  # the election time-out ran out and nobody higher answered
            self._become_leader(now)
        if self.role == "leader":
            self._leader_tick(now)
        else:
            self._backup_tick(now)
        self.replicator.tick(now)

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
        self._discovering = False
        if self._leader_named_in_reply is not None:
            leader, rank, epoch = self._leader_named_in_reply
            self._on_claim(leader, rank, epoch, now, "DISCOVER_REPLY")
        else:
            self.bully.start_election(now, "discovery found no leader")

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
        # Name the leader only while we follow one (not while an election is running).
        leader = self.leader_id if self.role in ("leader", "backup", "syncing") else None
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
        self.bully.saw_epoch(env.epoch)
        leader_rank = next((m.rank for m in reply.members if m.node_id == reply.leader_id), None)
        if reply.leader_id == self.node_id:
            return  # they still follow us from before our restart; we must be elected again
        if reply.leader_id is not None and leader_rank is not None:
            # The replier follows this leader, so its envelope carries that leader's epoch.
            self._leader_named_in_reply = (reply.leader_id, leader_rank, env.epoch)
        # Members that are offline right now are not forgotten. We only add: the reply must
        # not make the group we know smaller, or the majority would shrink.
        self.view.learn(m for m in reply.members if m.node_id != self.node_id)

    # -- Bully election and epochs (R7, R8, R9) ------------------------------------------------
    def _on_election(self, env: Envelope, now: float) -> None:
        rank = payload_as(env, ElectionPayload).rank
        if self.role == "discovering":
            if rank < self.config.rank:
                # We are alive and higher, so we ANSWER. We do not start an election yet:
                # when discovery ends we either follow the leader it found, or elect.
                self.log.info(
                    "ELECTION from %s while discovering; sending ANSWER",
                    env.sender,
                    extra={"event": "election_received", "peer": env.sender},
                )
                answer = AnswerPayload(rank=self.config.rank)
                self._send_payload(env.sender, MessageType.ANSWER, answer)
            return
        # While syncing we leave the election to others (R8), unless our own leader asks:
        # then it does not lead any more, and waiting for it would block everybody.
        may_start = self.role != "syncing" or env.sender == self.leader_id
        self.bully.on_election(now, env.sender, rank, may_start=may_start)

    def _on_answer(self, env: Envelope, now: float) -> None:
        payload_as(env, AnswerPayload)  # checked, but the sender is all we need
        self.bully.on_answer(now, env.sender)

    def _on_coordinator(self, env: Envelope, now: float) -> None:
        if self.role == "discovering":
            self.bully.saw_epoch(env.epoch)  # we learn the leader from DISCOVER_REPLY instead
            return
        rank = payload_as(env, CoordinatorPayload).rank
        self._on_claim(env.sender, rank, env.epoch, now, "COORDINATOR")

    def _on_claim(self, sender: str, rank: int, epoch: int, now: float, what: str) -> bool:
        """``sender`` says it leads in ``epoch``. Returns False if we ignore the claim."""
        was_leader = self.bully.is_leader
        result = self.bully.on_claim(sender, rank, epoch, coordinator=what == "COORDINATOR")
        if result == "old":
            self._ignore_old_epoch(sender, what, epoch)
            return False
        if result == "lower":
            self.log.info(
                "%s from lower rank %s ignored: we are holding an election and outrank it",
                what,
                sender,
                extra={"event": "lower_claim_ignored", "peer": sender},
            )
            return False
        if result == "new":
            self._synced = False  # we must be in the new leader's view before we count as synced
            self.log.info(
                "%s from %s: following leader %s (rank %d), epoch %d%s",
                what,
                sender,
                sender,
                rank,
                epoch,
                "; stepping down" if was_leader else "",
                extra={"event": "leader_changed", "peer": sender},
            )
            if rank < self.config.rank:
                self.log.info(
                    "we outrank %s; we take over by Bully once we are in sync with it",
                    sender,
                    extra={"event": "takeover_pending", "peer": sender},
                )
            self.detector.heard(sender, now)  # give the new leader a fair start
            self._leader_status = "healthy"
            self._send_join(now)
            self.replicator.new_leader(now)  # resend our unacknowledged chat messages to it
        return True

    def _ignore_old_epoch(self, sender: str, what: str, epoch: int) -> None:
        """R9: a message from a leader older than ours is dropped. Logged once per leader."""
        self.old_epoch_ignored += 1
        if (sender, epoch) in self._old_epoch_logged:
            return
        self._old_epoch_logged.add((sender, epoch))
        self.log.warning(
            "%s from %s ignored: old epoch %d (we follow %s, epoch %d, rank %d)",
            what,
            sender,
            epoch,
            self.leader_id,
            self.epoch,
            self.bully.leader_rank,
            extra={"event": "old_epoch_ignored", "peer": sender},
        )

    def _become_leader(self, now: float) -> None:
        """We won the election: take over the group view and announce it."""
        self._synced = True
        self.view.take_over(self.me(), self.highest_view_seen)
        self._view_epoch = self.epoch
        for member in self.view.sorted_members():
            if member.node_id != self.node_id:
                self.conns.dial(member.tcp_addr)
                self.detector.heard(member.node_id, now)  # silence counts from now
        self.heartbeats.reset()
        self._install_and_send(f"won the election, epoch {self.epoch}")
        self.replicator.become_leader(now)  # collects the group's state first (R15)

    def _on_recovered(self, reported: list[MemberInfo], now: float) -> None:
        """State collected: whoever the reports named belongs to the group, so add them."""
        if self.view.learn(m for m in reported if m.node_id != self.node_id):
            for member in self.view.others(self.node_id):
                self.conns.dial(member.tcp_addr)
                self.detector.watch(member.node_id, now)
            self.view.view_id += 1
            self._install_and_send("members named in the state reports")

    def _sync_tick(self, now: float) -> None:
        """Syncing: are we in our leader's group view yet? Then we are in sync (R8).

        "In sync" means: we follow the leader's epoch, its group view includes us,
        and we hold every message it has committed. The replicator fetches missing
        ones with SYNC_REQUEST (R16).
        """
        leader = self.leader_id
        joined = (
            self.view.leader_id == leader
            and self._view_epoch == self.epoch
            and self.node_id in self.view.members
        )
        if not joined:
            if now - self._last_join_sent >= JOIN_RESEND_S:
                self._send_join(now)
            return
        if not self.replicator.caught_up:
            return  # still fetching what we missed (see replicator.tick)
        self._synced = True
        self.log.info(
            "in sync with leader %s (epoch %d, view %d, messages up to #%d)",
            leader,
            self.epoch,
            self.view.view_id,
            self.replicator.stored_seq,
            extra={"event": "synced", "peer": leader},
        )
        if self.config.rank > self.bully.leader_rank:
            # Bully on recovery: a higher rank takes over, but only now that it is in sync.
            self.bully.start_election(now, f"we outrank leader {leader} and are now in sync")

    # -- group view (R5) ------------------------------------------------------------------------
    def _install_and_send(self, why: str) -> None:
        """Leader only: log the new view and send it to every member."""
        self.highest_view_seen = max(self.highest_view_seen, self.view.view_id)
        self._record_view(why)
        out = self.envelope(MessageType.GROUP_VIEW, self.view.payload())
        for member in self.view.sorted_members():
            if member.node_id != self.node_id:
                self.conns.send(member.node_id, out)

    def _record_view(self, why: str) -> None:
        """A new view is in force: save it, log it."""
        self.db.save_view(self.view.view_id, self.view.sorted_members())  # phase 5
        self.log.info(
            "group view %d (leader %s, %s): %s",
            self.view.view_id,
            self.view.leader_id,
            why,
            self.view.describe(),
            extra={"event": "view_installed"},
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
            last_seq=self.replicator.stored_seq,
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
        if env.epoch < self.epoch:
            self._ignore_old_epoch(env.sender, "GROUP_VIEW", env.epoch)
            return
        if self.bully.is_leader or env.sender != self.leader_id or env.epoch != self.epoch:
            self.log.debug(
                "GROUP_VIEW %d from %s ignored (not our leader)", view.view_id, env.sender
            )
            return
        # The first view from a leader's epoch always replaces a view from an older epoch.
        if self.view.accept(view, force=self._view_epoch != env.epoch):
            self._view_epoch = env.epoch
            self._record_view(f"from {env.sender}")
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
            # A HEARTBEAT carries our epoch (in the envelope) and rank, so a node that
            # missed our COORDINATOR treats it as one (see _on_heartbeat).
            beat = self.envelope(
                MessageType.HEARTBEAT,
                HeartbeatPayload(
                    view_id=self.view.view_id,
                    rank=self.config.rank,
                    committed_seq=self.replicator.committed_seq,  # repeats COMMIT (R11)
                    majority=self.replicator.may_number(now),
                    users=self.users_online(),
                ),
            )
            for node_id in self.conns.up_peers():
                self.conns.send(node_id, beat)

    def _backup_tick(self, now: float) -> None:
        """Every role except leader: watch the leader, sync, and start an election if needed."""
        leader = self.leader_id
        if leader is None:
            if self.bully.phase == "idle":
                # The leader we were told about is older than one we followed before (R9).
                self.bully.start_election(now, "no leader we may follow")
            return
        if self.role == "syncing":
            self._sync_tick(now)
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
        silence = self.detector.silence(leader, now)
        if self.bully.phase == "idle" and silence is not None and silence > self._leader_timeout:
            # R7: no HEARTBEAT (or anything else) from the leader for 2 s.
            self.bully.start_election(now, f"leader {leader} silent for {silence:.1f} s")

    def _on_heartbeat(self, env: Envelope, now: float) -> None:
        if self.role == "discovering":
            self.bully.saw_epoch(env.epoch)
            return
        beat = payload_as(env, HeartbeatPayload)
        # From our own leader this is the normal case ("same"). From anyone else it is a
        # claim to lead: newer than our leader means we missed a COORDINATOR, so we follow;
        # older means a deposed leader that has not noticed yet, so we ignore it (R9).
        if not self._on_claim(env.sender, beat.rank, env.epoch, now, "HEARTBEAT"):
            return
        self._leader_has_majority = beat.majority
        self._users_elsewhere = dict(beat.users)
        self.replicator.on_commit(beat.committed_seq, now)  # a lost COMMIT is repaired here
        ack = HeartbeatAckPayload(
            view_id=self.view.view_id,
            view_leader=self.view.leader_id,
            stored_seq=self.replicator.stored_seq,  # a lost ACK is repaired here
            users=self.hub.usernames(),
        )
        self.conns.send(env.sender, self.envelope(MessageType.HEARTBEAT_ACK, ack))

    def _on_heartbeat_ack(self, env: Envelope) -> None:
        if self.role != "leader" or env.epoch != self.epoch:
            return  # not for us, or from a member that still follows an older leader
        ack = payload_as(env, HeartbeatAckPayload)
        self.replicator.on_ack(env.sender, ack.stored_seq, self.clock.now())
        self._users_elsewhere[env.sender] = list(ack.users)
        self.highest_view_seen = max(self.highest_view_seen, ack.view_id)
        mine = self.view.view_id
        if ack.view_id > mine or (ack.view_id == mine and ack.view_leader != self.node_id):
            # The member holds a view we did not make with a number we cannot beat yet
            # (for example from a leader before us). Renumber ours above it and resend.
            self.view.jump_above(ack.view_id)
            self._install_and_send(f"{env.sender} had view {ack.view_id}; renumbered above it")
        elif ack.view_id < mine:
            self.conns.send(env.sender, self.envelope(MessageType.GROUP_VIEW, self.view.payload()))

    # -- chat messages: sequencer, reliable multicast, delivery (R10 to R14) -------------------
    def _on_chat_message(self, env: Envelope, now: float) -> None:
        """Route chat and recovery messages to the replicator, after the epoch checks (R9)."""
        r = self.replicator
        match env.type:
            case MessageType.CLIENT_FORWARD:
                r.on_client_forward(env.sender, payload_as(env, ClientForwardPayload), now)
            case MessageType.CLIENT_ACK:
                r.on_client_ack(payload_as(env, ClientAckPayload))
            case (
                MessageType.MULTICAST
                | MessageType.COMMIT
                | MessageType.STATE_QUERY
                | MessageType.SYNC_RESPONSE
            ):
                # Only from the leader we follow, in its epoch.
                if env.epoch < self.epoch:
                    self._ignore_old_epoch(env.sender, env.type, env.epoch)
                elif env.sender != self.leader_id or env.epoch != self.epoch:
                    self.log.debug("%s from %s ignored (not our leader)", env.type, env.sender)
                elif env.type is MessageType.MULTICAST:
                    r.on_multicast(env.sender, payload_as(env, MulticastPayload), now)
                elif env.type is MessageType.STATE_QUERY:
                    r.on_state_query(env.sender, payload_as(env, StateQueryPayload))
                elif env.type is MessageType.SYNC_RESPONSE:
                    r.on_sync_response(env.sender, payload_as(env, SyncResponsePayload), now)
                else:
                    r.on_commit(payload_as(env, CommitPayload).up_to_seq, now)
            case (
                MessageType.ACK
                | MessageType.NACK
                | MessageType.STATE_REPORT
                | MessageType.SYNC_REQUEST
            ):
                # Only to a leader, from a member that follows us in our epoch.
                if self.role != "leader" or env.epoch != self.epoch:
                    self.log.debug("%s from %s ignored (not for this epoch)", env.type, env.sender)
                elif env.type is MessageType.ACK:
                    r.on_ack(env.sender, payload_as(env, AckPayload).stored_seq, now)
                elif env.type is MessageType.STATE_REPORT:
                    r.on_state_report(env.sender, payload_as(env, StateReportPayload), now)
                elif env.type is MessageType.SYNC_REQUEST:
                    r.on_sync_request(env.sender, payload_as(env, SyncRequestPayload), now)
                else:
                    r.on_nack(env.sender, payload_as(env, NackPayload))

    def _on_deliver(self, entry: Entry) -> None:
        """A committed message, in number order. Every browser session sends it on."""
        m = entry.message
        self.log.info(
            "DELIVER #%d %s: %s",
            entry.seq,
            m.username,
            m.content,
            extra={"event": "delivered", "seq": entry.seq},
        )
        self.delivered.append(entry)
        self.hub.wake()
