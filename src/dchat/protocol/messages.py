"""Message shapes between server nodes (blueprint sections 5.2 and 5.4).

Every TCP frame carries one ``Envelope``. The ``payload`` depends on ``type``.
Pydantic checks the shape; anything that does not fit is dropped and logged.

Each payload model is added in the phase that first uses it: HELLO in
phase 1; DISCOVER, DISCOVER_REPLY, JOIN_REQUEST, GROUP_VIEW, HEARTBEAT and
HEARTBEAT_ACK in phase 2; ELECTION, ANSWER and COORDINATOR in phase 3;
CLIENT_FORWARD, CLIENT_ACK, MULTICAST, ACK, NACK and COMMIT in phase 4 (see
docs/progress.md).
"""

from __future__ import annotations

import uuid
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

PROTOCOL_VERSION = 1


class MessageType(StrEnum):
    """Every message type of our protocol, with the lecture it comes from."""

    DISCOVER = "DISCOVER"  # UDP broadcast, dynamic discovery
    DISCOVER_REPLY = "DISCOVER_REPLY"  # UDP unicast
    HELLO = "HELLO"  # first frame on every TCP connection (06)
    JOIN_REQUEST = "JOIN_REQUEST"
    GROUP_VIEW = "GROUP_VIEW"  # 10, 13
    HEARTBEAT = "HEARTBEAT"  # 14
    HEARTBEAT_ACK = "HEARTBEAT_ACK"  # 14
    ELECTION = "ELECTION"  # Bully, 12
    ANSWER = "ANSWER"  # Bully, 12
    COORDINATOR = "COORDINATOR"  # Bully, 12
    STATE_QUERY = "STATE_QUERY"  # 13, 14
    STATE_REPORT = "STATE_REPORT"  # 13, 14
    CLIENT_FORWARD = "CLIENT_FORWARD"  # 13
    CLIENT_ACK = "CLIENT_ACK"  # 13
    MULTICAST = "MULTICAST"  # 10
    ACK = "ACK"  # 10
    NACK = "NACK"  # 10
    COMMIT = "COMMIT"  # 10, 13
    SYNC_REQUEST = "SYNC_REQUEST"  # 14
    SYNC_RESPONSE = "SYNC_RESPONSE"  # 14


class Envelope(BaseModel):
    """The outer shape of every message: who sent it, in which epoch, and what it is."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    v: int
    type: MessageType
    cluster: str = Field(min_length=1, max_length=64)
    sender: str = Field(min_length=1, max_length=40)
    epoch: int = Field(ge=0)
    msg_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    payload: dict[str, Any] = Field(default_factory=dict)


class HelloPayload(BaseModel):
    """HELLO: who is dialling us and how to reach them."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    node_id: str = Field(min_length=1, max_length=40)
    rank: int = Field(ge=1)
    uuid: str = Field(min_length=1, max_length=64)
    tcp_addr: str = Field(min_length=3, max_length=128)  # "host:port"
    api_port: int = Field(ge=0, le=65535)
    discovering: bool = False  # "I am still looking for the cluster" (shown for information)


# -- phase 2: discovery, group view, heartbeats -------------------------------------------------

# How healthy a member looks (blueprint section 6, "peer health").
PeerStatus = Literal["healthy", "delayed", "suspected", "offline"]


class MemberInfo(BaseModel):
    """One member of the group view: who it is, where to reach it, and how it looks."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    node_id: str = Field(min_length=1, max_length=40)
    rank: int = Field(ge=1)
    uuid: str = Field(min_length=1, max_length=64)
    tcp_addr: str = Field(min_length=3, max_length=128)
    api_port: int = Field(ge=0, le=65535)
    status: PeerStatus = "healthy"


class DiscoverPayload(BaseModel):
    """DISCOVER: "I am new, who is out there?" Sent by UDP broadcast or to a TCP seed."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    node_id: str = Field(min_length=1, max_length=40)
    rank: int = Field(ge=1)
    uuid: str = Field(min_length=1, max_length=64)
    tcp_addr: str = Field(min_length=3, max_length=128)
    api_port: int = Field(ge=0, le=65535)


class DiscoverReplyPayload(BaseModel):
    """DISCOVER_REPLY: the answer, with the replier's latest group view.

    ``members`` always contains the replier itself, so the new node can dial it
    even when the replier has no view yet.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    leader_id: str | None = None
    leader_addr: str | None = None
    view_id: int = Field(default=0, ge=0)
    members: list[MemberInfo] = Field(max_length=64)


class JoinRequestPayload(BaseModel):
    """JOIN_REQUEST: "please put me into the group view". Sent to the leader."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    node_id: str = Field(min_length=1, max_length=40)
    rank: int = Field(ge=1)
    uuid: str = Field(min_length=1, max_length=64)
    tcp_addr: str = Field(min_length=3, max_length=128)
    api_port: int = Field(ge=0, le=65535)
    last_seq: int = Field(default=0, ge=0)  # used from phase 4 (catch-up); always 0 now


class GroupViewPayload(BaseModel):
    """GROUP_VIEW: the leader's member list. A new view gets a higher view_id."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    view_id: int = Field(ge=1)
    leader_id: str = Field(min_length=1, max_length=40)
    members: list[MemberInfo] = Field(min_length=1, max_length=64)


class HeartbeatPayload(BaseModel):
    """HEARTBEAT: the leader is alive. Sent to every member every 500 ms."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    view_id: int = Field(ge=0)
    rank: int = Field(ge=1)  # phase 3: the leader's rank, so an unexpected HEARTBEAT is a claim
    committed_seq: int = Field(default=0, ge=0)  # phase 4: every number up to here is committed


class HeartbeatAckPayload(BaseModel):
    """HEARTBEAT_ACK: the member is alive, and which view it has."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    view_id: int = Field(ge=0)  # lets the leader resend a view the member missed
    view_leader: str | None = None  # who made that view (two leaders may reuse a number)
    stored_seq: int = Field(default=0, ge=0)  # phase 4: we have saved 1..stored_seq, no gaps


# -- phase 3: Bully election (lecture 12) -------------------------------------------------------
# The epoch of a leader travels in the envelope (``Envelope.epoch``), not in the payload.


class ElectionPayload(BaseModel):
    """ELECTION: "I think the leader is gone; is anyone higher alive?" Sent to higher ranks."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    rank: int = Field(ge=1)


class AnswerPayload(BaseModel):
    """ANSWER: "I am alive and higher than you; I take over." Sent back to the asker."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    rank: int = Field(ge=1)


class CoordinatorPayload(BaseModel):
    """COORDINATOR: "I am the leader." The sender is the leader; the envelope's epoch is new."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    rank: int = Field(ge=1)


# -- phase 4: sequencer and reliable multicast (lectures 10 and 13) -----------------------------
# The epoch of the leader travels in the envelope. A member only accepts MULTICAST and
# COMMIT from the leader it follows, in that leader's epoch (R9).

MAX_CONTENT_CHARS = 2000
MAX_RANGE = 200  # a NACK asks for at most this many numbers at once


class ChatMessage(BaseModel):
    """One chat message as a user wrote it. The sequence number is added by the leader."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    message_id: str = Field(min_length=1, max_length=64)  # chosen by the sender; dedup key
    client_id: str = Field(min_length=1, max_length=64)  # who sent it (a browser from phase 6)
    username: str = Field(min_length=1, max_length=40)
    content: str = Field(min_length=1, max_length=MAX_CONTENT_CHARS)
    client_ts: float | None = None  # the sender's clock; shown only, never used for order


class ClientForwardPayload(ChatMessage):
    """CLIENT_FORWARD: "please number this message". Any node -> leader. Resent until acked."""


ClientAckStatus = Literal["accepted", "duplicate", "not_leader"]


class ClientAckPayload(BaseModel):
    """CLIENT_ACK: the leader's answer to CLIENT_FORWARD."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    message_id: str = Field(min_length=1, max_length=64)
    status: ClientAckStatus
    seq: int | None = Field(default=None, ge=1)  # the number it got (accepted or duplicate)


class MulticastPayload(BaseModel):
    """MULTICAST: message number ``seq``. Leader -> every member. Also used to retransmit."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    seq: int = Field(ge=1)
    message: ChatMessage


class AckPayload(BaseModel):
    """ACK: "I have saved number ``seq`` to SQLite, and I hold 1..stored_seq with no gap"."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    seq: int = Field(ge=1)
    stored_seq: int = Field(ge=0)


class NackPayload(BaseModel):
    """NACK: "I am missing numbers from_seq..to_seq; please send them again"."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    from_seq: int = Field(ge=1)
    to_seq: int = Field(ge=1)

    @model_validator(mode="after")
    def _a_range(self) -> NackPayload:
        if not 0 <= self.to_seq - self.from_seq < MAX_RANGE:
            raise ValueError(f"need from_seq <= to_seq and at most {MAX_RANGE} numbers")
        return self


class CommitPayload(BaseModel):
    """COMMIT: every number up to ``up_to_seq`` is stored on a majority; deliver them."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    up_to_seq: int = Field(ge=0)


# The payload model for each type that has one so far.
PAYLOAD_MODELS: dict[MessageType, type[BaseModel]] = {
    MessageType.HELLO: HelloPayload,
    MessageType.DISCOVER: DiscoverPayload,
    MessageType.DISCOVER_REPLY: DiscoverReplyPayload,
    MessageType.JOIN_REQUEST: JoinRequestPayload,
    MessageType.GROUP_VIEW: GroupViewPayload,
    MessageType.HEARTBEAT: HeartbeatPayload,
    MessageType.HEARTBEAT_ACK: HeartbeatAckPayload,
    MessageType.ELECTION: ElectionPayload,
    MessageType.ANSWER: AnswerPayload,
    MessageType.COORDINATOR: CoordinatorPayload,
    MessageType.CLIENT_FORWARD: ClientForwardPayload,
    MessageType.CLIENT_ACK: ClientAckPayload,
    MessageType.MULTICAST: MulticastPayload,
    MessageType.ACK: AckPayload,
    MessageType.NACK: NackPayload,
    MessageType.COMMIT: CommitPayload,
}


def make_envelope(
    msg_type: MessageType,
    *,
    cluster: str,
    sender: str,
    epoch: int,
    payload: BaseModel | dict[str, Any] | None = None,
) -> Envelope:
    """Build an envelope; a payload model is turned into a plain dict."""
    if isinstance(payload, BaseModel):
        body = payload.model_dump()
    else:
        body = dict(payload or {})
    return Envelope(
        v=PROTOCOL_VERSION,
        type=msg_type,
        cluster=cluster,
        sender=sender,
        epoch=epoch,
        payload=body,
    )
