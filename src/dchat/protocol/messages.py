"""Message shapes between server nodes (blueprint sections 5.2 and 5.4).

Every TCP frame carries one ``Envelope``. The ``payload`` depends on ``type``.
Pydantic checks the shape; anything that does not fit is dropped and logged.

Only the HELLO payload is checked in phase 1. The other payload models are
added in the phase that first uses them (see docs/progress.md).
"""

from __future__ import annotations

import uuid
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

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


# The payload model for each type that has one so far.
PAYLOAD_MODELS: dict[MessageType, type[BaseModel]] = {
    MessageType.HELLO: HelloPayload,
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
