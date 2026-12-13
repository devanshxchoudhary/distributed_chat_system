"""Envelope and HELLO checks: invalid messages are refused with a clear reason."""

from __future__ import annotations

from typing import Any

import pytest

from dchat.protocol.messages import HelloPayload, MessageType, make_envelope
from dchat.protocol.validation import InvalidMessage, hello_payload, parse_envelope


def hello_dict(**changes: Any) -> dict[str, Any]:
    hello = HelloPayload(
        node_id="node-a", rank=1, uuid="u-1", tcp_addr="127.0.0.1:9001", api_port=8001
    )
    env = make_envelope(
        MessageType.HELLO, cluster="distributed-chat", sender="node-a", epoch=0, payload=hello
    )
    data = env.model_dump(mode="json")
    data.update(changes)
    return data


def test_valid_hello_parses() -> None:
    env = parse_envelope(hello_dict())
    assert env.type is MessageType.HELLO
    assert hello_payload(env).rank == 1
    assert env.msg_id  # every message gets an id


def test_every_blueprint_message_type_exists() -> None:
    expected = {
        "DISCOVER", "DISCOVER_REPLY", "HELLO", "JOIN_REQUEST", "GROUP_VIEW", "HEARTBEAT",
        "HEARTBEAT_ACK", "ELECTION", "ANSWER", "COORDINATOR", "STATE_QUERY", "STATE_REPORT",
        "CLIENT_FORWARD", "CLIENT_ACK", "MULTICAST", "ACK", "NACK", "COMMIT", "SYNC_REQUEST",
        "SYNC_RESPONSE",
    }  # fmt: skip
    assert {t.value for t in MessageType} == expected


@pytest.mark.parametrize(
    "changes",
    [
        {"v": 2},  # wrong protocol version
        {"type": "PING"},  # unknown type
        {"cluster": ""},  # empty cluster
        {"epoch": -1},  # negative epoch
        {"extra": 1},  # unknown field
        {"payload": {"node_id": "node-a"}},  # HELLO payload incomplete
    ],
)
def test_invalid_envelopes_are_refused(changes: dict[str, Any]) -> None:
    with pytest.raises(InvalidMessage):
        parse_envelope(hello_dict(**changes))


def test_missing_field_is_refused() -> None:
    data = hello_dict()
    del data["sender"]
    with pytest.raises(InvalidMessage, match="sender"):
        parse_envelope(data)


def test_hello_payload_rejects_other_types() -> None:
    env = make_envelope(MessageType.ACK, cluster="c", sender="node-a", epoch=0)
    with pytest.raises(InvalidMessage):
        hello_payload(env)
