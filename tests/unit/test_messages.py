"""Envelope and HELLO checks: invalid messages are refused with a clear reason."""

from __future__ import annotations

from typing import Any

import pytest

from dchat.network.udp_discovery import MAX_DATAGRAM, decode_datagram, encode_datagram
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


# -- phase 2 messages ----------------------------------------------------------------------------


def test_group_view_payload_is_checked() -> None:
    member = {
        "node_id": "node-a",
        "rank": 1,
        "uuid": "u-1",
        "tcp_addr": "127.0.0.1:9001",
        "api_port": 8001,
        "status": "delayed",
    }
    good = make_envelope(
        MessageType.GROUP_VIEW,
        cluster="c",
        sender="node-a",
        epoch=0,
        payload={"view_id": 3, "leader_id": "node-a", "members": [member]},
    ).model_dump(mode="json")
    assert parse_envelope(good).payload["view_id"] == 3
    bad_status = dict(good, payload={**good["payload"], "members": [{**member, "status": "red"}]})
    with pytest.raises(InvalidMessage):
        parse_envelope(bad_status)
    with pytest.raises(InvalidMessage):
        parse_envelope(dict(good, payload={**good["payload"], "members": []}))


@pytest.mark.parametrize(
    ("msg_type", "payload"),
    [
        (MessageType.HEARTBEAT, {"view_id": -1}),
        (MessageType.HEARTBEAT_ACK, {"view_id": 1, "extra": True}),
        (MessageType.DISCOVER, {"node_id": "node-a"}),
        (MessageType.JOIN_REQUEST, {"node_id": "node-a", "rank": 0}),
        (MessageType.DISCOVER_REPLY, {"leader_id": "node-a"}),
        (MessageType.HEARTBEAT, {"view_id": 1}),  # phase 3: the leader's rank is required
        (MessageType.ELECTION, {}),
        (MessageType.ANSWER, {"rank": 0}),
        (MessageType.COORDINATOR, {"rank": 3, "epoch": 4}),  # the epoch is in the envelope
    ],
)
def test_bad_payloads_are_refused(msg_type: MessageType, payload: dict[str, Any]) -> None:
    data = make_envelope(msg_type, cluster="c", sender="node-a", epoch=0).model_dump(mode="json")
    data["payload"] = payload
    with pytest.raises(InvalidMessage):
        parse_envelope(data)


def test_udp_datagram_round_trip_and_garbage() -> None:
    env = make_envelope(
        MessageType.HEARTBEAT,
        cluster="c",
        sender="node-a",
        epoch=0,
        payload={"view_id": 2, "rank": 1},
    )
    assert decode_datagram(encode_datagram(env)) == env
    for junk in (b"not json", b"[1, 2]", b"\xff\xfe", b"x" * (MAX_DATAGRAM + 1)):
        with pytest.raises(InvalidMessage):
            decode_datagram(junk)


def test_election_messages_are_accepted() -> None:
    for msg_type in (MessageType.ELECTION, MessageType.ANSWER, MessageType.COORDINATOR):
        env = make_envelope(msg_type, cluster="c", sender="node-b", epoch=3, payload={"rank": 2})
        assert parse_envelope(env.model_dump(mode="json")) == env


# -- phase 4 messages ----------------------------------------------------------------------------

CHAT = {"message_id": "m-1", "client_id": "c-1", "username": "alice", "content": "hi"}


def test_chat_messages_are_accepted() -> None:
    good = {
        MessageType.CLIENT_FORWARD: CHAT,
        MessageType.CLIENT_ACK: {"message_id": "m-1", "status": "accepted", "seq": 4},
        MessageType.MULTICAST: {"seq": 4, "message": CHAT},
        MessageType.ACK: {"seq": 4, "stored_seq": 4},
        MessageType.NACK: {"from_seq": 2, "to_seq": 3},
        MessageType.COMMIT: {"up_to_seq": 4},
    }
    for msg_type, payload in good.items():
        env = make_envelope(msg_type, cluster="c", sender="node-c", epoch=1, payload=payload)
        assert parse_envelope(env.model_dump(mode="json")) == env


@pytest.mark.parametrize(
    ("msg_type", "payload"),
    [
        (MessageType.CLIENT_FORWARD, {**CHAT, "content": ""}),  # empty message
        (MessageType.CLIENT_FORWARD, {**CHAT, "content": "x" * 2001}),  # over 2,000 characters
        (MessageType.CLIENT_ACK, {"message_id": "m-1", "status": "maybe"}),
        (MessageType.MULTICAST, {"seq": 0, "message": CHAT}),  # numbers start at 1
        (MessageType.ACK, {"seq": 4}),  # stored_seq is required
        (MessageType.NACK, {"from_seq": 5, "to_seq": 3}),  # backwards
        (MessageType.NACK, {"from_seq": 1, "to_seq": 500}),  # asks for too many at once
        (MessageType.COMMIT, {"up_to_seq": -1}),
    ],
)
def test_bad_chat_payloads_are_refused(msg_type: MessageType, payload: dict[str, Any]) -> None:
    data = make_envelope(msg_type, cluster="c", sender="node-a", epoch=0).model_dump(mode="json")
    data["payload"] = payload
    with pytest.raises(InvalidMessage):
        parse_envelope(data)


# -- phase 5 messages ----------------------------------------------------------------------------

STORED = {"seq": 5, "epoch": 2, "leader_rank": 3, "message": CHAT}


def test_recovery_messages_are_accepted() -> None:
    good = {
        MessageType.STATE_QUERY: {"from_seq": 5},
        MessageType.STATE_REPORT: {
            "from_seq": 5,
            "committed_seq": 4,
            "entries": [STORED],
            "more": False,
            "members": [],
        },
        MessageType.SYNC_REQUEST: {"after_seq": 0},
        MessageType.SYNC_RESPONSE: {"entries": [{"seq": 1, "message": CHAT}], "committed_seq": 9},
    }
    for msg_type, payload in good.items():
        env = make_envelope(msg_type, cluster="c", sender="node-c", epoch=1, payload=payload)
        assert parse_envelope(env.model_dump(mode="json")) == env


@pytest.mark.parametrize(
    ("msg_type", "payload"),
    [
        (MessageType.STATE_QUERY, {"from_seq": 0}),  # numbers start at 1
        (MessageType.STATE_REPORT, {"from_seq": 1, "entries": []}),  # committed_seq is missing
        (MessageType.STATE_REPORT, {"from_seq": 1, "committed_seq": 0, "entries": [STORED] * 201}),
        (MessageType.SYNC_REQUEST, {"after_seq": -1}),
        (MessageType.SYNC_RESPONSE, {"entries": [{"seq": 1}], "committed_seq": 1}),
    ],
)
def test_bad_recovery_payloads_are_refused(msg_type: MessageType, payload: dict[str, Any]) -> None:
    data = make_envelope(msg_type, cluster="c", sender="node-a", epoch=0).model_dump(mode="json")
    data["payload"] = payload
    with pytest.raises(InvalidMessage):
        parse_envelope(data)
