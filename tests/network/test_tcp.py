"""R3: our own TCP layer. HELLO handshake, identity checks, bad frames, reconnect.

These tests run real sockets on 127.0.0.1 inside one test process.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from dchat.network.connections import Received
from dchat.network.tcp_client import SEND_QUEUE_MAX, PeerLink
from dchat.node.node_manager import NodeManager
from dchat.protocol.framing import HEADER, encode_frame
from dchat.protocol.messages import HelloPayload, MessageType, make_envelope
from tests.support.helpers import node_config, wait_until


@pytest.fixture
async def nodes(tmp_path: Path) -> AsyncIterator[list[NodeManager]]:
    started: list[NodeManager] = []
    yield started
    for node in started:
        await node.stop()


async def start(nodes: list[NodeManager], node: NodeManager) -> NodeManager:
    await node.start()
    nodes.append(node)
    return node


def received(node: NodeManager) -> list[Received]:
    """Swap the node's handler for one that records every message it receives."""
    seen: list[Received] = []
    original = node.handle

    def record(event: object) -> None:
        if isinstance(event, Received):
            seen.append(event)
        original(event)  # type: ignore[arg-type]

    node.handle = record  # type: ignore[method-assign]
    return seen


def raw_hello(**changes: object) -> bytes:
    fields: dict[str, object] = {
        "node_id": "node-x", "rank": 9, "uuid": "u-x", "tcp_addr": "127.0.0.1:1", "api_port": 0,
    }  # fmt: skip
    fields.update(changes)
    env = make_envelope(
        MessageType.HELLO,
        cluster=str(fields.pop("cluster", "distributed-chat")),
        sender=str(fields.pop("sender", fields["node_id"])),
        epoch=0,
        payload=HelloPayload.model_validate(fields),
    )
    return encode_frame(env.model_dump(mode="json"))


async def test_two_nodes_exchange_hello_both_ways(nodes: list[NodeManager], tmp_path: Path) -> None:
    b = await start(nodes, NodeManager(node_config("node-b", 2, tmp_path)))
    a = await start(nodes, NodeManager(node_config("node-a", 1, tmp_path, seeds=(b.tcp_addr,))))
    # a only knew b's address; b learns a's address from the HELLO and dials back.
    await wait_until(lambda: a.conns.up_peers() == ["node-b"] and b.conns.up_peers() == ["node-a"])
    assert b.conns.peers["node-a"].hello.rank == 1
    assert a.conns.links[b.tcp_addr].connected
    assert b.conns.links[a.tcp_addr].connected


async def test_messages_arrive_in_order(nodes: list[NodeManager], tmp_path: Path) -> None:
    b = await start(nodes, NodeManager(node_config("node-b", 2, tmp_path)))
    seen = received(b)
    a = await start(nodes, NodeManager(node_config("node-a", 1, tmp_path, seeds=(b.tcp_addr,))))
    await wait_until(lambda: "node-b" in a.conns.up_peers() or "node-a" in b.conns.up_peers())
    await wait_until(lambda: "node-b" in a.conns.peers)
    for n in range(1, 51):
        payload = {"seq": n, "stored_seq": 0}
        env = make_envelope(
            MessageType.ACK, cluster="distributed-chat", sender="node-a", epoch=0, payload=payload
        )
        assert a.conns.send("node-b", env)
    acks = lambda: [r for r in seen if r.envelope.type is MessageType.ACK]  # noqa: E731
    await wait_until(lambda: len(acks()) == 50)
    assert [r.envelope.payload["seq"] for r in acks()] == list(range(1, 51))


@pytest.mark.parametrize(
    ("hello", "reason"),
    [
        (raw_hello(cluster="other-cluster"), "wrong cluster"),
        (raw_hello(sender="node-y"), "sender does not match node_id"),
        (raw_hello(node_id="node-b", sender="node-b"), "our own node_id"),
        (encode_frame({"v": 1, "type": "ACK"}), "first frame is not a valid HELLO"),
        (HEADER.pack(3) + b"{{{", "first frame is not JSON"),
    ],
)
async def test_bad_hello_closes_the_connection(
    nodes: list[NodeManager], tmp_path: Path, hello: bytes, reason: str
) -> None:
    b = await start(nodes, NodeManager(node_config("node-b", 2, tmp_path)))
    reader, writer = await asyncio.open_connection("127.0.0.1", b.tcp_port)
    writer.write(hello)
    await writer.drain()
    assert await asyncio.wait_for(reader.read(), timeout=2) == b"", reason
    assert b.conns.up_peers() == []
    writer.close()


async def test_second_node_with_same_id_but_other_uuid_is_refused(
    nodes: list[NodeManager], tmp_path: Path
) -> None:
    b = await start(nodes, NodeManager(node_config("node-b", 2, tmp_path)))
    r1, w1 = await asyncio.open_connection("127.0.0.1", b.tcp_port)
    w1.write(raw_hello(uuid="first"))
    await w1.drain()
    await wait_until(lambda: b.conns.up_peers() == ["node-x"])
    r2, w2 = await asyncio.open_connection("127.0.0.1", b.tcp_port)
    w2.write(raw_hello(uuid="impostor"))
    await w2.drain()
    assert await asyncio.wait_for(r2.read(), timeout=2) == b""
    assert b.conns.peers["node-x"].hello.uuid == "first"
    w1.close()
    w2.close()


async def test_bad_frame_after_hello_is_dropped_and_reading_continues(
    nodes: list[NodeManager], tmp_path: Path
) -> None:
    b = await start(nodes, NodeManager(node_config("node-b", 2, tmp_path)))
    seen = received(b)
    _, writer = await asyncio.open_connection("127.0.0.1", b.tcp_port)
    ack = {"seq": 1, "stored_seq": 1}
    good = make_envelope(
        MessageType.ACK, cluster="distributed-chat", sender="node-x", epoch=0, payload=ack
    )
    spoofed = make_envelope(
        MessageType.ACK, cluster="distributed-chat", sender="node-z", epoch=0, payload=ack
    )
    writer.write(
        raw_hello()
        + HEADER.pack(5) + b"oops!"  # not JSON
        + encode_frame({"v": 1, "type": "NOPE"})  # not our protocol
        + encode_frame(spoofed.model_dump(mode="json"))  # wrong sender on this link
        + encode_frame(good.model_dump(mode="json"))
    )  # fmt: skip
    await writer.drain()
    await wait_until(lambda: len(seen) == 1)
    assert seen[0].envelope.msg_id == good.msg_id
    writer.close()


async def test_oversize_frame_closes_the_connection(
    nodes: list[NodeManager], tmp_path: Path
) -> None:
    b = await start(nodes, NodeManager(node_config("node-b", 2, tmp_path)))
    reader, writer = await asyncio.open_connection("127.0.0.1", b.tcp_port)
    writer.write(raw_hello() + HEADER.pack(50 * 1024 * 1024))
    await writer.drain()
    assert await asyncio.wait_for(reader.read(), timeout=2) == b""
    await wait_until(lambda: b.conns.up_peers() == [])
    writer.close()


async def test_link_reconnects_after_peer_restarts(
    nodes: list[NodeManager], tmp_path: Path
) -> None:
    b = await start(nodes, NodeManager(node_config("node-b", 2, tmp_path)))
    port = b.tcp_port
    a = await start(nodes, NodeManager(node_config("node-a", 1, tmp_path, seeds=(b.tcp_addr,))))
    await wait_until(lambda: a.conns.up_peers() == ["node-b"])
    link = a.conns.links[b.tcp_addr]
    assert link.connect_count == 1

    await b.stop()  # node-b "crashes"
    nodes.remove(b)
    await wait_until(lambda: a.conns.up_peers() == [] and not link.connected)

    b2 = await start(nodes, NodeManager(node_config("node-b", 2, tmp_path, port=port)))
    await wait_until(lambda: b2.conns.up_peers() == ["node-a"] and link.connected)
    await wait_until(lambda: a.conns.up_peers() == ["node-b"])
    assert link.connect_count == 2


async def test_dial_to_a_dead_address_keeps_retrying_with_backoff() -> None:
    link = PeerLink("127.0.0.1:1", lambda: None, backoff_start=0.1, backoff_max=2.0)  # type: ignore[arg-type,return-value]
    delays = [0.1]
    while delays[-1] < 2.0:
        delays.append(link.next_backoff(delays[-1]))
    assert delays == [0.1, 0.2, 0.4, 0.8, 1.6, 2.0]
    assert link.next_backoff(2.0) == 2.0
    for _ in range(100):
        assert 0.05 <= link.jitter(0.1) <= 0.15


def test_send_queue_drops_oldest_when_full() -> None:
    link = PeerLink("127.0.0.1:1", lambda: None)  # type: ignore[arg-type,return-value]
    for n in range(SEND_QUEUE_MAX + 10):
        link.enqueue(
            make_envelope(MessageType.ACK, cluster="c", sender="a", epoch=0, payload={"n": n})
        )
    assert link.queue.qsize() == SEND_QUEUE_MAX
    assert link.dropped == 10
    assert link.queue.get_nowait().payload["n"] == 10
