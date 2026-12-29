"""The HTTP API of a node, with a real node and real HTTP requests."""

from __future__ import annotations

import asyncio
import json
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import pytest

from dchat.node.node_manager import NodeManager
from tests.support.helpers import free_port, node_config, wait_until


async def request(port: int, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
    def go() -> tuple[int, Any]:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}{path}",
            data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
        )
        try:
            with opener.open(req, timeout=5) as answer:
                return answer.status, json.load(answer)
        except urllib.error.HTTPError as exc:
            return exc.code, None

    return await asyncio.to_thread(go)


async def start_node(tmp_path: Path, *, allow: bool) -> tuple[NodeManager, int]:
    port = free_port()
    config = node_config("node-a", 1, tmp_path).model_copy(update={"api_port": port})
    node = NodeManager(config, allow_fault_commands=allow)
    await node.start()
    return node, port


async def test_status_send_and_read_messages(tmp_path: Path) -> None:
    node, port = await start_node(tmp_path, allow=False)
    try:
        await wait_until(lambda: node.status()["majority"])
        code, status = await request(port, "/api/status")
        assert code == 200
        assert (status["node_id"], status["role"], status["majority"]) == ("node-a", "leader", True)
        code, sent = await request(port, "/api/messages", {"username": "alice", "content": "hi"})
        assert code == 202
        await wait_until(lambda: node.replicator.delivered_seq == 1)
        _, messages = await request(port, "/api/messages")
        assert [(m["seq"], m["username"], m["content"]) for m in messages] == [(1, "alice", "hi")]
        assert messages[0]["message_id"] == sent["message_id"]
        assert await request(port, "/api/messages?after=1") == (200, [])
        code, _ = await request(port, "/api/messages", {"username": "alice", "content": ""})
        assert code == 422  # an empty message is refused
    finally:
        await node.stop()


async def test_split_command_is_refused_unless_allowed(tmp_path: Path) -> None:
    for allow, expected in ((False, 403), (True, 200)):
        node, port = await start_node(tmp_path, allow=allow)
        try:
            code, _ = await request(port, "/api/cut", {"nodes": ["node-b"]})
            assert code == expected
            assert node.conns.cut == ({"node-b"} if allow else set())
        finally:
            await node.stop()


async def test_a_used_port_gives_a_clear_error(tmp_path: Path) -> None:
    node, port = await start_node(tmp_path, allow=False)
    try:
        config = node_config("node-b", 2, tmp_path).model_copy(update={"api_port": port})
        second = NodeManager(config)
        with pytest.raises(OSError):
            await second.start()
        second.db.close()
    finally:
        await node.stop()
