"""A browser tab without a browser: a WebSocket client that keeps what it is sent."""

from __future__ import annotations

import asyncio
import contextlib
import json
import uuid
from typing import Any

import websockets


class FakeBrowser:
    """Like the React page: it remembers the last number, and what is not delivered yet."""

    def __init__(self, username: str) -> None:
        self.username = username
        self.client_id = uuid.uuid4().hex
        self.messages: list[dict[str, Any]] = []  # every MESSAGE_DELIVER, exactly as it came
        self.acks: list[tuple[str, str]] = []
        self.errors: list[dict[str, Any]] = []
        self.status: dict[str, Any] = {}
        self.closed = asyncio.Event()
        self._ws: Any = None
        self._task: asyncio.Task[None] | None = None

    @property
    def history(self) -> list[tuple[int, str]]:
        return [(m["seq"], m["content"]) for m in self.messages]

    async def connect(self, port: int, *, origin: str | None = None) -> None:
        self.closed.clear()
        self.status = {}
        self._ws = await websockets.connect(
            f"ws://127.0.0.1:{port}/ws", origin=origin, proxy=None, open_timeout=3
        )
        await self.send_raw(
            {
                "type": "CLIENT_HELLO",
                "client_id": self.client_id,
                "username": self.username,
                "last_seen_seq": self.messages[-1]["seq"] if self.messages else 0,
            }
        )
        self._task = asyncio.create_task(self._read())

    async def _read(self) -> None:
        with contextlib.suppress(websockets.ConnectionClosed):
            async for text in self._ws:
                frame = json.loads(text)
                match frame["type"]:
                    case "WELCOME" | "CLIENT_STATUS":
                        self.status.update(frame)
                    case "MESSAGE_DELIVER":
                        self.messages.append(frame)
                    case "CLIENT_ACK":
                        self.acks.append((frame["message_id"], frame["status"]))
                    case "ERROR":
                        self.errors.append(frame)
        self.closed.set()

    async def send_raw(self, frame: dict[str, Any] | str) -> None:
        await self._ws.send(frame if isinstance(frame, str) else json.dumps(frame))

    async def say(self, content: str, message_id: str | None = None) -> str:
        message_id = message_id or uuid.uuid4().hex
        await self.send_raw(
            {
                "type": "CLIENT_MESSAGE",
                "message_id": message_id,
                "content": content,
                "client_ts": 1.0,
            }
        )
        return message_id

    async def leave(self) -> None:
        if self._ws is not None:
            await self._ws.close()
        if self._task is not None:
            await self._task
