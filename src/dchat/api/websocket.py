"""The browser side of a node: chat over a WebSocket at ``/ws`` (R19, R20).

Infrastructure only. A browser is a client of ONE node (client-server). This file never
talks to other nodes and decides nothing: it hands messages to ``node.submit`` and sends on
what the node has delivered. Ordering, copying and elections happen elsewhere.

All messages are JSON text with a ``type`` (blueprint section 5.5):

=================  ==============  ===================================================
``CLIENT_HELLO``    browser -> node  client_id, username, last_seen_seq. Always first
``CLIENT_MESSAGE``  browser -> node  message_id, content, client_ts
``WELCOME``         node -> browser  node_id and what CLIENT_STATUS has
``CLIENT_ACK``      node -> browser  message_id, status: accepted, duplicate, no_majority
``MESSAGE_DELIVER`` node -> browser  seq, message_id, username, content, client_ts, mine
``CLIENT_STATUS``   node -> browser  leader, epoch, majority, nodes, users. Every second
``ERROR``           node -> browser  code, detail
=================  ==============  ===================================================

**How a browser never misses or repeats a message (R20).** A session remembers one number:
the last ``seq`` it has sent. It always sends "every delivered message after that number".
A browser that comes from a crashed node says which number it saw last, and the session
starts there. New messages and missed messages take the same path, so there is no gap
between them.

A CLIENT_ACK only means that the leader has seen the message. The browser keeps it until
MESSAGE_DELIVER, and sends it again (same ``message_id``) if it has to change nodes.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import TYPE_CHECKING, Annotated, Any, Literal

from fastapi import WebSocket, WebSocketDisconnect
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

from dchat.protocol.messages import MAX_CONTENT_CHARS, MAX_USERS

if TYPE_CHECKING:
    from dchat.node.node_manager import NodeManager

HELLO_WAIT_S = 5.0  # a browser that says nothing for this long is disconnected
STATUS_EVERY_S = 1.0
BATCH = 200  # messages read from SQLite at once
GOING_AWAY = 1001  # WebSocket close codes
NOT_ACCEPTED = 1008


class ClientHello(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    type: Literal["CLIENT_HELLO"]
    client_id: str = Field(min_length=1, max_length=64)
    username: str = Field(min_length=1, max_length=40)
    last_seen_seq: int = Field(default=0, ge=0, le=2**53)


class ClientMessage(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    type: Literal["CLIENT_MESSAGE"]
    message_id: str = Field(min_length=1, max_length=64)
    content: str = Field(min_length=1, max_length=MAX_CONTENT_CHARS)
    client_ts: float | None = Field(default=None, allow_inf_nan=False)


FromBrowser: TypeAdapter[ClientHello | ClientMessage] = TypeAdapter(
    Annotated[ClientHello | ClientMessage, Field(discriminator="type")]
)


class Hub:
    """All browser sessions of this node."""

    def __init__(self, node: NodeManager) -> None:
        self.node = node
        self.sessions: set[Session] = set()
        self.closing = False

    def __len__(self) -> int:
        return len(self.sessions)

    def usernames(self) -> list[str]:
        return sorted({s.hello.username for s in self.sessions})[:MAX_USERS]

    def wake(self) -> None:
        """Something was delivered: every session looks for messages after its number."""
        for session in self.sessions:
            session.wake.set()

    def answer(self, message_id: str, status: str) -> None:
        """The leader answered a message that one of our browsers sent."""
        for session in self.sessions:
            if message_id in session.unconfirmed:
                session.answers[message_id] = status
                session.wake.set()

    async def serve(self, ws: WebSocket) -> None:
        """One browser, from its first message until it leaves."""
        await ws.accept()
        try:
            hello = await self._read_hello(ws)
            if hello is None or self.closing:
                await ws.close(GOING_AWAY if self.closing else NOT_ACCEPTED)
                return
            session = Session(self.node, self, ws, hello)
            self.sessions.add(session)
            try:
                await session.run()
            finally:
                self.sessions.discard(session)
        except (WebSocketDisconnect, RuntimeError, OSError):
            pass  # the browser is gone; it will come back, here or at another node

    async def _read_hello(self, ws: WebSocket) -> ClientHello | None:
        try:
            async with asyncio.timeout(HELLO_WAIT_S):
                first = FromBrowser.validate_json(await _text(ws))
            if isinstance(first, ClientHello):
                return first
            detail = "the first message must be CLIENT_HELLO"
        except TimeoutError:
            detail = "no CLIENT_HELLO"
        except ValidationError as exc:
            detail = _reason(exc)
        await ws.send_json({"type": "ERROR", "code": "bad_hello", "detail": detail})
        return None

    async def close(self) -> None:
        """The node stops: close every session, so the browsers move on at once."""
        self.closing = True
        self.wake()
        tasks = [s.task for s in self.sessions if s.task is not None]
        if tasks:
            _, late = await asyncio.wait(tasks, timeout=1.0)
            for task in late:
                task.cancel()
            await asyncio.gather(*late, return_exceptions=True)


class Session:
    """One connected browser tab: one task reads from it, one task writes to it."""

    def __init__(self, node: NodeManager, hub: Hub, ws: WebSocket, hello: ClientHello) -> None:
        self.node = node
        self.hub = hub
        self.ws = ws
        self.hello = hello
        self.sent_seq = hello.last_seen_seq  # the one number that prevents gaps and repeats
        self.unconfirmed: set[str] = set()  # message_ids from this browser, not delivered yet
        self.answers: dict[str, str] = {}  # message_id -> newest status, not sent yet
        self.errors: list[dict[str, Any]] = []
        self.wake = asyncio.Event()
        self.task: asyncio.Task[Any] | None = None

    async def run(self) -> None:
        self.task = asyncio.current_task()
        reader = asyncio.create_task(self._read())
        writer = asyncio.create_task(self._write())
        try:
            await asyncio.wait({reader, writer}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (reader, writer):
                task.cancel()
            await asyncio.gather(reader, writer, return_exceptions=True)
        if self.hub.closing:
            with contextlib.suppress(RuntimeError):
                await self.ws.close(GOING_AWAY)

    # -- browser -> node ------------------------------------------------------------------------
    async def _read(self) -> None:
        while True:
            text = await _text(self.ws)
            try:
                message = FromBrowser.validate_json(text)
                if isinstance(message, ClientHello):
                    raise ValueError("CLIENT_HELLO only comes once")
            except ValueError as exc:  # a pydantic ValidationError is a ValueError too
                detail = _reason(exc) if isinstance(exc, ValidationError) else str(exc)
                self.errors = [
                    *self.errors[-9:],
                    {"type": "ERROR", "code": "bad_message", "detail": detail},
                ]
                self.wake.set()
                continue
            self.unconfirmed.add(message.message_id)
            self.node.submit(
                self.hello.username,
                message.content,
                message_id=message.message_id,
                client_id=self.hello.client_id,
                client_ts=message.client_ts,
            )

    # -- node -> browser ------------------------------------------------------------------------
    async def _write(self) -> None:
        await self.ws.send_json({**self._status(), "type": "WELCOME", "node_id": self.node.node_id})
        next_status = time.monotonic() + STATUS_EVERY_S
        while not self.hub.closing:
            self.wake.clear()
            await self._send_answers()
            more = await self._send_messages()
            if time.monotonic() >= next_status:
                await self.ws.send_json(self._status())
                next_status = time.monotonic() + STATUS_EVERY_S
            if not more:
                with contextlib.suppress(TimeoutError):
                    async with asyncio.timeout(max(0.0, next_status - time.monotonic())):
                        await self.wake.wait()

    async def _send_answers(self) -> None:
        answers, self.answers = self.answers, {}
        errors, self.errors = self.errors, []
        for error in errors:
            await self.ws.send_json(error)
        for message_id, status in answers.items():
            await self.ws.send_json(
                {"type": "CLIENT_ACK", "message_id": message_id, "status": status}
            )

    async def _send_messages(self) -> bool:
        """Send the next delivered messages in number order. True if there may be more."""
        batch = self.node.entries_after(self.sent_seq, BATCH)
        for entry in batch:
            m = entry.message
            await self.ws.send_json(
                {
                    "type": "MESSAGE_DELIVER",
                    "seq": entry.seq,
                    "message_id": m.message_id,
                    "username": m.username,
                    "content": m.content,
                    "client_ts": m.client_ts,
                    "mine": m.client_id == self.hello.client_id,
                }
            )
            self.sent_seq = entry.seq
            self.unconfirmed.discard(m.message_id)
        return len(batch) == BATCH

    def _status(self) -> dict[str, Any]:
        status = self.node.status()
        return {
            "type": "CLIENT_STATUS",
            "role": status["role"],
            "leader": status["leader"],
            "epoch": status["epoch"],
            "majority": status["majority"],
            "nodes": self.node.web_nodes(),
            "users": self.node.users_online(),
        }


async def _text(ws: WebSocket) -> str:
    """The next text message. A binary one counts as empty, so it is refused as bad JSON."""
    message = await ws.receive()
    if message["type"] == "websocket.disconnect":
        raise WebSocketDisconnect(message.get("code") or 1005)
    return message.get("text") or ""


def _reason(exc: ValidationError) -> str:
    first = exc.errors(include_url=False, include_input=False)[0]
    where = ".".join(str(part) for part in first["loc"])
    return f"{where}: {first['msg']}" if where else str(first["msg"])
