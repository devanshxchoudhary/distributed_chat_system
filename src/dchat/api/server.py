"""A small HTTP API on every node, for the demo page and the test scripts.

Infrastructure only: FastAPI and Uvicorn carry JSON between a browser (or a
script) and THIS node. Nodes never talk to each other this way; they use our own
TCP protocol. The API calls three functions of the node: ``submit``, ``status``
and ``messages_after``.

=========================  ====================================================
``GET /api/status``        role, epoch, leader, majority, message numbers
``GET /api/messages``      delivered messages after a number, in order
``POST /api/messages``     a user of this node sends a chat message
``POST /api/cut``          simulate a network split (only if started with
                           ``--allow-fault-commands``; otherwise 403)
=========================  ====================================================

The browser chat page over WebSocket comes in phase 6.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any

import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from dchat.protocol.messages import MAX_CONTENT_CHARS

if TYPE_CHECKING:
    from dchat.node.node_manager import NodeManager


class NewMessage(BaseModel):
    username: str = Field(min_length=1, max_length=40)
    content: str = Field(min_length=1, max_length=MAX_CONTENT_CHARS)


class Cut(BaseModel):
    nodes: list[str] = Field(max_length=64)  # this node can no longer reach these


def make_app(node: NodeManager, *, allow_fault_commands: bool) -> FastAPI:
    app = FastAPI(title=f"dchat {node.node_id}", docs_url=None, redoc_url=None)

    @app.get("/api/status")
    async def status() -> dict[str, Any]:
        return node.status()

    @app.get("/api/messages")
    async def messages(after: int = 0, limit: int = 200) -> list[dict[str, Any]]:
        return node.messages_after(after, max(1, min(limit, 500)))

    @app.post("/api/messages", status_code=202)
    async def send(message: NewMessage) -> dict[str, str]:
        # 202 = "taken": it is delivered once a majority has stored it.
        return {"message_id": node.submit(message.username, message.content)}

    @app.post("/api/cut")
    async def cut(body: Cut) -> dict[str, list[str]]:
        if not allow_fault_commands:
            raise HTTPException(403, "start the node with --allow-fault-commands")
        node.cut_off_from(set(body.nodes))
        return {"cut_off_from": sorted(node.conns.cut)}

    return app


class _Server(uvicorn.Server):
    """Uvicorn inside our event loop. The node handles Ctrl+C itself, so Uvicorn must not."""

    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:
        yield


class ApiServer:
    def __init__(self, app: FastAPI, host: str, port: int) -> None:
        self.host = host
        self.port = port
        self._server = _Server(uvicorn.Config(app, log_level="warning", access_log=False))
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        sock = socket.socket()
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind((self.host, self.port))  # a used port fails here, with a clear error
        except OSError:
            sock.close()
            raise
        self._task = asyncio.create_task(self._server.serve(sockets=[sock]), name="api")

    async def stop(self) -> None:
        if self._task is None:
            return
        self._server.should_exit = True
        self._server.force_exit = True  # do not wait for a browser that keeps a connection open
        with contextlib.suppress(asyncio.CancelledError):
            await self._task
        self._task = None
