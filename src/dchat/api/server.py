"""The web server inside every node: pages, chat WebSocket, dashboard data, scripts' API.

Infrastructure only: FastAPI and Uvicorn talk to browsers and scripts, always about THIS
node. Nodes never talk to each other this way; they use our own TCP protocol. The web
layer only calls functions of its node, such as ``submit``, ``entries_after`` and ``status``.

=========================  ====================================================
``GET /``                  the React app: chat page, and dashboard at ``/#dashboard``
``/ws``                    chat over a WebSocket (``api/websocket.py``)
``GET /status``            this node's state, for the dashboard (``api/status.py``)
``GET /events``            what happened on this node, for the dashboard
``GET /api/messages``      delivered messages after a number, in order (scripts)
``POST /api/messages``     send a chat message without a browser (scripts)
``POST /api/cut``          simulate a network split (only if started with
                           ``--allow-fault-commands``; otherwise 403)
=========================  ====================================================
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

import uvicorn
from fastapi import FastAPI, HTTPException, WebSocket
from fastapi.responses import PlainTextResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from dchat.api import status
from dchat.api.origins import allowed
from dchat.api.websocket import Hub
from dchat.protocol.messages import MAX_CONTENT_CHARS

if TYPE_CHECKING:
    from dchat.node.node_manager import NodeManager

# The built React app. It is in the repository, so running a node needs no Node.js.
PAGES = Path(__file__).resolve().parents[3] / "web" / "dist"
MAX_WS_BYTES = 64 * 1024  # 2,000 characters of text always fit


class NewMessage(BaseModel):
    username: str = Field(min_length=1, max_length=40)
    content: str = Field(min_length=1, max_length=MAX_CONTENT_CHARS)


class Cut(BaseModel):
    nodes: list[str] = Field(max_length=64)  # this node can no longer reach these


def make_app(node: NodeManager, hub: Hub, *, allow_fault_commands: bool) -> FastAPI:
    app = FastAPI(title=f"dchat {node.node_id}", docs_url=None, redoc_url=None)

    app.include_router(status.make_router(node))

    @app.websocket("/ws")
    async def chat(ws: WebSocket) -> None:
        if not allowed(node, ws.headers.get("origin"), ws.headers.get("host")):
            await ws.close(1008)  # before accept: the browser sees "403 Forbidden"
            return
        await hub.serve(ws)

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

    if (PAGES / "index.html").exists():
        app.mount("/", StaticFiles(directory=PAGES, html=True))
    else:

        @app.get("/")
        async def no_pages() -> PlainTextResponse:
            text = "web/dist is missing. Build it with: cd web && npm ci && npm run build"
            return PlainTextResponse(text, status_code=503)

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
        config = uvicorn.Config(
            app, log_level="warning", access_log=False, lifespan="off", ws_max_size=MAX_WS_BYTES
        )
        self._server = _Server(config)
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
