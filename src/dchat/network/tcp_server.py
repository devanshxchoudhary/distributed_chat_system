"""The inbound half of a link: peers dial us and we only ever read (lectures 04, 06).

For each accepted socket:
1. The first frame must be a valid HELLO for our cluster, or we close.
2. Every later frame is checked; a bad one is dropped and logged, and we keep
   reading. An oversize frame closes the socket, because we cannot skip it.
3. A message whose ``sender`` is not the node that said HELLO is dropped.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress

from dchat.protocol.framing import MalformedFrame, OversizeFrame, read_frame
from dchat.protocol.messages import Envelope, HelloPayload
from dchat.protocol.validation import InvalidMessage, hello_payload, parse_envelope

# check_hello returns None to accept, or the reason for refusing.
CheckHello = Callable[[Envelope, HelloPayload], str | None]
OnPeerUp = Callable[[HelloPayload, asyncio.StreamWriter], None]
OnPeerDown = Callable[[HelloPayload, asyncio.StreamWriter], None]
OnEnvelope = Callable[[Envelope], Awaitable[None]]

log = logging.getLogger("dchat.net")


class TcpServer:
    def __init__(
        self,
        host: str,
        port: int,
        *,
        check_hello: CheckHello,
        on_peer_up: OnPeerUp,
        on_peer_down: OnPeerDown,
        on_envelope: OnEnvelope,
        hello_timeout: float = 3.0,
    ) -> None:
        self.host = host
        self.port = port
        self._check_hello = check_hello
        self._on_peer_up = on_peer_up
        self._on_peer_down = on_peer_down
        self._on_envelope = on_envelope
        self._hello_timeout = hello_timeout
        self._server: asyncio.Server | None = None
        self._open: set[asyncio.StreamWriter] = set()

    async def start(self) -> int:
        """Start listening; returns the real port (useful when ``port`` was 0)."""
        self._server = await asyncio.start_server(self._handle, self.host, self.port)
        sock = self._server.sockets[0]
        self.port = int(sock.getsockname()[1])
        return self.port

    async def stop(self) -> None:
        if self._server is None:
            return
        self._server.close()
        for writer in list(self._open):
            writer.close()
        with suppress(Exception):
            await asyncio.wait_for(self._server.wait_closed(), timeout=1.0)
        self._server = None

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._open.add(writer)
        hello: HelloPayload | None = None
        try:
            hello = await self._handshake(reader)
            if hello is None:
                return
            self._on_peer_up(hello, writer)
            await self._read_loop(reader, hello)
        except (asyncio.IncompleteReadError, ConnectionError, OSError) as exc:
            log.debug("inbound socket closed: %r", exc)
        except OversizeFrame as exc:
            log.warning("closing link: %s", exc)
        finally:
            self._open.discard(writer)
            if hello is not None:
                self._on_peer_down(hello, writer)
            writer.close()
            with suppress(Exception):
                await writer.wait_closed()

    async def _handshake(self, reader: asyncio.StreamReader) -> HelloPayload | None:
        try:
            obj = await asyncio.wait_for(read_frame(reader), timeout=self._hello_timeout)
            env = parse_envelope(obj)
            hello = hello_payload(env)
        except (MalformedFrame, InvalidMessage, TimeoutError) as exc:
            log.warning("refused connection: bad HELLO (%s)", exc or "time-out")
            return None
        reason = self._check_hello(env, hello)
        if reason is not None:
            log.warning("refused HELLO from %s: %s", hello.node_id, reason)
            return None
        return hello

    async def _read_loop(self, reader: asyncio.StreamReader, hello: HelloPayload) -> None:
        while True:
            try:
                env = parse_envelope(await read_frame(reader))
            except (MalformedFrame, InvalidMessage) as exc:
                log.warning("dropped bad frame from %s: %s", hello.node_id, exc)
                continue
            if env.sender != hello.node_id:
                log.warning("dropped frame: sender %s on %s's link", env.sender, hello.node_id)
                continue
            await self._on_envelope(env)
