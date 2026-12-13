"""The outbound half of a link: we dial one peer and only ever write to it (lectures 04, 06).

Blueprint section 5.3: every node dials each peer once and writes only on that
outbound socket. It reads only on sockets that peers dialled to it. So a pair
of nodes has one logical link made of two one-way sockets, and there is no
race about which of two duplicate connections to keep.

What this file does:
* connect with a time-out (3 s by default),
* send HELLO as the very first frame,
* then send queued messages in order,
* on any failure, wait and reconnect. The wait starts at 0.1 s, doubles each
  time up to 2 s, and gets random jitter so nodes do not retry in lock-step,
* keep at most 256 queued messages. When full, the oldest is dropped. That is
  safe because later phases recover lost messages with NACK and retransmission.
"""

from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Callable
from contextlib import suppress

from dchat.node.config import split_addr
from dchat.protocol.framing import FrameError, encode_frame
from dchat.protocol.messages import Envelope

SEND_QUEUE_MAX = 256

log = logging.getLogger("dchat.net")


class PeerLink:
    """Outbound connection to one address, with reconnect and a bounded send queue."""

    def __init__(
        self,
        addr: str,
        make_hello: Callable[[], Envelope],
        *,
        connect_timeout: float = 3.0,
        backoff_start: float = 0.1,
        backoff_max: float = 2.0,
    ) -> None:
        self.addr = addr
        self._make_hello = make_hello
        self._connect_timeout = connect_timeout
        self._backoff_start = backoff_start
        self._backoff_max = backoff_max
        self.queue: asyncio.Queue[Envelope] = asyncio.Queue(maxsize=SEND_QUEUE_MAX)
        self.connected = False
        self.connect_count = 0  # how many times we got through (shown in tests and status)
        self.dropped = 0  # messages dropped because the queue was full

    def enqueue(self, env: Envelope) -> None:
        """Queue a message without ever blocking the caller."""
        if self.queue.full():
            with suppress(asyncio.QueueEmpty):
                self.queue.get_nowait()
                self.dropped += 1
        self.queue.put_nowait(env)

    def next_backoff(self, current: float) -> float:
        return min(current * 2, self._backoff_max)

    def jitter(self, delay: float) -> float:
        return delay * (0.5 + random.random())  # between 50 % and 150 % of the delay

    async def run(self) -> None:
        """Keep the link up until cancelled."""
        backoff = self._backoff_start
        host, port = split_addr(self.addr)
        while True:
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(host, port), timeout=self._connect_timeout
                )
            except (OSError, TimeoutError) as exc:
                log.debug("dial %s failed (%s); retry in about %.1f s", self.addr, exc, backoff)
                await asyncio.sleep(self.jitter(backoff))
                backoff = self.next_backoff(backoff)
                continue
            backoff = self._backoff_start
            self.connected = True
            self.connect_count += 1
            try:
                await self._send_loop(reader, writer)
            except (OSError, ConnectionError, FrameError) as exc:
                log.debug("link to %s broke: %r", self.addr, exc)
            finally:
                self.connected = False
                writer.close()
                with suppress(Exception):
                    await writer.wait_closed()
            await asyncio.sleep(self.jitter(self._backoff_start))

    async def _send_loop(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.write(encode_frame(self._make_hello().model_dump(mode="json")))
        await writer.drain()
        # The peer never writes on this socket, so a finished read means it closed.
        closed = asyncio.create_task(reader.read(1))
        try:
            while True:
                get = asyncio.create_task(self.queue.get())
                done, _ = await asyncio.wait({get, closed}, return_when=asyncio.FIRST_COMPLETED)
                if closed in done:
                    get.cancel()
                    log.debug("peer at %s closed the link", self.addr)
                    return
                env = get.result()
                writer.write(encode_frame(env.model_dump(mode="json")))
                await writer.drain()
        finally:
            closed.cancel()
