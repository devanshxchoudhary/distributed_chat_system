"""UDP broadcast discovery (R4, lecture 04: broadcast, and 06: UDP).

How a new node finds the cluster without knowing any address:

1. It sends DISCOVER as one UDP datagram to the broadcast address
   (255.255.255.255 by default) on the shared discovery port (9100). Every
   node on the same network segment receives it.
2. Every node that hears it answers with DISCOVER_REPLY, sent by UDP unicast
   straight back to the address the DISCOVER came from. The reply holds the
   replier's group view, so the new node learns every member's TCP address.
3. From then on everything goes over TCP.

UDP can lose datagrams and nothing tells us (an omission failure, lecture 06),
so the node manager sends DISCOVER again every second while it is still
discovering.

Two sockets:
* the *listener* is bound to the discovery port on every interface. Several
  nodes on one laptop share the port (SO_REUSEADDR / SO_REUSEPORT), and the
  operating system gives each of them a copy of every broadcast;
* the *asker* has its own random port. We send DISCOVER from it, so replies
  come back only to us and not to the other nodes sharing the listener port.

Datagrams are plain JSON, one message each, checked by ``parse_envelope``
exactly like TCP messages. Anything invalid is dropped and logged.
"""

from __future__ import annotations

import asyncio
import json
import logging
import socket
from collections.abc import Callable
from contextlib import suppress

from dchat.protocol.messages import Envelope
from dchat.protocol.validation import InvalidMessage, parse_envelope

MAX_DATAGRAM = 8192  # bytes; a view with 64 members still fits

log = logging.getLogger("dchat.net")

Addr = tuple[str, int]
OnDatagram = Callable[[Envelope, Addr], None]


def encode_datagram(env: Envelope) -> bytes:
    data = json.dumps(env.model_dump(mode="json"), separators=(",", ":")).encode("utf-8")
    if len(data) > MAX_DATAGRAM:
        raise ValueError(f"datagram of {len(data)} bytes is above {MAX_DATAGRAM}")
    return data


def decode_datagram(data: bytes) -> Envelope:
    if len(data) > MAX_DATAGRAM:
        raise InvalidMessage(f"datagram of {len(data)} bytes is too big")
    try:
        obj = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidMessage(f"not JSON: {exc}") from exc
    if not isinstance(obj, dict):
        raise InvalidMessage("JSON is not an object")
    return parse_envelope(obj)


class _Protocol(asyncio.DatagramProtocol):
    def __init__(self, name: str, on_datagram: OnDatagram) -> None:
        self.name = name
        self.on_datagram = on_datagram

    def datagram_received(self, data: bytes, addr: Addr) -> None:
        try:
            env = decode_datagram(data)
        except InvalidMessage as exc:
            log.warning("dropped bad UDP datagram from %s:%d: %s", addr[0], addr[1], exc)
            return
        self.on_datagram(env, addr)

    def error_received(self, exc: Exception) -> None:
        log.debug("UDP %s socket error: %r", self.name, exc)


def _listener_socket(port: int) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if hasattr(socket, "SO_REUSEPORT"):  # Linux and macOS; Windows shares with SO_REUSEADDR
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    sock.bind(("", port))  # every interface, or broadcasts would not reach us
    sock.setblocking(False)
    return sock


class UdpDiscovery:
    def __init__(
        self,
        *,
        port: int,
        broadcast_addr: str,
        on_discover: OnDatagram,
        on_reply: OnDatagram,
    ) -> None:
        self.port = port
        self.broadcast_addr = broadcast_addr
        self._on_discover = on_discover
        self._on_reply = on_reply
        self._listener: asyncio.DatagramTransport | None = None
        self._asker: asyncio.DatagramTransport | None = None

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        self._listener, _ = await loop.create_datagram_endpoint(
            lambda: _Protocol("listener", self._on_discover), sock=_listener_socket(self.port)
        )
        self._asker, _ = await loop.create_datagram_endpoint(
            lambda: _Protocol("asker", self._on_reply),
            local_addr=("0.0.0.0", 0),
            allow_broadcast=True,
        )

    async def stop(self) -> None:
        for transport in (self._listener, self._asker):
            if transport is not None:
                transport.close()
        self._listener = self._asker = None

    def broadcast(self, env: Envelope) -> None:
        """Send DISCOVER to everyone on the network segment."""
        if self._asker is None:
            return
        with suppress(OSError):  # no network at all: the seeds are still tried
            self._asker.sendto(encode_datagram(env), (self.broadcast_addr, self.port))

    def reply(self, env: Envelope, addr: Addr) -> None:
        """Answer one DISCOVER, straight back to the node that asked."""
        if self._listener is None:
            return
        with suppress(OSError):
            self._listener.sendto(encode_datagram(env), addr)
