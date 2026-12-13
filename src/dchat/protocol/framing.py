"""Length-prefixed JSON framing over TCP (lecture 06: marshalling).

TCP is a byte stream, not a message stream. One read can return half a message,
or three messages glued together. So every frame is:

    4-byte big-endian length  +  that many bytes of UTF-8 JSON

Reading rules (blueprint section 5.1):
1. Read exactly 4 bytes and decode the length.
2. If the length is over the limit, the stream is unusable: the caller closes it.
3. Read exactly that many bytes. ``readexactly`` waits for partial reads.
4. If the JSON is invalid, the frame was still read completely, so the stream
   stays in sync and the caller drops the frame and keeps reading.
"""

from __future__ import annotations

import asyncio
import json
import struct
from typing import Any

HEADER = struct.Struct(">I")
MAX_FRAME_BYTES = 1024 * 1024  # 1 MiB


class FrameError(Exception):
    """Base class for framing problems."""


class OversizeFrame(FrameError):
    """The announced length is over the limit. Close the connection."""


class MalformedFrame(FrameError):
    """The body was read completely but is not a JSON object. Drop it, keep reading."""


def encode_frame(obj: dict[str, Any], max_size: int = MAX_FRAME_BYTES) -> bytes:
    """Turn a JSON object into one frame (header + body)."""
    body = json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if len(body) > max_size:
        raise OversizeFrame(f"frame of {len(body)} bytes is over the {max_size} byte limit")
    return HEADER.pack(len(body)) + body


def decode_body(body: bytes) -> dict[str, Any]:
    """Turn a frame body back into a JSON object, or raise MalformedFrame."""
    try:
        obj = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MalformedFrame(f"invalid JSON: {exc}") from exc
    if not isinstance(obj, dict):
        raise MalformedFrame("frame body is not a JSON object")
    return obj


async def read_frame(
    reader: asyncio.StreamReader, max_size: int = MAX_FRAME_BYTES
) -> dict[str, Any]:
    """Read one frame. Raises ``asyncio.IncompleteReadError`` when the peer disconnects."""
    header = await reader.readexactly(HEADER.size)
    (length,) = HEADER.unpack(header)
    if length > max_size:
        raise OversizeFrame(f"peer announced {length} bytes, the limit is {max_size}")
    body = await reader.readexactly(length)
    return decode_body(body)
