"""R2: TCP framing handles partial reads, several frames, bad JSON and oversize."""

from __future__ import annotations

import asyncio
import json

import pytest

from dchat.protocol.framing import (
    HEADER,
    MalformedFrame,
    OversizeFrame,
    decode_body,
    encode_frame,
    read_frame,
)


def reader_with(data: bytes, eof: bool = True) -> asyncio.StreamReader:
    reader = asyncio.StreamReader()
    reader.feed_data(data)
    if eof:
        reader.feed_eof()
    return reader


async def test_round_trip_keeps_unicode() -> None:
    msg = {"type": "HELLO", "text": "Grüße 👋"}
    assert await read_frame(reader_with(encode_frame(msg))) == msg


async def test_partial_reads_one_byte_at_a_time() -> None:
    frame = encode_frame({"seq": 42, "content": "hi"})
    reader = asyncio.StreamReader()
    task = asyncio.create_task(read_frame(reader))
    for i in range(len(frame)):
        reader.feed_data(frame[i : i + 1])
        await asyncio.sleep(0)
        if i < len(frame) - 1:
            assert not task.done(), "frame finished before all bytes arrived"
    assert await task == {"seq": 42, "content": "hi"}


async def test_several_frames_in_one_chunk() -> None:
    frames = b"".join(encode_frame({"n": n}) for n in range(5))
    reader = reader_with(frames)
    assert [await read_frame(reader) for _ in range(5)] == [{"n": n} for n in range(5)]


async def test_bad_json_is_dropped_and_stream_stays_in_sync() -> None:
    bad = b"{not json"
    data = HEADER.pack(len(bad)) + bad + encode_frame({"ok": True})
    reader = reader_with(data)
    with pytest.raises(MalformedFrame):
        await read_frame(reader)
    assert await read_frame(reader) == {"ok": True}


async def test_json_that_is_not_an_object_is_malformed() -> None:
    body = json.dumps([1, 2, 3]).encode()
    with pytest.raises(MalformedFrame):
        await read_frame(reader_with(HEADER.pack(len(body)) + body))


def test_invalid_utf8_is_malformed() -> None:
    with pytest.raises(MalformedFrame):
        decode_body(b"\xff\xfe")


async def test_oversize_length_is_refused_before_reading_body() -> None:
    reader = reader_with(HEADER.pack(10_000), eof=False)
    with pytest.raises(OversizeFrame):
        await read_frame(reader, max_size=1000)


def test_encoding_an_oversize_message_fails() -> None:
    with pytest.raises(OversizeFrame):
        encode_frame({"content": "x" * 2000}, max_size=1000)


async def test_peer_disconnect_mid_frame_raises_incomplete_read() -> None:
    frame = encode_frame({"a": 1})
    with pytest.raises(asyncio.IncompleteReadError):
        await read_frame(reader_with(frame[:-2]))
