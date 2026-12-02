"""Newline-delimited JSON framing and TCP stream shutdown helpers."""

import asyncio
from contextlib import suppress
import json

MAX_FRAME_BYTES = 65536


async def _close_writer(writer):
    """Python 3.6 does not provide StreamWriter.wait_closed()."""
    writer.close()
    wait_closed = getattr(writer, "wait_closed", None)
    if wait_closed is not None:
        with suppress(OSError):
            await wait_closed()


class FrameMixin:
    """Mixin implementing newline-delimited JSON frame I/O over asyncio streams."""
    @staticmethod
    async def _read_frame(reader: asyncio.StreamReader) -> dict:
        # TCP is a byte stream: newline marks frame boundaries regardless of recv() chunks.
        data = await reader.readline()
        if not data:
            raise EOFError("peer closed the connection")
        if len(data) > MAX_FRAME_BYTES or not data.endswith(b"\n"):
            raise ValueError("frame is too large or incomplete")
        frame = json.loads(data.decode("utf-8"))
        if not isinstance(frame, dict):
            raise ValueError("frame must be a JSON object")
        return frame

    @staticmethod
    async def _write_frame(writer: asyncio.StreamWriter, frame: dict) -> None:
        data = json.dumps(frame, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
        if len(data) > MAX_FRAME_BYTES:
            raise ValueError("frame is too large")
        writer.write(data)
        await writer.drain()
