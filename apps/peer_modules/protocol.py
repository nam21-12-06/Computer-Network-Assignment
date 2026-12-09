"""Encrypted newline-delimited JSON framing and TCP stream shutdown helpers."""

import asyncio
import base64
import binascii
from contextlib import suppress
import hashlib
import json
import os

from modules.p2p.security import SecurityError, decrypt_payload, encrypt_payload

MAX_FRAME_BYTES = 65536
DEFAULT_PSK_SECRET = "streaprous-p2p-shared-secret"


def get_default_psk() -> bytes:
    """Derive a 32-byte AES-256 pre-shared key from P2P_SECRET_KEY or the default secret."""
    secret = os.environ.get("P2P_SECRET_KEY", DEFAULT_PSK_SECRET)
    return hashlib.sha256(secret.encode("utf-8")).digest()


async def _close_writer(writer, *, abort=False):
    """Close a stream, discarding pending writes if the connection failed."""
    with suppress(OSError):
        if abort:
            writer.transport.abort()
        else:
            writer.close()
        # StreamWriter.wait_closed() was added in Python 3.7.
        wait_closed = getattr(writer, "wait_closed", None)
        if wait_closed is not None:
            await wait_closed()


class FrameMixin:
    """Mixin implementing AES-256-GCM encrypted JSON frame I/O over asyncio streams."""

    def _get_security_key(self) -> bytes:
        """Return the active 32-byte AES-GCM key for this peer."""
        key = getattr(self, "security_key", None)
        return key if key is not None else get_default_psk()

    async def _read_frame(self, reader: asyncio.StreamReader) -> dict:
        """Read, authenticate, decrypt, and decode a single newline-delimited frame."""
        # TCP is a byte stream: newline marks frame boundaries regardless of recv() chunks.
        data = await reader.readline()
        if not data:
            raise EOFError("peer closed the connection")
        if len(data) > MAX_FRAME_BYTES or not data.endswith(b"\n"):
            raise ValueError("frame is too large or incomplete")
        try:
            encrypted = base64.b64decode(data[:-1], validate=True)
        except (ValueError, binascii.Error) as exc:
            raise SecurityError("Invalid encrypted frame encoding") from exc
        plaintext = decrypt_payload(encrypted, self._get_security_key())
        frame = json.loads(plaintext.decode("utf-8"))
        if not isinstance(frame, dict):
            raise ValueError("frame must be a JSON object")
        return frame

    async def _write_frame(self, writer: asyncio.StreamWriter, frame: dict, timeout=None) -> None:
        """Encode and encrypt a frame, with an optional timeout on draining the stream."""
        plaintext = json.dumps(frame, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        encrypted = encrypt_payload(plaintext, self._get_security_key())
        data = base64.b64encode(encrypted) + b"\n"
        if len(data) > MAX_FRAME_BYTES:
            raise ValueError("frame is too large")
        writer.write(data)
        await asyncio.wait_for(writer.drain(), timeout=timeout)
