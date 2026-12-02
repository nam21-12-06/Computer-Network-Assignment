"""
Define valid message structure:
    Version       : 1 byte
    Type          : 1 byte, 0x10=Direct, 0x11=Group
    Message_ID    : 16 bytes
    Sender_ID     : 4 bytes
    Target_ID     : 4 bytes
    Sender_Seq    : 8 bytes
    Timestamp_MS  : 8 bytes
    Text_Length   : 2 bytes
    Text          : UTF-8(N)  (1-4096 bytes)
"""

from collections import namedtuple
from typing import Union
from uuid import UUID, RFC_4122


VERSION = 1
DIRECT = 0x10
GROUP = 0x11
SYNC_REQUEST = 0x12
SYNC_END = 0x13
CHAT_KIND = (DIRECT, GROUP)
MAX_TEXT_BYTES = 4096
MAX_SYNC_BATCH = 100
MAX_U32 = (1 << 32) - 1
MAX_SEQUENCE = (1 << 63) - 1
MAX_TIMESTAMP_MS = (1 << 63) - 1


class ProtocolError(ValueError):
    """Raised when a P2P message or synchronization frame is malformed."""


def require_int(label: str, value: int, lo: int, hi: int) -> None:
    """Validate that value is an exact integer within [lo, hi]."""
    if (type(value) is not int) or (not lo <= value <= hi):
        raise ProtocolError(f"{label} must be between {lo} and {hi}")


def check_scope(kind: int, target_id: int) -> None:
    """Validate message kind and target identifier range."""
    if (type(kind) is not int) or (kind not in CHAT_KIND):
        raise ProtocolError("Invalid message kind")

    min_target = 0
    if kind == DIRECT:
        min_target = 1
    require_int("target_id", target_id, min_target, MAX_U32)


class ChatMessage(namedtuple(
    "ChatMessage", "kind msg_id sender_id target_id sender_seq timestamp_ms text"
)):
    """Immutable, validated chat body with value equality."""

    __slots__ = ()

    def __new__(cls, kind, msg_id, sender_id, target_id, sender_seq, timestamp_ms, text):
        check_scope(kind, target_id)
        if (
            not isinstance(msg_id, UUID)
            or msg_id.version != 4
            or msg_id.variant != RFC_4122
        ):
            raise ProtocolError("msg_id must be UUIDv4")

        require_int("sender_id", sender_id, 1, MAX_U32)
        require_int("sender_seq", sender_seq, 1, MAX_SEQUENCE)
        require_int("timestamp_ms", timestamp_ms, 1, MAX_TIMESTAMP_MS)

        if not isinstance(text, str):
            raise ProtocolError("text must be string")

        try:
            encoded = text.encode("utf-8", errors="strict")
        except UnicodeEncodeError as exc:
            raise ProtocolError("text must be valid UTF-8") from exc

        if not 1 <= len(encoded) <= MAX_TEXT_BYTES:
            raise ProtocolError("Invalid text length")
        return super(ChatMessage, cls).__new__(
            cls, kind, msg_id, sender_id, target_id, sender_seq, timestamp_ms, text
        )


class SyncRequest(namedtuple("SyncRequest", "scope target_id after_seq limit")):
    """Immutable request asking a peer to replay missed messages."""

    __slots__ = ()

    def __new__(cls, scope, target_id, after_seq, limit=MAX_SYNC_BATCH):
        check_scope(scope, target_id)
        require_int("after_seq", after_seq, 0, MAX_SEQUENCE)
        require_int("limit", limit, 1, MAX_SYNC_BATCH)
        return super(SyncRequest, cls).__new__(cls, scope, target_id, after_seq, limit)


class SyncEnd(namedtuple("SyncEnd", "scope target_id last_seq has_more")):
    """Immutable sentinel marking the end of a history sync batch."""

    __slots__ = ()

    def __new__(cls, scope, target_id, last_seq, has_more):
        check_scope(scope, target_id)
        require_int("last_seq", last_seq, 0, MAX_SEQUENCE)

        if type(has_more) is not bool:
            raise ProtocolError("has_more must be bool")
        return super(SyncEnd, cls).__new__(cls, scope, target_id, last_seq, has_more)


Message = Union[ChatMessage, SyncRequest, SyncEnd]
