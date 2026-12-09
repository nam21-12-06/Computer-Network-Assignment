"""ID registry and transport/directory adapters bridging PeerNode to MessagingService."""

import asyncio
import base64
import logging
import zlib
from typing import Dict, Optional, Set

from apps.peer import PeerNode
from modules.p2p.messaging.service import DirectoryPort, TransportPort

LOGGER = logging.getLogger(__name__)
MSG_FRAME_TYPE = "msg_body"


def id_to_u32(value: str) -> int:
    """Deterministically map a non-empty string ID to uint32 in [1, 2^32 - 1]."""
    raw = str(value).strip()
    if not raw:
        raise ValueError("ID must be a non-empty string")
    num = zlib.crc32(raw.encode("utf-8")) & 0xFFFFFFFF
    return num if num != 0 else 1


class _IdRegistry:
    """Two-way mapping between string peer/channel IDs and uint32 protocol IDs."""

    def __init__(self) -> None:
        self.peer_str_to_int: Dict[str, int] = {}
        self.peer_int_to_str: Dict[int, str] = {}
        self.peer_users: Dict[str, str] = {}
        self.chan_str_to_int: Dict[str, int] = {}
        self.chan_int_to_str: Dict[int, str] = {}
        self.chan_names: Dict[str, str] = {}

    def register_peer(self, peer_id: str, user_id: Optional[str] = None) -> int:
        """Map a string peer_id to its 32-bit integer messaging ID."""
        key = str(peer_id).strip()
        num = id_to_u32(key)
        self.peer_str_to_int[key] = num
        self.peer_int_to_str[num] = key
        if user_id:
            self.peer_users[key] = str(user_id)
        return num

    def register_channel(self, channel_id: str, name: Optional[str] = None) -> int:
        """Map a string channel_id to its 32-bit integer messaging ID."""
        key = str(channel_id).strip()
        num = id_to_u32(key)
        self.chan_str_to_int[key] = num
        self.chan_int_to_str[num] = key
        if name:
            self.chan_names[key] = str(name)
        return num

    def peer_name(self, peer_int_id: int) -> str:
        """Resolve a 32-bit peer ID back to its string peer_id."""
        return self.peer_int_to_str.get(peer_int_id, str(peer_int_id))

    def channel_str(self, chan_int_id: int) -> str:
        """Resolve a 32-bit channel ID back to its string channel_id."""
        if chan_int_id == 0:
            return "broadcast"
        return self.chan_int_to_str.get(chan_int_id, str(chan_int_id))


class PeerTransportPort(TransportPort):
    """Implements MessagingService's TransportPort over PeerNode TCP frames."""

    def __init__(self, node: PeerNode, ids: _IdRegistry) -> None:
        self.node = node
        self.ids = ids
        self.pending_sends: Set[asyncio.Future] = set()

    def send(self, peer_id: int, body: bytes) -> None:
        """Schedule asynchronous transmission of an encoded body to peer_id."""
        peer_str = self.ids.peer_int_to_str.get(peer_id)
        if not peer_str or peer_str not in self.node.connections:
            raise ConnectionError("peer is not connected")
        frame = {
            "type": MSG_FRAME_TYPE,
            "body": base64.b64encode(body).decode("ascii"),
            "sender_user": self.node.user_id,
        }
        task = asyncio.ensure_future(self.node.send(peer_str, frame))
        self.pending_sends.add(task)
        task.add_done_callback(self._on_send_done)

    def _on_send_done(self, task: asyncio.Future) -> None:
        self.pending_sends.discard(task)
        if not task.cancelled():
            exc = task.exception()
            if exc is not None:
                LOGGER.warning("Async P2P send failed: %s", exc)

    async def flush(self) -> None:
        """Await completion of all pending outgoing P2P frame writes."""
        if self.pending_sends:
            await asyncio.gather(*list(self.pending_sends), return_exceptions=True)


class PeerDirectoryPort(DirectoryPort):
    """Implements MessagingService's DirectoryPort using PeerNode + channel cache."""

    def __init__(self, node: PeerNode, ids: _IdRegistry) -> None:
        self.node = node
        self.ids = ids
        self.channel_member_peers: Dict[int, Set[int]] = {}

    def connected_peers(self) -> Set[int]:
        """Return integer IDs of all currently connected peers."""
        result = set()
        for peer_str in list(self.node.connections.keys()):
            result.add(self.ids.register_peer(peer_str))
        return result

    def channel_members(self, channel_id: int) -> Set[int]:
        """Return cached member peer IDs for channel_id."""
        return set(self.channel_member_peers.get(channel_id, set()))

    def is_channel_member(self, peer_id: int, channel_id: int) -> bool:
        """Return True if peer_id is cached as a member of channel_id."""
        return peer_id in self.channel_member_peers.get(channel_id, set())
