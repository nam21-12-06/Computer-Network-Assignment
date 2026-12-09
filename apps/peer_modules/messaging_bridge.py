"""Adapter bridging PeerNode (TCP P2P) with modules.p2p.messaging."""

import asyncio
import base64
import logging
import zlib
from typing import Dict, List, Optional, Set, Tuple

from apps.peer import PeerNode, TrackerClient, TrackerClientError
from modules.p2p.file_transfer import FileTransfer
from modules.p2p.messaging.events import EventBus, EventCursorExpired
from modules.p2p.messaging.models import DIRECT, GROUP
from modules.p2p.messaging.service import (
    ChannelAccessDenied,
    DirectoryPort,
    MessagingService,
    PeerUnavailable,
    TransportPort,
)
from modules.p2p.messaging.store import MessageStore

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


class HybridPeerApp:
    """High-level coordinator uniting Auth, Tracker, PeerNode, and MessagingService."""

    def __init__(
        self,
        peer_id: str,
        user_id: str,
        tracker_url: str,
        listen_ip: str = "0.0.0.0",
        listen_port: int = 0,
        advertised_ip: Optional[str] = None,
        db_path: str = ":memory:",
        heartbeat_interval: float = 20.0,
    ) -> None:
        self.peer_id = peer_id
        self.user_id = user_id
        self.tracker_url = tracker_url
        self.listen_ip = listen_ip
        self.listen_port = listen_port
        self.advertised_ip = advertised_ip
        self.db_path = db_path
        self.heartbeat_interval = heartbeat_interval

        self.tracker_client = TrackerClient(tracker_url)
        self.logged_in = False
        self.started = False
        self.node: Optional[PeerNode] = None
        self.ids = _IdRegistry()
        self.store: Optional[MessageStore] = None
        self.events = EventBus(capacity=512)
        self.file_transfer: Optional[FileTransfer] = None
        self.transport: Optional[PeerTransportPort] = None
        self.directory: Optional[PeerDirectoryPort] = None
        self.messaging: Optional[MessagingService] = None
        self._incoming_task: Optional[asyncio.Future] = None
        self._channels_cache: List[dict] = []
        self._peers_cache: List[dict] = []

    def _init_runtime(self) -> None:
        local_int = self.ids.register_peer(self.peer_id, self.user_id)
        if self.store is not None:
            self.store.close()
        self.store = MessageStore(self.db_path, local_int)
        self.events = EventBus(capacity=512)
        self.node = PeerNode(
            self.peer_id,
            self.user_id,
            self.tracker_client,
            listen_ip=self.listen_ip,
            listen_port=self.listen_port,
            heartbeat_interval=self.heartbeat_interval,
            advertised_ip=self.advertised_ip,
        )
        self.transport = PeerTransportPort(self.node, self.ids)
        self.directory = PeerDirectoryPort(self.node, self.ids)
        self.messaging = MessagingService(
            local_int, self.store, self.transport, self.directory, self.events
        )

    async def start(self) -> None:
        """Start the underlying PeerNode listener, register with Tracker, and consume P2P frames."""
        if self.started:
            return
        self._init_runtime()
        assert self.node is not None
        try:
            await self.node.start()
            self.file_transfer = FileTransfer(
                self.node._get_security_key(), publish=self.events.publish
            )
            await self.file_transfer.start(self.listen_ip, self.node.listen_port)
        except BaseException:
            await self.stop()
            raise
        self.listen_port = self.node.listen_port
        self.started = True
        self._incoming_task = asyncio.ensure_future(self._incoming_loop())
        try:
            await self.refresh_peers()
            await self.refresh_channels()
        except TrackerClientError:
            LOGGER.warning("Initial tracker refresh failed", exc_info=True)

    async def login(self, username: str, password: str) -> dict:
        """Authenticate against Tracker Server, then start and register this PeerNode."""
        result = await self.tracker_client.login(username, password)
        resolved_user = result.get("username") or username
        if self.started and resolved_user != self.user_id:
            await self.stop()
        self.user_id = str(resolved_user)
        if not self.started:
            await self.start()
        self.logged_in = True
        return {
            "message": result.get("message", "Logged in"),
            "username": self.user_id,
            "peer_id": self.peer_id,
            "listen_port": self.listen_port,
        }

    async def logout(self) -> dict:
        """Stop PeerNode (disconnecting from Tracker) and revoke HTTP session."""
        await self.stop()
        try:
            await self.tracker_client.logout()
        except TrackerClientError:
            pass
        self.logged_in = False
        return {"message": "Logged out"}

    async def stop(self) -> None:
        """Cleanly shut down incoming loop, PeerNode, and SQLite store."""
        if self.file_transfer is not None:
            self.file_transfer.close()
            self.file_transfer = None
        if self._incoming_task is not None:
            self._incoming_task.cancel()
            await asyncio.gather(self._incoming_task, return_exceptions=True)
            self._incoming_task = None
        if self.transport is not None:
            await self.transport.flush()
        if self.node is not None:
            await self.node.close()
            self.node = None
        if self.store is not None:
            self.store.close()
            self.store = None
        self.messaging = None
        self.transport = None
        self.directory = None
        self.started = False

    def _require_started(self) -> None:
        if not self.started or self.node is None or self.messaging is None:
            raise RuntimeError("Peer is not started. Please login first.")

    def status_dict(self) -> dict:
        """Return a JSON-serializable snapshot of local peer state."""
        connected = sorted(self.node.connections.keys()) if self.node else []
        return {
            "mode": "hybrid_p2p",
            "peer_id": self.peer_id,
            "user_id": self.user_id,
            "logged_in": self.logged_in,
            "started": self.started,
            "listen_ip": self.listen_ip,
            "listen_port": self.listen_port,
            "advertised_ip": self.advertised_ip,
            "tracker_url": self.tracker_url,
            "connected_peers": connected,
        }

    async def refresh_peers(self) -> List[dict]:
        """Discover active peers from the tracker and annotate connectivity."""
        self._require_started()
        assert self.node is not None
        peers = await self.node.discover()
        connected = set(self.node.connections.keys())
        enriched = []
        for peer in peers:
            pid = peer["peer_id"]
            self.ids.register_peer(pid, peer.get("user_id"))
            item = dict(peer)
            item["connected"] = pid in connected
            enriched.append(item)
        self._peers_cache = enriched
        return enriched

    async def connect_peer(self, target_peer_id: str, auto_sync: bool = True) -> dict:
        """Connect directly to target_peer_id and optionally synchronize history."""
        self._require_started()
        assert self.node is not None
        self.ids.register_peer(target_peer_id)
        await self.node.connect_peer(target_peer_id)
        await self.refresh_peers()
        await self.refresh_channels()
        if auto_sync:
            await self.sync_with_peer(target_peer_id)
        return {"message": "Connected to peer", "target_peer_id": target_peer_id}

    async def disconnect_peer(self, target_peer_id: str) -> dict:
        """Disconnect from target_peer_id and clear pending sync streams."""
        self._require_started()
        assert self.node is not None and self.messaging is not None
        await self.node.disconnect_peer(target_peer_id)
        target_int = self.ids.peer_str_to_int.get(target_peer_id)
        if target_int is not None:
            self.messaging.on_peer_disconnected(target_int)
        return {"message": "Disconnected from peer", "target_peer_id": target_peer_id}

    async def refresh_channels(self) -> List[dict]:
        """Fetch channels and active member rosters from the tracker."""
        self._require_started()
        assert self.directory is not None
        res = await self.tracker_client.post("/channels/list", {"peer_id": self.peer_id})
        channels = res.get("channels", [])
        local_int = self.ids.register_peer(self.peer_id, self.user_id)
        new_members_map: Dict[int, Set[int]] = {}
        enriched = []
        for ch in channels:
            cid = ch["channel_id"]
            chan_int = self.ids.register_channel(cid, ch.get("name"))
            member_ints: Set[int] = set()
            if ch.get("joined"):
                member_ints.add(local_int)
            try:
                m_res = await self.tracker_client.post(
                    "/channels/members", {"channel_id": cid}
                )
                active_members = m_res.get("members", [])
            except TrackerClientError:
                active_members = []
            for m in active_members:
                member_ints.add(self.ids.register_peer(m["peer_id"], m.get("user_id")))
            new_members_map[chan_int] = member_ints
            item = dict(ch)
            item["active_peers"] = [m["peer_id"] for m in active_members]
            item["member_count"] = ch.get("member_count", len(ch.get("member_ids", [])))
            enriched.append(item)
        self.directory.channel_member_peers = new_members_map
        self._channels_cache = enriched
        return enriched

    async def create_channel(self, name: str) -> dict:
        """Create a new channel on the tracker and refresh local membership."""
        self._require_started()
        res = await self.tracker_client.post(
            "/channels/create", {"peer_id": self.peer_id, "name": name}
        )
        await self.refresh_channels()
        return res["channel"]

    async def join_channel(self, channel_id: str) -> dict:
        """Join an existing channel on the tracker and refresh local membership."""
        self._require_started()
        res = await self.tracker_client.post(
            "/channels/join", {"peer_id": self.peer_id, "channel_id": channel_id}
        )
        await self.refresh_channels()
        return res["channel"]

    async def leave_channel(self, channel_id: str) -> dict:
        """Leave a channel on the tracker and refresh local membership."""
        self._require_started()
        res = await self.tracker_client.post(
            "/channels/leave", {"peer_id": self.peer_id, "channel_id": channel_id}
        )
        await self.refresh_channels()
        return res["channel"]

    def _serialize_message(self, msg) -> dict:
        sender_peer = self.ids.peer_name(msg.sender_id)
        sender_user = self.ids.peer_users.get(sender_peer, sender_peer)
        if msg.kind == DIRECT:
            scope = "direct"
            target_str = self.ids.peer_name(msg.target_id)
        else:
            scope = "group"
            target_str = self.ids.channel_str(msg.target_id)
        return {
            "msg_id": str(msg.msg_id),
            "scope": scope,
            "sender_peer_id": sender_peer,
            "sender_user_id": sender_user,
            "target_id": target_str,
            "channel_name": self.ids.chan_names.get(target_str, target_str),
            "sender_seq": msg.sender_seq,
            "timestamp_ms": msg.timestamp_ms,
            "text": msg.text,
            "mine": sender_peer == self.peer_id,
        }

    async def send_direct(self, target_peer_id: str, text: str) -> dict:
        """Send a direct P2P message to target_peer_id, connecting if needed."""
        self._require_started()
        assert self.node is not None and self.messaging is not None and self.transport is not None
        target_int = self.ids.register_peer(target_peer_id)
        if target_peer_id not in self.node.connections:
            await self.connect_peer(target_peer_id, auto_sync=False)
        report = self.messaging.send_direct(target_int, text)
        await self.transport.flush()
        return {
            "msg_id": str(report.msg_id),
            "dispatched_peers": [self.ids.peer_name(p) for p in report.dispatched_peers],
            "failed_peers": [self.ids.peer_name(p) for p in report.failed_peers],
        }

    async def send_file(self, target_peer_id: str, filename: str, data: bytes) -> dict:
        self._require_started()
        file_transfer = self.file_transfer
        assert file_transfer is not None
        result = await self.tracker_client.post("/tracker/connect-peer", {
            "peer_id": self.peer_id, "target_peer_id": target_peer_id,
        })
        target = result["target"]
        address = (target["ip"], target["listen_port"])
        transfer_id = await file_transfer.send(address, filename, data, target_peer_id)
        return {"transfer_id": transfer_id, "filename": filename, "size": len(data)}

    def get_received_file(self, transfer_id: str) -> Optional[Tuple[str, bytes]]:
        self._require_started()
        assert self.file_transfer is not None
        return self.file_transfer.get_received_file(transfer_id)

    async def send_group(self, text: str, channel_id: Optional[str] = None) -> dict:
        """Send a broadcast or channel-scoped P2P group message."""
        self._require_started()
        assert self.messaging is not None and self.transport is not None
        if not channel_id or channel_id == "broadcast":
            chan_int = 0
        else:
            await self.refresh_channels()
            chan_int = self.ids.register_channel(channel_id)
        report = self.messaging.send_broadcast(text, channel_id=chan_int)
        await self.transport.flush()
        return {
            "msg_id": str(report.msg_id),
            "dispatched_peers": [self.ids.peer_name(p) for p in report.dispatched_peers],
            "failed_peers": [self.ids.peer_name(p) for p in report.failed_peers],
        }

    def get_history(self, scope: str, target_id: str, limit: int = 50) -> List[dict]:
        """Return serialized local message history for the requested scope."""
        self._require_started()
        assert self.messaging is not None
        if scope == "direct":
            target_int = self.ids.register_peer(target_id)
            msgs = self.messaging.history(DIRECT, target_int, limit=limit)
        else:
            chan_int = (
                0
                if (not target_id or target_id == "broadcast")
                else self.ids.register_channel(target_id)
            )
            msgs = self.messaging.history(GROUP, chan_int, limit=limit)
        return [self._serialize_message(m) for m in msgs]

    async def sync_with_peer(self, target_peer_id: str) -> dict:
        """Initiate history synchronization with one connected peer."""
        self._require_started()
        assert self.node is not None and self.messaging is not None and self.transport is not None
        if target_peer_id not in self.node.connections:
            raise PeerUnavailable("peer is not connected")
        peer_int = self.ids.register_peer(target_peer_id)
        synced_scopes = []
        # Sync direct messages and global broadcast
        for kind, tid, label in [(DIRECT, peer_int, "direct"), (GROUP, 0, "broadcast")]:
            try:
                self.messaging.request_sync(peer_int, kind, tid)
                synced_scopes.append(label)
            except Exception:
                pass
        # Sync every joined channel that this peer also belongs to
        for ch in self._channels_cache:
            if ch.get("joined"):
                chan_int = self.ids.register_channel(ch["channel_id"], ch.get("name"))
                if self.directory and self.directory.is_channel_member(peer_int, chan_int):
                    try:
                        self.messaging.request_sync(peer_int, GROUP, chan_int)
                        synced_scopes.append(ch["channel_id"])
                    except Exception:
                        pass
        await self.transport.flush()
        return {"peer_id": target_peer_id, "scopes": synced_scopes}

    async def sync_all(self) -> dict:
        """Synchronize message history across all connected peers."""
        self._require_started()
        assert self.node is not None
        await self.refresh_channels()
        results = []
        for peer_str in list(self.node.connections.keys()):
            try:
                results.append(await self.sync_with_peer(peer_str))
            except Exception as exc:
                LOGGER.warning("Sync with %s failed: %s", peer_str, exc)
        return {"synced": results}

    def poll_events(self, after_id: int = 0, limit: int = 100) -> Tuple[List[dict], int, bool]:
        """Return incremental local UI events published after after_id."""
        if not self.started:
            return [], after_id, False
        expired = False
        try:
            events, cursor = self.events.poll(after_id=after_id, limit=limit)
        except EventCursorExpired as err:
            expired = True
            events, cursor = self.events.poll(after_id=err.latest_id, limit=limit)
        except ValueError:
            return [], 0, True

        out = []
        for ev in events:
            payload = dict(ev.payload)
            if ev.name in ("message_sent", "message_received"):
                sender_peer = self.ids.peer_name(payload["sender_id"])
                sender_user = self.ids.peer_users.get(sender_peer, sender_peer)
                if payload["kind"] == DIRECT:
                    scope = "direct"
                    target_str = self.ids.peer_name(payload["target_id"])
                else:
                    scope = "group"
                    target_str = self.ids.channel_str(payload["target_id"])
                payload = {
                    "msg_id": payload["msg_id"],
                    "scope": scope,
                    "sender_peer_id": sender_peer,
                    "sender_user_id": sender_user,
                    "target_id": target_str,
                    "channel_name": self.ids.chan_names.get(target_str, target_str),
                    "sender_seq": payload["sender_seq"],
                    "timestamp_ms": payload["timestamp_ms"],
                    "text": payload["text"],
                    "mine": sender_peer == self.peer_id,
                }
            out.append({"event_id": ev.event_id, "name": ev.name, "payload": payload})
        return out, cursor, expired

    async def _incoming_loop(self) -> None:
        assert self.node is not None
        try:
            while True:
                sender_peer, frame = await self.node.incoming.get()
                await self._handle_incoming_frame(sender_peer, frame)
        except asyncio.CancelledError:
            return

    async def _handle_incoming_frame(self, sender_peer: str, frame: dict) -> None:
        if not isinstance(frame, dict) or frame.get("type") != MSG_FRAME_TYPE:
            return
        assert self.messaging is not None and self.transport is not None
        from_int = self.ids.register_peer(sender_peer, frame.get("sender_user"))
        raw_b64 = frame.get("body", "")
        try:
            body_bytes = base64.b64decode(raw_b64.encode("ascii"))
        except Exception:
            LOGGER.warning("Invalid base64 message body from %s", sender_peer)
            return
        try:
            self.messaging.receive_body(from_int, body_bytes)
        except ChannelAccessDenied:
            # Membership cache may be stale if peer just joined a channel; refresh once and retry.
            try:
                await self.refresh_channels()
                self.messaging.receive_body(from_int, body_bytes)
            except Exception as exc:
                LOGGER.warning(
                    "Rejected message from %s after channel refresh: %s",
                    sender_peer,
                    exc,
                )
        except Exception as exc:
            LOGGER.warning("Failed processing P2P message from %s: %s", sender_peer, exc)
        finally:
            await self.transport.flush()
