"""High-level coordinator uniting Auth, Tracker, PeerNode, and MessagingService."""

import asyncio
import logging
from typing import Dict, List, Optional, Set, Tuple

from apps.peer import PeerNode, TrackerClient, TrackerClientError
from modules.p2p.file_transfer import FileTransfer
from modules.p2p.messaging.events import EventBus
from modules.p2p.messaging.service import MessagingService
from modules.p2p.messaging.store import MessageStore

from .messaging_adapters import (
    MSG_FRAME_TYPE,
    PeerDirectoryPort,
    PeerTransportPort,
    _IdRegistry,
    id_to_u32,
)
from .peer_messaging import PeerMessagingMixin

LOGGER = logging.getLogger(__name__)

__all__ = [
    "HybridPeerApp",
    "MSG_FRAME_TYPE",
    "PeerDirectoryPort",
    "PeerTransportPort",
    "_IdRegistry",
    "id_to_u32",
]


class HybridPeerApp(PeerMessagingMixin):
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
        await self.node.start()
        try:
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
        self.logged_in = True
        if not self.started:
            await self.start()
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
        """Fetch channels and active member rosters for joined channels from the tracker."""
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
            active_members = []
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

    async def _refresh_channel_members(self, channel_id: str) -> int:
        """Refresh active member cache for a single joined channel."""
        assert self.directory is not None
        chan_int = self.ids.register_channel(channel_id)
        local_int = self.ids.register_peer(self.peer_id, self.user_id)
        try:
            m_res = await self.tracker_client.post(
                "/channels/members", {"channel_id": channel_id}
            )
            members = m_res.get("members", [])
        except TrackerClientError:
            return chan_int
        member_ints = {
            self.ids.register_peer(m["peer_id"], m.get("user_id")) for m in members
        }
        if chan_int in self.directory.channel_member_peers or local_int in member_ints:
            self.directory.channel_member_peers[chan_int] = member_ints
        return chan_int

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
