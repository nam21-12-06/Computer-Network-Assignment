"""Messaging, history synchronization, event polling, and incoming frame handling."""

import asyncio
import base64
import logging
from typing import List, Optional, Tuple

from modules.p2p.messaging.events import EventCursorExpired
from modules.p2p.messaging.models import DIRECT, GROUP
from modules.p2p.messaging.service import ChannelAccessDenied, PeerUnavailable

from .messaging_adapters import MSG_FRAME_TYPE

LOGGER = logging.getLogger(__name__)


class PeerMessagingMixin:
    """Mixin adding chat dispatch, offline sync, UI event polling, and frame intake."""

    def _format_message(
        self, msg_id, kind, sender_id, target_id, sender_seq, timestamp_ms, text
    ) -> dict:
        sender_peer = self.ids.peer_name(sender_id)
        sender_user = self.ids.peer_users.get(sender_peer, sender_peer)
        if kind == DIRECT:
            scope = "direct"
            target_str = self.ids.peer_name(target_id)
        else:
            scope = "group"
            target_str = self.ids.channel_str(target_id)
        return {
            "msg_id": str(msg_id),
            "scope": scope,
            "sender_peer_id": sender_peer,
            "sender_user_id": sender_user,
            "target_id": target_str,
            "channel_name": self.ids.chan_names.get(target_str, target_str),
            "sender_seq": sender_seq,
            "timestamp_ms": timestamp_ms,
            "text": text,
            "mine": sender_peer == self.peer_id,
        }

    def _serialize_message(self, msg) -> dict:
        return self._format_message(
            msg.msg_id,
            msg.kind,
            msg.sender_id,
            msg.target_id,
            msg.sender_seq,
            msg.timestamp_ms,
            msg.text,
        )

    def _format_report(self, report) -> dict:
        return {
            "msg_id": str(report.msg_id),
            "dispatched_peers": [self.ids.peer_name(p) for p in report.dispatched_peers],
            "failed_peers": [self.ids.peer_name(p) for p in report.failed_peers],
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
        return self._format_report(report)

    async def send_group(self, text: str, channel_id: Optional[str] = None) -> dict:
        """Send a broadcast or channel-scoped P2P group message."""
        self._require_started()
        assert self.messaging is not None and self.transport is not None
        if not channel_id or channel_id == "broadcast":
            chan_int = 0
        else:
            chan_int = await self._refresh_channel_members(channel_id)
        report = self.messaging.send_broadcast(text, channel_id=chan_int)
        await self.transport.flush()
        return self._format_report(report)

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
                payload = self._format_message(
                    payload["msg_id"],
                    payload["kind"],
                    payload["sender_id"],
                    payload["target_id"],
                    payload["sender_seq"],
                    payload["timestamp_ms"],
                    payload["text"],
                )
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
