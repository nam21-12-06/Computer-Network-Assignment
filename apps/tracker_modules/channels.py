"""Channel management and membership tracking."""

from typing import List, Optional
from uuid import uuid4
from .models import Channel, TrackerError


class ChannelMixin:
    """Mixin implementing channel lifecycle and membership operations."""

    def create_channel(
        self, owner_id: object, name: object, now: Optional[float] = None,
        user_id: Optional[str] = None,
    ) -> dict:
        """Create a channel and add the active owner as its first member."""
        normalized_name = self._required_text(name, "name")
        current_time = self._now(now)
        with self._lock:
            self._cleanup_locked(current_time)
            owner = self._require_peer_locked(owner_id, user_id=user_id)
            channel = Channel(
                channel_id=uuid4().hex,
                name=normalized_name,
                owner_id=owner.user_id,
                created_at=current_time,
                member_ids={owner.user_id},
            )
            self._channels[channel.channel_id] = channel
            return channel.as_dict()

    def join_channel(self, peer_id: object, channel_id: object,
                     user_id: Optional[str] = None) -> dict:
        """Join using an active peer; membership belongs to its user account."""
        with self._lock:
            self._cleanup_locked(self._now(None))
            peer = self._require_peer_locked(peer_id, user_id=user_id)
            channel = self._require_channel_locked(channel_id)
            channel.member_ids.add(peer.user_id)
            return channel.as_dict()

    def leave_channel(self, peer_id: object, channel_id: object,
                      user_id: Optional[str] = None) -> dict:
        """Remove a peer and transfer ownership or delete an empty channel."""
        with self._lock:
            peer = self._require_peer_locked(
                peer_id, active=False, user_id=user_id
            )
            channel = self._require_channel_locked(channel_id)
            if peer.user_id not in channel.member_ids:
                raise TrackerError("peer is not a member of this channel", 409)

            channel.member_ids.remove(peer.user_id)
            if not channel.member_ids:
                del self._channels[channel.channel_id]
                return {"channel_id": channel.channel_id, "deleted": True}

            if channel.owner_id == peer.user_id:
                channel.owner_id = sorted(channel.member_ids)[0]
            return channel.as_dict()

    def list_channels_for_peer(self, peer_id: object,
                               user_id: Optional[str] = None) -> List[dict]:
        """Return every channel joined by a peer, including inactive peers."""
        with self._lock:
            peer = self._require_peer_locked(
                peer_id, active=False, user_id=user_id
            )
            channels = [
                channel.as_dict()
                for channel in self._channels.values()
                if peer.user_id in channel.member_ids
            ]
        return sorted(channels, key=lambda channel: (channel["name"], channel["channel_id"]))

    def list_all_channels(self, peer_id: object = None,
                          user_id: Optional[str] = None) -> List[dict]:
        """Return all existing channels and whether the peer's user has joined."""
        with self._lock:
            peer_user_id = None
            if peer_id is not None:
                peer = (
                    self._require_peer_locked(
                        peer_id, active=False, user_id=user_id
                    )
                    if user_id is not None
                    else self._peers.get(str(peer_id).strip())
                )
                if peer is not None:
                    peer_user_id = peer.user_id
            channels = []
            for channel in self._channels.values():
                info = channel.as_dict()
                info["joined"] = bool(
                    peer_user_id and peer_user_id in channel.member_ids
                )
                channels.append(info)
        return sorted(channels, key=lambda channel: (channel["name"], channel["channel_id"]))

    def list_channel_members(self, channel_id: object, active_only: bool = True) -> List[dict]:
        """Return channel members, normally limited to live P2P targets."""
        with self._lock:
            # Refresh peer liveness before filtering, even if discovery has not run yet.
            self._cleanup_locked(self._now(None))
            channel = self._require_channel_locked(channel_id)
            members = []
            for peer in self._peers.values():
                if peer.user_id in channel.member_ids and (
                    not active_only or peer.status == "active"
                ):
                    members.append(peer.as_dict())
        return sorted(members, key=lambda peer: peer["peer_id"])
