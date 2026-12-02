"""Messaging orchestration independent of sockets, HTTP and UI rendering."""

from collections import namedtuple

from .codec import decode_body, encode_body
from .models import (
    DIRECT, GROUP, MAX_SYNC_BATCH, MAX_U32, ProtocolError, SyncEnd, SyncRequest,
    check_scope, require_int,
)
from .sync import SyncManager


class PeerUnavailable(RuntimeError):
    """Raised when a direct message targets an unconnected peer."""


class ChannelAccessDenied(RuntimeError):
    """Raised when a peer attempts to access a channel without membership."""


SendReport = namedtuple(
    "SendReport", "msg_id attempted_peers dispatched_peers failed_peers"
)


class TransportPort(object):
    """Abstract transport interface for dispatching encoded message bodies."""

    def send(self, peer_id, body):
        """Accept one complete body, or raise on failure; no delivery receipt."""
        raise NotImplementedError


class DirectoryPort(object):
    """Abstract directory interface exposing peer connectivity and membership."""

    def connected_peers(self):
        """Return the set of currently connected peer IDs."""
        raise NotImplementedError

    def channel_members(self, channel_id):
        """Return the set of peer IDs belonging to channel_id."""
        raise NotImplementedError

    def is_channel_member(self, peer_id, channel_id):
        """Return True if peer_id is a member of channel_id."""
        raise NotImplementedError


class MessagingService(object):
    """Coordinate outgoing/incoming P2P messages, storage, sync, and events."""
    def __init__(self, local_peer_id, store, transport, directory, events):
        require_int("local_peer_id", local_peer_id, 1, MAX_U32)
        if store.local_peer_id != local_peer_id:
            raise ValueError("Store belongs to a different peer")
        self.local_peer_id = local_peer_id
        self.store = store
        self.transport = transport
        self.directory = directory
        self.events = events
        self.sync = SyncManager(
            local_peer_id, store, transport.send, directory.is_channel_member, events
        )

    @staticmethod
    def _event_message(message):
        return {
            "msg_id": str(message.msg_id),
            "kind": message.kind,
            "sender_id": message.sender_id,
            "target_id": message.target_id,
            "sender_seq": message.sender_seq,
            "timestamp_ms": message.timestamp_ms,
            "text": message.text,
        }

    def _send_to(self, message, recipients):
        attempted = tuple(sorted(set(recipients) - {self.local_peer_id}))
        for peer_id in attempted:
            require_int("peer_id", peer_id, 1, MAX_U32)
        body = encode_body(message)
        dispatched, failed = [], []
        for peer_id in attempted:
            try:
                self.transport.send(peer_id, body)
            except Exception:
                failed.append(peer_id)
            else:
                dispatched.append(peer_id)
        return SendReport(message.msg_id, attempted, tuple(dispatched), tuple(failed))

    def send_direct(self, receiver_id, text):
        """Persist and dispatch a direct message to one connected peer."""
        require_int("receiver_id", receiver_id, 1, MAX_U32)
        if receiver_id == self.local_peer_id:
            raise ProtocolError("cannot send direct message to self")
        if receiver_id not in self.directory.connected_peers():
            raise PeerUnavailable("peer is not connected")
        message = self.store.create_outgoing(DIRECT, receiver_id, text)
        self.events.publish("message_sent", self._event_message(message))
        return self._send_to(message, [receiver_id])

    def send_broadcast(self, text, channel_id=0):
        """Persist and multicast a group message to channel or broadcast peers."""
        check_scope(GROUP, channel_id)
        if channel_id and not self.directory.is_channel_member(
            self.local_peer_id, channel_id
        ):
            raise ChannelAccessDenied("local peer is not a channel member")
        recipients = set(self.directory.connected_peers())
        if channel_id:
            recipients.intersection_update(self.directory.channel_members(channel_id))
        message = self.store.create_outgoing(GROUP, channel_id, text)
        self.events.publish("message_sent", self._event_message(message))
        return self._send_to(message, recipients)

    def receive_body(self, from_peer_id, body):
        """The connection layer must supply an authenticated source identity."""
        require_int("from_peer_id", from_peer_id, 1, MAX_U32)
        if from_peer_id == self.local_peer_id:
            raise ProtocolError("cannot receive from self")
        message = decode_body(body)
        if isinstance(message, SyncRequest):
            self.sync.handle_request(from_peer_id, message)
            return None
        if isinstance(message, SyncEnd):
            self.sync.handle_end(from_peer_id, message)
            return None
        if message.sender_id != from_peer_id:
            raise ProtocolError("sender does not match connection identity")
        if message.kind == DIRECT:
            if message.target_id != self.local_peer_id:
                raise ProtocolError("direct message is addressed to another peer")
        elif message.target_id and not (
            self.directory.is_channel_member(self.local_peer_id, message.target_id)
            and self.directory.is_channel_member(from_peer_id, message.target_id)
        ):
            raise ChannelAccessDenied("both peers must belong to the channel")
        inserted = self.store.save_incoming(message)
        if inserted:
            self.events.publish("message_received", self._event_message(message))
        return inserted

    def request_sync(self, peer_id, scope, target_id, limit=MAX_SYNC_BATCH):
        """Request missed message replay from peer_id for the given scope."""
        return self.sync.request(peer_id, scope, target_id, limit)

    def on_peer_disconnected(self, peer_id):
        """Clean up pending sync streams after peer_id disconnects."""
        self.sync.on_connection_closed(peer_id)

    def history(self, kind, target_id, limit=50):
        """Return persisted message history for a direct or group conversation."""
        return self.store.history(kind, target_id, limit)
