"""Application-level replay of messages from their original author."""

from threading import RLock

from .codec import encode_body
from .models import (
    DIRECT, MAX_SYNC_BATCH, MAX_U32, ProtocolError, SyncEnd, SyncRequest,
    check_scope, require_int,
)


class SyncManager(object):
    """Manage incremental history synchronization streams between peers."""

    def __init__(self, local_peer_id, store, send_body, is_channel_member, events):
        require_int("local_peer_id", local_peer_id, 1, MAX_U32)
        if store.local_peer_id != local_peer_id:
            raise ValueError("Store belongs to a different peer")
        self.local_peer_id = local_peer_id
        self.store = store
        self._send_body = send_body
        self._is_channel_member = is_channel_member
        self.events = events
        self._pending = {}
        self._lock = RLock()

    def _check_access(self, peer_id, scope, target_id, incoming=False):
        require_int("peer_id", peer_id, 1, MAX_U32)
        check_scope(scope, target_id)
        if peer_id == self.local_peer_id:
            raise ProtocolError("cannot synchronize with self")
        if scope == DIRECT:
            expected = peer_id if incoming else self.local_peer_id
            if target_id != expected:
                raise ProtocolError("direct sync target must be the requesting peer")
        elif target_id != 0:
            if not (
                self._is_channel_member(self.local_peer_id, target_id)
                and self._is_channel_member(peer_id, target_id)
            ):
                raise ProtocolError("both peers must belong to the channel")

    def request(self, peer_id, scope, target_id, limit=MAX_SYNC_BATCH):
        """Start one stream, or return False when it is already pending."""
        self._check_access(peer_id, scope, target_id)
        require_int("limit", limit, 1, MAX_SYNC_BATCH)
        key = (peer_id, scope, target_id)
        with self._lock:
            if key in self._pending:
                return False
            pending = (self.store.last_contiguous(peer_id, scope, target_id), limit)
            self._pending[key] = pending
        self._send_request(key, pending)
        return True

    def _send_request(self, key, pending):
        peer_id, scope, target_id = key
        after_seq, limit = pending
        try:
            self._send_body(
                peer_id, encode_body(SyncRequest(scope, target_id, after_seq, limit))
            )
        except Exception:
            with self._lock:
                # A synchronous callback may already have advanced this stream.
                if self._pending.get(key) is pending:
                    del self._pending[key]
            raise

    def handle_request(self, peer_id, request):
        """Replay locally authored messages requested by peer_id and send SyncEnd."""
        if not isinstance(request, SyncRequest):
            raise ProtocolError("expected SyncRequest")
        self._check_access(peer_id, request.scope, request.target_id, incoming=True)
        replay, more = self.store.authored_after(
            request.scope, request.target_id, request.after_seq, request.limit
        )
        for message in replay:
            self._send_body(peer_id, encode_body(message))
        last_seq = replay[-1].sender_seq if replay else request.after_seq
        self._send_body(peer_id, encode_body(
            SyncEnd(request.scope, request.target_id, last_seq, more)
        ))

    def handle_end(self, peer_id, end):
        """Advance or finish a pending sync stream upon receiving SyncEnd."""
        if not isinstance(end, SyncEnd):
            raise ProtocolError("expected SyncEnd")
        self._check_access(peer_id, end.scope, end.target_id)
        key = (peer_id, end.scope, end.target_id)
        next_pending = None
        with self._lock:
            pending = self._pending.get(key)
            if pending is None:
                raise ProtocolError("unsolicited SyncEnd")
            after_seq, limit = pending
            if end.last_seq < after_seq:
                raise ProtocolError("sync cursor moved backwards")
            contiguous = self.store.last_contiguous(peer_id, end.scope, end.target_id)
            del self._pending[key]
            gap = contiguous < end.last_seq or (
                end.has_more and (end.last_seq <= after_seq or contiguous <= after_seq)
            )
            if not gap and end.has_more:
                next_pending = (contiguous, limit)
                self._pending[key] = next_pending
        if next_pending is not None:
            self._send_request(key, next_pending)
        else:
            self.events.publish("sync_gap" if gap else "sync_complete", {
                "peer_id": peer_id,
                "scope": end.scope,
                "target_id": end.target_id,
                "last_seq": end.last_seq,
                "last_contiguous": contiguous,
            })

    def on_connection_closed(self, peer_id):
        """Drop all pending synchronization streams associated with peer_id."""
        require_int("peer_id", peer_id, 1, MAX_U32)
        with self._lock:
            for key in list(self._pending):
                if key[0] == peer_id:
                    del self._pending[key]
