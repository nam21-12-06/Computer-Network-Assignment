"""Establish and manage direct connections between peers."""

import asyncio
import logging
from modules.p2p.security import SecurityError
from .protocol import MAX_FRAME_BYTES, _close_writer

LOGGER = logging.getLogger(__name__)


class ConnectionMixin:
    """Mixin managing direct P2P TCP handshakes, framing loops, and teardown."""

    async def connect_peer(self, target_peer_id: str) -> None:
        """Establish a direct P2P connection to the target peer."""
        lock = self._connect_locks.setdefault(target_peer_id, asyncio.Lock())
        async with lock:
            if target_peer_id in self.connections:
                return
            self._connecting.add(target_peer_id)
            try:
                await self._dial_peer(target_peer_id)
            except (EOFError, ConnectionError, OSError):
                # Simultaneous dial: the peer with the smaller ID keeps the outbound
                # connection while the other waits for the incoming handshake to finish.
                for _ in range(50):
                    if target_peer_id in self.connections:
                        return
                    if target_peer_id < self.peer_id:
                        await asyncio.sleep(0.01)
                    else:
                        break
                raise
            finally:
                self._connecting.discard(target_peer_id)

    async def _dial_peer(self, target_peer_id):
        """Resolve the endpoint from the tracker and open a direct connection to the target peer."""
        if self.server is None or self._closing:
            raise RuntimeError("peer is not started")
        if target_peer_id in self.connections:
            return
        result = await self.tracker.post("/tracker/connect-peer", {
            "peer_id": self.peer_id, "target_peer_id": target_peer_id,
        })
        target = result["target"]
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(target["ip"], target["listen_port"], limit=MAX_FRAME_BYTES + 1),
            timeout=self.connect_timeout,
        )
        try:
            await self._write_frame(writer, {"type": "hello", "peer_id": self.peer_id})
            reply = await asyncio.wait_for(self._read_frame(reader), timeout=self.connect_timeout)
            if reply.get("type") != "hello" or reply.get("peer_id") != target_peer_id:
                raise ValueError("target peer returned an invalid handshake")
            if self._closing:
                raise ConnectionError("peer is closing")
            if target_peer_id in self.connections:
                await _close_writer(writer)
                return
            self.connections[target_peer_id] = writer
            self._spawn(self._receive_loop(target_peer_id, reader, writer))
        except BaseException:
            await _close_writer(writer)
            raise

    def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._spawn(self._accept_handshake(reader, writer))

    async def _accept_handshake(self, reader, writer) -> None:
        peer_id = None
        try:
            hello = await asyncio.wait_for(self._read_frame(reader), timeout=self.connect_timeout)
            candidate = hello.get("peer_id")
            if (
                hello.get("type") != "hello"
                or not isinstance(candidate, str)
                or not candidate
                or candidate == self.peer_id
            ):
                raise ValueError("invalid handshake")
            peer_id = candidate
            if peer_id in self._connecting and self.peer_id < peer_id:
                raise ConnectionError("keeping outbound connection")
            if self._closing or peer_id in self.connections:
                raise ConnectionError("peer is already connected or closing")
            # Store before awaiting so parallel handshakes cannot overwrite each other.
            self.connections[peer_id] = writer
            await self._write_frame(writer, {"type": "hello", "peer_id": self.peer_id})
            await self._receive_loop(peer_id, reader, writer)
        except SecurityError as error:
            LOGGER.warning("Rejected unauthenticated or forged P2P handshake: %s", error)
        except (EOFError, ValueError, UnicodeError, ConnectionError, OSError, asyncio.TimeoutError):
            LOGGER.info("Incoming peer connection closed or handshake failed")
        finally:
            if self.connections.get(peer_id) is writer:
                del self.connections[peer_id]
            await _close_writer(writer)

    async def _receive_loop(self, peer_id, reader, writer) -> None:
        try:
            while True:
                frame = await self._read_frame(reader)
                await self.incoming.put((peer_id, frame))
        except SecurityError as error:
            LOGGER.warning("Rejected tampered or invalid P2P frame from %s: %s", peer_id, error)
        except (EOFError, ValueError, UnicodeError, ConnectionError, OSError):
            pass
        finally:
            if self.connections.get(peer_id) is writer:
                del self.connections[peer_id]
            await _close_writer(writer)

    async def send(self, target_peer_id: str, frame: dict) -> None:
        """Send an application frame over an established P2P connection."""
        writer = self.connections.get(target_peer_id)
        if writer is None:
            raise ConnectionError("not connected to peer")
        await self._write_frame(writer, frame)

    async def disconnect_peer(self, peer_id: str) -> None:
        """Close and remove the active connection to the given peer."""
        writer = self.connections.pop(peer_id, None)
        if writer is not None:
            await _close_writer(writer)
