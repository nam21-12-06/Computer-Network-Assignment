"""Kiem tra hai peer tao ket noi TCP that tren loopback."""

import asyncio
import unittest

from apps.peer import PeerNode, TrackerClientError
from apps.tracker import TrackerError, TrackerService


class InMemoryTrackerClient:
    """Mo phong HTTP de test vong doi peer tach biet raw HTTP backend."""

    def __init__(self):
        self.service = TrackerService()
        self.heartbeats = 0

    async def post(self, path, data):
        try:
            if path == "/tracker/register":
                return {"peer": self.service.register_peer(data["peer_id"], data["user_id"], "127.0.0.1", data["listen_port"])}
            if path == "/tracker/heartbeat":
                self.heartbeats += 1
                return {"peer": self.service.heartbeat(data["peer_id"])}
            if path == "/tracker/peers":
                return {"peers": self.service.list_active_peers(data["peer_id"])}
            if path == "/tracker/connect-peer":
                return {"target": self.service.connect_peer(data["peer_id"], data["target_peer_id"])}
            if path == "/tracker/disconnect":
                return {"peer": self.service.disconnect_peer(data["peer_id"])}
        except TrackerError as error:
            raise TrackerClientError(str(error), error.status_code) from error
        raise AssertionError(path)


class PeerTests(unittest.TestCase):
    def setUp(self):
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.loop.run_until_complete(self.asyncSetUp())

    def tearDown(self):
        try:
            self.loop.run_until_complete(self.asyncTearDown())
        finally:
            self.loop.close()
            asyncio.set_event_loop(None)

    async def asyncSetUp(self):
        self.tracker = InMemoryTrackerClient()
        self.alice = PeerNode("alice", "alice", self.tracker, "127.0.0.1", 0, 0.05)
        self.bob = PeerNode("bob", "bob", self.tracker, "127.0.0.1", 0, 0.05)
        await self.alice.start()
        await self.bob.start()

    async def asyncTearDown(self):
        await self.alice.close()
        await self.bob.close()

    def test_discovery_connect_exchange_and_cleanup(self):
        self.loop.run_until_complete(self._check_discovery_connect_exchange_and_cleanup())

    async def _check_discovery_connect_exchange_and_cleanup(self):
        peers = await self.alice.discover()
        self.assertEqual([peer["peer_id"] for peer in peers], ["bob"])
        await self.alice.connect_peer("bob")
        await self.alice.send("bob", {"type": "example", "text": "xin chao"})
        peer_id, message = await asyncio.wait_for(self.bob.incoming.get(), 2)
        self.assertEqual((peer_id, message["text"]), ("alice", "xin chao"))
        await self.bob.send("alice", {"type": "reply"})
        peer_id, message = await asyncio.wait_for(self.alice.incoming.get(), 2)
        self.assertEqual((peer_id, message["type"]), ("bob", "reply"))
        await self.alice.disconnect_peer("bob")
        for _ in range(100):
            if "alice" not in self.bob.connections:
                break
            await asyncio.sleep(0.01)
        self.assertNotIn("alice", self.bob.connections)
        await self.alice.close()
        self.assertEqual([peer["peer_id"] for peer in self.tracker.service.list_active_peers()], ["bob"])

    def test_heartbeat_is_sent(self):
        self.loop.run_until_complete(self._check_heartbeat_is_sent())

    async def _check_heartbeat_is_sent(self):
        await asyncio.sleep(0.13)
        self.assertGreaterEqual(self.tracker.heartbeats, 2)

    def test_simultaneous_connect(self):
        self.loop.run_until_complete(self._simultaneous())

    async def _simultaneous(self):
        await asyncio.gather(self.alice.connect_peer("bob"), self.bob.connect_peer("alice"))
        await self.alice.send("bob", {"test": True})
        sender, frame = await asyncio.wait_for(self.bob.incoming.get(), 2)
        self.assertEqual(sender, "alice")
        self.assertTrue(frame["test"])

    def test_wrong_handshake(self):
        self.loop.run_until_complete(self._bad_handshake())

    def test_handshake_timeout(self):
        self.loop.run_until_complete(self._timeout())

    async def _timeout(self):
        writers = []
        def silent(reader, writer):
            writers.append(writer)
        server = await asyncio.start_server(silent, "127.0.0.1", 0)
        self.tracker.service.register_peer("silent", "u", "127.0.0.1", server.sockets[0].getsockname()[1])
        self.alice.connect_timeout = 0.05
        try:
            with self.assertRaises(asyncio.TimeoutError):
                await self.alice.connect_peer("silent")
            self.assertNotIn("silent", self.alice.connections)
        finally:
            for writer in writers:
                writer.close()
            server.close()
            await server.wait_closed()

    async def _bad_handshake(self):
        async def wrong(reader, writer):
            await reader.readline()
            writer.write(b'{"type":"hello","peer_id":"wrong"}\n')
            await writer.drain()
            writer.close()
        server = await asyncio.start_server(wrong, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        self.tracker.service.register_peer("target", "target", "127.0.0.1", port)
        try:
            with self.assertRaises(ValueError):
                await self.alice.connect_peer("target")
            self.assertNotIn("target", self.alice.connections)
        finally:
            server.close()
            await server.wait_closed()

    def test_closed_target_port(self):
        self.loop.run_until_complete(self._closed_target())

    async def _closed_target(self):
        port = self.bob.listen_port
        await self.bob.close()
        self.tracker.service.register_peer("bob", "bob", "127.0.0.1", port)
        with self.assertRaises(OSError):
            await self.alice.connect_peer("bob")
        self.assertNotIn("bob", self.alice.connections)


if __name__ == "__main__":
    unittest.main()
