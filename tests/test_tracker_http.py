"""Kiem tra listener that cung route/service voi entry point."""
import asyncio
import json
import unittest
from apps import tracker_app
from apps.peer import PeerNode, TrackerClient
from apps.tracker import TrackerService
from apps.tracker_modules.server import TrackerServer


class TrackerHttpIntegrationTests(unittest.TestCase):
    def test_two_peers_register_discover_connect_and_disconnect(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(self.check_http())
        finally:
            loop.close()
            asyncio.set_event_loop(None)

    async def check_http(self):
        tracker_app.tracker = TrackerService()
        server = TrackerServer(tracker_app.app, tracker_app.tracker, "127.0.0.1", 0)
        await server.start()
        client = TrackerClient("http://127.0.0.1:{}".format(server.port))
        alice = PeerNode("alice", "alice", client, "127.0.0.1", 0)
        bob = PeerNode("bob", "bob", client, "127.0.0.1", 0)
        try:
            # Header va body gui tung phan: server phai ghep theo Content-Length.
            reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
            payload = json.dumps({"peer_id": "proxy-peer", "username": "proxy-user", "port": 9100, "advertised_ip": "192.168.56.50"}).encode()
            writer.write(b"POST /tracker/register HTTP/1.1\r\nHost: proxy\r\nContent-Length: " + str(len(payload)).encode() + b"\r\n\r\n" + payload[:8])
            await writer.drain()
            await asyncio.sleep(0.01)
            writer.write(payload[8:])
            await writer.drain()
            response = await asyncio.wait_for(reader.read(), 2)
            self.assertIn(b"201 Created", response)
            self.assertIn(b"192.168.56.50", response)
            writer.close()
            tracker_app.tracker.disconnect_peer("proxy-peer")
            await alice.start()
            await bob.start()
            self.assertEqual([p["peer_id"] for p in await alice.discover()], ["bob"])
            await alice.connect_peer("bob")
            await alice.send("bob", {"type": "example", "value": 42})
            sender, frame = await asyncio.wait_for(bob.incoming.get(), 2)
            self.assertEqual((sender, frame["value"]), ("alice", 42))
            await alice.close()
            self.assertEqual(await bob.discover(), [])
        finally:
            await alice.close()
            await bob.close()
            await server.close()
