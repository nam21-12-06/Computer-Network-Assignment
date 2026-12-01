"""End-to-end integration tests for Hybrid Mode (Auth + Tracker + PeerNode + Messaging + Web UI)."""

import asyncio
import json
import unittest
from urllib.request import Request, urlopen

from apps import auth, authentication, tracker_app
from apps.peer_modules.client import TrackerClient, TrackerClientError
from apps.peer_modules.messaging_bridge import HybridPeerApp
from apps.peer_modules.web_ui import PeerWebUIServer
from apps.tracker import TrackerService
from apps.tracker_modules.server import TrackerServer


def _http_get(url: str, headers=None):
    req = Request(url, headers=headers or {}, method="GET")
    with urlopen(req, timeout=5) as resp:
        return resp.status, resp.read().decode("utf-8")


class HybridP2PIntegrationTests(unittest.TestCase):
    def setUp(self):
        self._prev_require_auth = tracker_app.REQUIRE_AUTH
        self._prev_tracker = tracker_app.tracker
        tracker_app.tracker = TrackerService()
        tracker_app.REQUIRE_AUTH = True
        with auth._AUTH_LOCK:
            auth._ACTIVE_SESSIONS.clear()
        with authentication._lock:
            authentication._sessions.clear()

    def tearDown(self):
        tracker_app.REQUIRE_AUTH = self._prev_require_auth
        tracker_app.tracker = self._prev_tracker

    def test_full_hybrid_auth_p2p_messaging_sync_and_ui(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(self._run_scenario())
        finally:
            loop.close()
            asyncio.set_event_loop(None)

    async def _wait_for_message(self, app: HybridPeerApp, scope: str, target: str, text: str, timeout: float = 3.0):
        deadline = asyncio.get_event_loop().time() + timeout
        while asyncio.get_event_loop().time() < deadline:
            msgs = app.get_history(scope, target)
            if any(m["text"] == text for m in msgs):
                return msgs
            await asyncio.sleep(0.05)
        self.fail("Timed out waiting for message {!r} in {}:{}".format(text, scope, target))

    async def _run_scenario(self):
        server = TrackerServer(tracker_app.app, tracker_app.tracker, "127.0.0.1", 0)
        await server.start()
        tracker_url = "http://127.0.0.1:{}".format(server.port)

        alice = HybridPeerApp(
            "peer-a", "alice", tracker_url, listen_ip="127.0.0.1", listen_port=0
        )
        bob = HybridPeerApp(
            "peer-b", "user1", tracker_url, listen_ip="127.0.0.1", listen_port=0
        )
        alice_ui = PeerWebUIServer(alice, host="127.0.0.1", port=0)

        try:
            # 1. Unauthenticated request to Tracker must be rejected with 401
            unauth_client = TrackerClient(tracker_url)
            with self.assertRaises(TrackerClientError) as ctx:
                await unauth_client.post(
                    "/tracker/register",
                    {"peer_id": "intruder", "user_id": "eve", "listen_port": 9999},
                )
            self.assertEqual(ctx.exception.status, 401)

            # 2. Alice logs in with JSON, Bob logs in with HTTP Basic Auth (user1/password)
            alice_login = await alice.login("alice", "123", mode="json")
            self.assertEqual(alice_login["username"], "alice")
            bob_login = await bob.login("user1", "password", mode="basic")
            self.assertEqual(bob_login["username"], "user1")

            # 3. Discovery and direct TCP P2P connection
            alice_peers = await alice.refresh_peers()
            self.assertEqual([p["peer_id"] for p in alice_peers], ["peer-b"])
            await alice.connect_peer("peer-b")

            # 4. Direct P2P messaging (does NOT route through Tracker)
            direct_rep = await alice.send_direct("peer-b", "Hello Bob direct!")
            self.assertEqual(direct_rep["dispatched_peers"], ["peer-b"])
            bob_direct = await self._wait_for_message(bob, "direct", "peer-a", "Hello Bob direct!")
            self.assertEqual(bob_direct[-1]["sender_peer_id"], "peer-a")

            # 5. Channel creation, joining, and direct P2P channel messaging
            channel = await alice.create_channel("dev")
            cid = channel["channel_id"]
            await bob.join_channel(cid)
            ch_rep = await alice.send_group("Hello #dev channel!", channel_id=cid)
            self.assertEqual(ch_rep["dispatched_peers"], ["peer-b"])
            bob_ch_msgs = await self._wait_for_message(bob, "group", cid, "Hello #dev channel!")
            self.assertEqual(bob_ch_msgs[-1]["text"], "Hello #dev channel!")

            # 6. Global P2P broadcast (channel_id = 0)
            bc_rep = await bob.send_group("Global broadcast!", channel_id="broadcast")
            self.assertEqual(bc_rep["dispatched_peers"], ["peer-a"])
            await self._wait_for_message(alice, "group", "broadcast", "Global broadcast!")

            # 7. Offline miss + reconnect + automatic SyncManager replay
            await bob.disconnect_peer("peer-a")
            await alice.disconnect_peer("peer-b")
            await alice.send_group("Missed while Bob offline", channel_id=cid)
            await bob.connect_peer("peer-a", auto_sync=True)
            bob_synced = await self._wait_for_message(
                bob, "group", cid, "Missed while Bob offline"
            )
            self.assertEqual(
                [m["text"] for m in bob_synced],
                ["Hello #dev channel!", "Missed while Bob offline"],
            )

            # 8. EventBus notification events are available on Bob
            events, cursor, expired = bob.poll_events(after_id=0)
            self.assertFalse(expired)
            self.assertGreater(cursor, 0)
            received_texts = [
                e["payload"]["text"] for e in events if e["name"] == "message_received"
            ]
            self.assertIn("Hello Bob direct!", received_texts)
            self.assertIn("Missed while Bob offline", received_texts)

            # 9. Local Peer Web UI HTTP endpoints
            await alice_ui.start()
            ui_base = "http://127.0.0.1:{}".format(alice_ui.port)
            loop = asyncio.get_event_loop()

            status, html = await loop.run_in_executor(None, _http_get, ui_base + "/chat")
            self.assertEqual(status, 200)
            self.assertIn("StreapRous Hybrid Chat", html)

            status, raw_state = await loop.run_in_executor(None, _http_get, ui_base + "/api/state")
            self.assertEqual(status, 200)
            st = json.loads(raw_state)
            self.assertEqual(st["mode"], "hybrid_p2p")
            self.assertEqual(st["peer_id"], "peer-a")
            self.assertTrue(st["logged_in"])

            status, raw_msgs = await loop.run_in_executor(
                None,
                _http_get,
                ui_base + "/api/messages",
                {"X-Scope": "group", "X-Target-Id": cid},
            )
            self.assertEqual(status, 200)
            msgs_data = json.loads(raw_msgs)
            self.assertEqual(msgs_data["count"], 2)

            # 10. Logout revokes cookie on Tracker
            saved_cookie = alice.tracker_client.cookie
            await alice.logout()
            revoked_client = TrackerClient(tracker_url)
            revoked_client.cookie = saved_cookie
            with self.assertRaises(TrackerClientError) as ctx2:
                await revoked_client.post("/tracker/peers", {"peer_id": "peer-a"})
            self.assertEqual(ctx2.exception.status, 401)
        finally:
            await alice_ui.close()
            await alice.stop()
            await bob.stop()
            await server.close()


if __name__ == "__main__":
    unittest.main()
