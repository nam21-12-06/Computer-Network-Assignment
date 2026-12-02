"""Requirement 4 — Protocol design & all 7 required REST APIs (+ Channels & Offline Sync).

Explicitly verifies every API named in the task requirements:
  1. POST /login          (JSON + HTTP Basic Auth + Set-Cookie + Cache-Control: no-store)
  2. POST /submit-info    (register online peer)
  3. POST /add-list       (single & batch peer registration)
  4. GET  /get-list       (discover online peers)
  5. POST /connect-peer   (real TCP connection to a live peer listener)
  6. POST /send-peer      (real TCP direct message delivery to one peer)
  7. POST /broadcast-peer (real TCP broadcast to multiple peers)
Plus: Channel lifecycle (/channels/*), Hybrid direct P2P messaging, Offline Sync, and /logout.

Run:
    python3 -m unittest tests/core_suite/test_req4_protocol_apis.py -v
"""

import asyncio
import base64
import json
import socket
import threading
import unittest

from tests.core_suite.helpers import dispatch_http_sampleapp, http_request  # noqa: E402

from apps import auth, authentication, channels, p2p, tracker, tracker_app
from apps.peer_modules.client import TrackerClient, TrackerClientError
from apps.peer_modules.messaging_bridge import HybridPeerApp
from apps.peer_modules.web_ui import PeerWebUIServer
from apps.tracker import TrackerService
from apps.tracker_modules.server import TrackerServer


class MiniTcpPeerListener:
    """Tiny real TCP server acting as a target peer for /connect-peer, /send-peer, /broadcast-peer."""

    def __init__(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(5)
        self.sock.settimeout(0.2)
        self.port = self.sock.getsockname()[1]
        self.received = []
        self._cond = threading.Condition()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self):
        while not self._stop.is_set():
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with conn:
                conn.settimeout(1.0)
                chunks = []
                while True:
                    try:
                        data = conn.recv(4096)
                    except OSError:
                        break
                    if not data:
                        break
                    chunks.append(data)
                if chunks:
                    msg = b"".join(chunks).decode("utf-8")
                    with self._cond:
                        self.received.append(msg)
                        self._cond.notify_all()

    def wait_for(self, expected, timeout=2.0):
        with self._cond:
            return self._cond.wait_for(lambda: expected in self.received, timeout=timeout)

    def close(self):
        self._stop.set()
        try:
            self.sock.close()
        except OSError:
            pass
        self._thread.join(timeout=1.0)


class TestReq4ProtocolApis(unittest.TestCase):
    """Tests covering all 7 required REST APIs and full Hybrid P2P protocol workflows."""

    def setUp(self):
        self._prev_req = tracker_app.REQUIRE_AUTH
        self._prev_svc = tracker_app.tracker
        tracker_app.REQUIRE_AUTH = True
        tracker_app.tracker = TrackerService()
        with auth._AUTH_LOCK:
            auth._ACTIVE_SESSIONS.clear()
        with authentication._lock:
            authentication._sessions.clear()
        with tracker._TRACKER_LOCK:
            tracker._PEER_REGISTRY.clear()
        with p2p._P2P_LOCK:
            p2p._CONNECTED_PEERS.clear()
        with channels._CHANNEL_LOCK:
            channels._CHANNELS.clear()
            channels._CHANNELS["general"] = {
                "name": "general", "creator": "system", "members": set()
            }
            channels._CHANNEL_MESSAGES.clear()
            channels._CHANNEL_MESSAGES["general"] = []

    def tearDown(self):
        tracker_app.REQUIRE_AUTH = self._prev_req
        tracker_app.tracker = self._prev_svc

    def test_4a_all_seven_required_apis_and_channels(self):
        """Verify /login, /submit-info, /add-list, /get-list, /connect-peer, /send-peer, /broadcast-peer."""
        peer1 = MiniTcpPeerListener()
        peer2 = MiniTcpPeerListener()
        try:
            # 1. POST /login (HTTP Basic Auth -> 200 + Set-Cookie + Cache-Control: no-store)
            basic = base64.b64encode(b"user1:password").decode("ascii")
            code, hdrs, _ = dispatch_http_sampleapp(
                "POST /login HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {}\r\n\r\n".format(basic)
            )
            self.assertEqual(code, 200)
            self.assertIn("session_id=", hdrs.get("set-cookie", ""))
            self.assertEqual(hdrs.get("cache-control"), "no-store")
            cookie = hdrs["set-cookie"].split(";", 1)[0]

            # 2. POST /submit-info
            code, _, body = dispatch_http_sampleapp(
                "POST /submit-info HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                    cookie, json.dumps({"ip": "127.0.0.1", "port": peer1.port})
                )
            )
            self.assertEqual(code, 200)
            self.assertEqual(json.loads(body)["peer"]["port"], peer1.port)

            # 3. POST /add-list (batch registration)
            code, _, body = dispatch_http_sampleapp(
                "POST /add-list HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                    cookie,
                    json.dumps({"peers": [{"ip": "127.0.0.1", "port": peer2.port, "username": "bob"}]}),
                )
            )
            self.assertEqual(code, 200)
            self.assertEqual(json.loads(body)["count"], 2)

            # 4. GET /get-list
            code, _, body = dispatch_http_sampleapp(
                "GET /get-list HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n".format(cookie)
            )
            self.assertEqual(code, 200)
            ports = sorted(item["port"] for item in json.loads(body)["peers"])
            self.assertEqual(ports, sorted([peer1.port, peer2.port]))

            # 5. POST /connect-peer (real TCP reachability check & peer tracking)
            for p in (peer1.port, peer2.port):
                code, _, _ = dispatch_http_sampleapp(
                    "POST /connect-peer HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                        cookie, json.dumps({"ip": "127.0.0.1", "port": p})
                    )
                )
                self.assertEqual(code, 200)

            # 6. POST /send-peer (real direct TCP delivery to peer1)
            code, _, _ = dispatch_http_sampleapp(
                "POST /send-peer HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                    cookie,
                    json.dumps({"dest_ip": "127.0.0.1", "dest_port": peer1.port, "content": "hello-peer1"}),
                )
            )
            self.assertEqual(code, 200)

            # 7. POST /broadcast-peer (real TCP delivery to both connected peers)
            code, _, body = dispatch_http_sampleapp(
                "POST /broadcast-peer HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                    cookie, json.dumps({"content": "hello-everyone"})
                )
            )
            self.assertEqual(code, 200)
            self.assertEqual(len(json.loads(body)["delivered"]), 2)

            # Confirm actual bytes arrived on both TCP peer listeners
            self.assertTrue(peer1.wait_for("hello-peer1"))
            self.assertTrue(peer1.wait_for("hello-everyone"))
            self.assertTrue(peer2.wait_for("hello-everyone"))

            # Bonus: Channels create (201), send (200), fetch via header (200) & logout (200)
            code, _, _ = dispatch_http_sampleapp(
                "POST /channels/create HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                    cookie, json.dumps({"channel_name": "dev"})
                )
            )
            self.assertEqual(code, 201)
            code, _, _ = dispatch_http_sampleapp(
                "POST /channels/send HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                    cookie, json.dumps({"channel_name": "dev", "content": "immutable-msg"})
                )
            )
            self.assertEqual(code, 200)
            code, _, body = dispatch_http_sampleapp(
                "GET /channels/messages HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\nX-Channel-Name: dev\r\n\r\n".format(
                    cookie
                )
            )
            self.assertEqual(code, 200)
            self.assertEqual(json.loads(body)["messages"][0]["content"], "immutable-msg")
        finally:
            peer1.close()
            peer2.close()

    def test_4b_hybrid_p2p_protocol_channel_and_offline_sync(self):
        """Hybrid protocol workflow: JSON/Basic Auth, direct P2P, channel multicast, offline sync & logout."""
        async def wait_msg(app_inst, scope, target, text):
            deadline = asyncio.get_event_loop().time() + 3.0
            while asyncio.get_event_loop().time() < deadline:
                msgs = app_inst.get_history(scope, target)
                if any(m["text"] == text for m in msgs):
                    return msgs
                await asyncio.sleep(0.03)
            self.fail("Timed out waiting for {!r}".format(text))

        async def scenario():
            server = TrackerServer(tracker_app.app, tracker_app.tracker, "127.0.0.1", 0)
            await server.start()
            url = "http://127.0.0.1:{}".format(server.port)
            alice = HybridPeerApp("peer-a", "alice", url, listen_ip="127.0.0.1", listen_port=0)
            bob = HybridPeerApp("peer-b", "user1", url, listen_ip="127.0.0.1", listen_port=0)
            try:
                await alice.login("alice", "123", mode="json")
                await bob.login("user1", "password", mode="basic")

                await alice.connect_peer("peer-b")
                await alice.send_direct("peer-b", "direct-p2p")
                await wait_msg(bob, "direct", "peer-a", "direct-p2p")

                cid = (await alice.create_channel("lab"))["channel_id"]
                await bob.join_channel(cid)
                await alice.send_group("group-p2p", channel_id=cid)
                await wait_msg(bob, "group", cid, "group-p2p")

                # Offline miss -> reconnect -> automatic SyncManager catch-up
                await bob.disconnect_peer("peer-a")
                await alice.disconnect_peer("peer-b")
                await alice.send_group("offline-msg", channel_id=cid)
                await bob.connect_peer("peer-a", auto_sync=True)
                synced = await wait_msg(bob, "group", cid, "offline-msg")
                self.assertEqual([m["text"] for m in synced], ["group-p2p", "offline-msg"])

                # Logout revokes session cookie
                saved = alice.tracker_client.cookie
                await alice.logout()
                replay = TrackerClient(url)
                replay.cookie = saved
                with self.assertRaises(TrackerClientError) as err:
                    await replay.post("/tracker/peers", {"peer_id": "peer-a"})
                self.assertEqual(err.exception.status, 401)
            finally:
                await alice.stop()
                await bob.stop()
                await server.close()

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(scenario())
        finally:
            loop.close()
            asyncio.set_event_loop(None)

    def test_4c_hybrid_tracker_and_peer_all_seven_canonical_urls(self):
        """Verify all 7 canonical spec URLs (/login/, /submit-info/, /add-list/, /get-list/, /connect-peer/, /send-peer/, /broadcast-peer/) on Hybrid Tracker + Peer."""
        async def wait_msg(app_inst, scope, target, text):
            deadline = asyncio.get_event_loop().time() + 3.0
            while asyncio.get_event_loop().time() < deadline:
                msgs = app_inst.get_history(scope, target)
                if any(m["text"] == text for m in msgs):
                    return msgs
                await asyncio.sleep(0.03)
            self.fail("Timed out waiting for {!r}".format(text))

        async def scenario():
            server = TrackerServer(tracker_app.app, tracker_app.tracker, "127.0.0.1", 0)
            await server.start()
            tracker_url = "http://127.0.0.1:{}".format(server.port)
            alice = HybridPeerApp("peer-a", "alice", tracker_url, listen_ip="127.0.0.1", listen_port=0)
            bob = HybridPeerApp("peer-b", "bob", tracker_url, listen_ip="127.0.0.1", listen_port=0)
            alice_ui = PeerWebUIServer(alice, host="127.0.0.1", port=0)
            await alice_ui.start()
            ui_url = "http://127.0.0.1:{}".format(alice_ui.port)
            loop = asyncio.get_event_loop()
            try:
                # 1. Tracker /login/, /submit-info/, /add-list/, /get-list/
                st, hdrs, _ = await loop.run_in_executor(
                    None, http_request, tracker_url + "/login/", "POST", {"username": "alice", "password": "123"}
                )
                self.assertEqual(st, 200)
                cookie = hdrs["Set-Cookie"].split(";", 1)[0]

                st, _, _ = await loop.run_in_executor(
                    None,
                    http_request,
                    tracker_url + "/submit-info/",
                    "POST",
                    {"peer_id": "sub-1", "user_id": "alice", "port": 9401},
                    {"Cookie": cookie},
                )
                self.assertEqual(st, 201)

                st, _, add_raw = await loop.run_in_executor(
                    None,
                    http_request,
                    tracker_url + "/add-list/",
                    "POST",
                    {"peers": [{"peer_id": "sub-2", "user_id": "alice", "port": 9402}]},
                    {"Cookie": cookie},
                )
                self.assertEqual(st, 200)
                self.assertEqual(json.loads(add_raw)["count"], 2)

                st, _, list_raw = await loop.run_in_executor(
                    None, http_request, tracker_url + "/get-list/", "GET", None, {"Cookie": cookie}
                )
                self.assertEqual(st, 200)
                self.assertEqual(len(json.loads(list_raw)["peers"]), 2)

                # 2. Peer /login/, /get-list/, /connect-peer/, /send-peer/, /broadcast-peer/
                await bob.login("bob", "123", mode="json")

                st, _, _ = await loop.run_in_executor(
                    None, http_request, ui_url + "/login/", "POST", {"username": "alice", "password": "123"}
                )
                self.assertEqual(st, 200)

                st, _, peer_list = await loop.run_in_executor(
                    None, http_request, ui_url + "/get-list/", "GET"
                )
                self.assertEqual(st, 200)
                self.assertIn("peer-b", [p["peer_id"] for p in json.loads(peer_list)["peers"]])

                st, _, _ = await loop.run_in_executor(
                    None, http_request, ui_url + "/connect-peer/", "POST", {"target_peer_id": "peer-b"}
                )
                self.assertEqual(st, 200)

                st, _, _ = await loop.run_in_executor(
                    None,
                    http_request,
                    ui_url + "/send-peer/",
                    "POST",
                    {"target_peer_id": "peer-b", "content": "via-canonical-send-peer"},
                )
                self.assertEqual(st, 200)
                await wait_msg(bob, "direct", "peer-a", "via-canonical-send-peer")

                st, _, _ = await loop.run_in_executor(
                    None,
                    http_request,
                    ui_url + "/broadcast-peer/",
                    "POST",
                    {"content": "via-canonical-broadcast"},
                )
                self.assertEqual(st, 200)
                await wait_msg(bob, "group", "broadcast", "via-canonical-broadcast")
            finally:
                await alice_ui.close()
                await alice.stop()
                await bob.stop()
                await server.close()

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(scenario())
        finally:
            loop.close()
            asyncio.set_event_loop(None)


if __name__ == "__main__":
    unittest.main(verbosity=2)
