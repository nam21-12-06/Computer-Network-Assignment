"""Requirement 4 — Protocol design & unified Tracker + Peer REST APIs (+ Channels & Offline Sync).

Verifies:
  1. Tracker API: /login (HTTP Basic Auth), /logout, /tracker/register,
     /tracker/heartbeat, /tracker/peers, /tracker/connect-peer, /tracker/disconnect,
     /channels/create, /channels/join, /channels/list, /channels/members
  2. Peer Local UI API: /chat, /api/login, /api/peers, /api/peers/connect,
     /api/messages/send (direct & broadcast/group), /api/events
  3. Direct P2P messaging, channel multicast, and offline history synchronization.

Run:
    python3 -m unittest tests/core_suite/test_req4_protocol_apis.py -v
"""

import asyncio
import base64
import json
import unittest
from unittest.mock import patch

from tests.core_suite.helpers import dispatch_http_tracker, http_request  # noqa: E402

from apps import authentication, tracker_app
from apps.peer_modules.client import TrackerClient, TrackerClientError
from apps.peer_modules.messaging_bridge import HybridPeerApp
from apps.peer_modules.web_ui import PeerWebUIServer
from apps.tracker import TrackerService
from apps.tracker_modules.server import TrackerServer


class TestReq4ProtocolApis(unittest.TestCase):
    """Tests covering unified Tracker REST APIs, Peer Local UI APIs, and Hybrid P2P workflows."""

    def setUp(self):
        self._prev_users = authentication.USERS.copy()
        authentication.USERS.update({"alice": "123", "bob": "123"})
        self._prev_req = tracker_app.REQUIRE_AUTH
        self._prev_svc = tracker_app.tracker
        tracker_app.REQUIRE_AUTH = True
        tracker_app.tracker = TrackerService()
        with authentication._lock:
            authentication._sessions.clear()

    def tearDown(self):
        authentication.USERS.clear()
        authentication.USERS.update(self._prev_users)
        tracker_app.REQUIRE_AUTH = self._prev_req
        tracker_app.tracker = self._prev_svc

    def test_quoted_cookie_is_used_for_authentication_and_logout(self):
        """Use a quoted session cookie for tracker requests and logout."""
        code, headers, _ = dispatch_http_tracker(
            'POST /login HTTP/1.1\r\nHost: localhost\r\n'
            'Authorization: Basic dXNlcjE6cGFzc3dvcmQ=\r\n\r\n'
        )
        self.assertEqual(code, 200)
        token = headers["set-cookie"].split(";", 1)[0].split("=", 1)[1]
        cookie = 'other=value; session_id="{}"'.format(token)
        request = (
            "POST /tracker/peers HTTP/1.1\r\nCookie: {}\r\n\r\n{{}}".format(
                cookie
            )
        )
        self.assertEqual(dispatch_http_tracker(request)[0], 200)
        logout = "POST /logout HTTP/1.1\r\nCookie: {}\r\n\r\n".format(cookie)
        self.assertEqual(dispatch_http_tracker(logout)[0], 200)
        self.assertEqual(dispatch_http_tracker(request)[0], 401)

    def test_session_expiry_is_enforced_by_tracker(self):
        """Accept a valid session before expiry and reject it at expiry."""
        login = (
            "POST /login HTTP/1.1\r\n"
            "Authorization: Basic YWxpY2U6MTIz\r\n\r\n"
        )
        with patch.object(
            authentication.time, "monotonic", return_value=100.0
        ):
            status, headers, _ = dispatch_http_tracker(login)
        self.assertEqual(status, 200)
        cookie = headers["set-cookie"].split(";", 1)[0]
        request = (
            "POST /tracker/peers HTTP/1.1\r\nCookie: {}\r\n\r\n{{}}".format(
                cookie
            )
        )
        with patch.object(
            authentication.time, "monotonic", return_value=3699.0
        ):
            self.assertEqual(dispatch_http_tracker(request)[0], 200)
        with patch.object(
            authentication.time, "monotonic", return_value=3700.0
        ):
            status, headers, _ = dispatch_http_tracker(request)
        self.assertEqual(status, 401)
        self.assertIn("Basic", headers.get("www-authenticate", ""))

    def test_switch_account_requires_logout_with_existing_cookie(self):
        """Record the current behavior when a different account logs in."""
        def login(username, cookie=""):
            credentials = base64.b64encode(
                (username + ":123").encode()
            ).decode()
            return dispatch_http_tracker(
                ("POST /login HTTP/1.1\r\nAuthorization: Basic {}\r\n"
                 "Cookie: {}\r\n\r\n").format(credentials, cookie)
            )

        status, headers, _ = login("alice")
        self.assertEqual(status, 200)
        alice_cookie = headers["set-cookie"].split(";", 1)[0]
        status, headers, body = login("bob", alice_cookie)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["username"], "alice")
        self.assertNotIn("set-cookie", headers)

        status, _, _ = dispatch_http_tracker(
            "POST /logout HTTP/1.1\r\nCookie: {}\r\n\r\n".format(alice_cookie)
        )
        self.assertEqual(status, 200)
        status, _, _ = dispatch_http_tracker(
            "POST /tracker/peers HTTP/1.1\r\nCookie: {}\r\n\r\n{{}}".format(
                alice_cookie
            )
        )
        self.assertEqual(status, 401)
        status, headers, body = login("bob", alice_cookie)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["username"], "bob")
        self.assertIn("set-cookie", headers)

    def test_peer_ownership_for_tracker_and_channel_routes(self):
        """Reject another user's peer ID without changing their state."""
        def post(path, cookie, body):
            return dispatch_http_tracker(
                ("POST {} HTTP/1.1\r\nHost: localhost\r\n"
                 "Cookie: {}\r\n\r\n{}").format(path, cookie, json.dumps(body))
            )

        cookies = {}
        for name in ("alice", "bob"):
            credentials = base64.b64encode(
                (name + ":123").encode()
            ).decode()
            status, headers, _ = dispatch_http_tracker(
                "POST /login HTTP/1.1\r\nAuthorization: Basic {}\r\n\r\n"
                .format(credentials)
            )
            self.assertEqual(status, 200)
            cookies[name] = headers["set-cookie"].split(";", 1)[0]
            status, _, _ = post("/tracker/register", cookies[name], {
                "peer_id": "peer-" + name,
                "user_id": name,
                "advertised_ip": "127.0.0.1",
                "listen_port": 9100 if name == "alice" else 9101,
            })
            self.assertEqual(status, 201)

        status, _, body = post("/channels/create", cookies["bob"], {
            "peer_id": "peer-bob", "name": "bob-room",
        })
        self.assertEqual(status, 201)
        channel_id = json.loads(body)["channel"]["channel_id"]
        self.assertEqual(
            post("/tracker/heartbeat", "", {"peer_id": "peer-bob"})[0], 401
        )
        self.assertEqual(post("/tracker/heartbeat", cookies["alice"], {
            "peer_id": "peer-alice",
        })[0], 200)
        self.assertEqual(post("/tracker/register", cookies["alice"], {
            "peer_id": "peer-alice-2", "user_id": "alice",
            "advertised_ip": "127.0.0.1", "listen_port": 9102,
        })[0], 201)
        self.assertEqual(post("/tracker/heartbeat", cookies["alice"], {
            "peer_id": "peer-alice-2",
        })[0], 200)
        attacks = [
            ("/tracker/heartbeat", {
                "peer_id": "peer-bob", "listen_port": 9999,
            }),
            ("/tracker/disconnect", {"peer_id": "peer-bob"}),
            ("/tracker/connect-peer", {
                "peer_id": "peer-bob", "target_peer_id": "peer-alice",
            }),
            ("/tracker/peers", {"peer_id": "peer-bob"}),
            ("/channels/create", {"peer_id": "peer-bob", "name": "forged"}),
            ("/channels/join", {
                "peer_id": "peer-bob", "channel_id": channel_id,
            }),
            ("/channels/leave", {
                "peer_id": "peer-bob", "channel_id": channel_id,
            }),
            ("/channels/mine", {"peer_id": "peer-bob"}),
            ("/channels/list", {"peer_id": "peer-bob"}),
        ]
        for path, payload in attacks:
            with self.subTest(path=path):
                self.assertEqual(post(path, cookies["alice"], payload)[0], 403)
        status, _, body = post(
            "/tracker/heartbeat", cookies["bob"], {"peer_id": "peer-bob"}
        )
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["peer"]["listen_port"], 9101)
        self.assertEqual(
            post("/channels/mine", cookies["bob"], {"peer_id": "peer-bob"})[0],
            200,
        )
        self.assertEqual(post("/channels/leave", cookies["bob"], {
            "peer_id": "peer-bob", "channel_id": channel_id,
        })[0], 200)

    def test_4a_tracker_rest_api_and_channel_lifecycle(self):
        """Verify Tracker REST endpoints through HttpAdapter: auth, peer lifecycle & channels."""
        code, _, _ = dispatch_http_tracker(
            'POST /login HTTP/1.1\r\nHost: localhost\r\n\r\n'
            '{"username":"bob","password":"123"}'
        )
        self.assertEqual(code, 401)
        code, _, _ = dispatch_http_tracker(
            'POST /login HTTP/1.1\r\nHost: localhost\r\n'
            'Authorization: Basic {}\r\n\r\n'.format(
                base64.b64encode(b"bob:wrong").decode()
            )
        )
        self.assertEqual(code, 401)
        # 1. POST /login via HTTP Basic Auth -> 200 + Set-Cookie
        basic = base64.b64encode(b"user1:password").decode("ascii")
        code, hdrs, _ = dispatch_http_tracker(
            "POST /login HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {}\r\n\r\n".format(basic)
        )
        self.assertEqual(code, 200)
        self.assertIn("session_id=", hdrs.get("set-cookie", ""))
        cookie_a = hdrs["set-cookie"].split(";", 1)[0]

        # 2. Another user logs in via Basic Auth.
        code, hdrs_b, _ = dispatch_http_tracker(
            'POST /login HTTP/1.1\r\nHost: localhost\r\n'
            'Authorization: Basic {}\r\n\r\n'.format(
                base64.b64encode(b"bob:123").decode()
            )
        )
        self.assertEqual(code, 200)
        self.assertIn("session_id=", hdrs_b.get("set-cookie", ""))
        cookie_b = hdrs_b["set-cookie"].split(";", 1)[0]

        # 3. POST /tracker/register (both peers) -> 201 Created
        code, _, body = dispatch_http_tracker(
            "POST /tracker/register HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie_a,
                json.dumps({"peer_id": "peer-a", "user_id": "user1", "listen_port": 9001, "advertised_ip": "127.0.0.1"}),
            )
        )
        self.assertEqual(code, 201)
        self.assertEqual(json.loads(body)["peer"]["listen_port"], 9001)

        code, _, _ = dispatch_http_tracker(
            "POST /tracker/register HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie_b,
                json.dumps({"peer_id": "peer-b", "user_id": "bob", "listen_port": 9002, "advertised_ip": "127.0.0.1"}),
            )
        )
        self.assertEqual(code, 201)

        # 4. POST /tracker/heartbeat & POST /tracker/peers
        code, _, _ = dispatch_http_tracker(
            "POST /tracker/heartbeat HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie_a, json.dumps({"peer_id": "peer-a"})
            )
        )
        self.assertEqual(code, 200)

        code, _, body = dispatch_http_tracker(
            "POST /tracker/peers HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie_a, json.dumps({"peer_id": "peer-a"})
            )
        )
        self.assertEqual(code, 200)
        self.assertEqual([p["peer_id"] for p in json.loads(body)["peers"]], ["peer-b"])

        # 5. POST /tracker/connect-peer (resolve target peer endpoint)
        code, _, body = dispatch_http_tracker(
            "POST /tracker/connect-peer HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie_a, json.dumps({"peer_id": "peer-a", "target_peer_id": "peer-b"})
            )
        )
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body)["target"]["listen_port"], 9002)

        # 6. Channel directory: create (201), join (200), list (200), members (200)
        code, _, body = dispatch_http_tracker(
            "POST /channels/create HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie_a, json.dumps({"peer_id": "peer-a", "name": "dev"})
            )
        )
        self.assertEqual(code, 201)
        channel_id = json.loads(body)["channel"]["channel_id"]

        code, _, _ = dispatch_http_tracker(
            "POST /channels/join HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie_b, json.dumps({"peer_id": "peer-b", "channel_id": channel_id})
            )
        )
        self.assertEqual(code, 200)

        code, _, body = dispatch_http_tracker(
            "POST /channels/members HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie_a, json.dumps({"channel_id": channel_id})
            )
        )
        self.assertEqual(code, 200)
        self.assertEqual(sorted(m["peer_id"] for m in json.loads(body)["members"]), ["peer-a", "peer-b"])

        # 7. Disconnect & logout revoke peer and session
        code, _, _ = dispatch_http_tracker(
            "POST /tracker/disconnect HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie_a, json.dumps({"peer_id": "peer-a"})
            )
        )
        self.assertEqual(code, 200)

        code, _, _ = dispatch_http_tracker(
            "POST /logout HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n".format(cookie_a)
        )
        self.assertEqual(code, 200)

    def test_4b_hybrid_p2p_protocol_channel_and_offline_sync(self):
        """Test Basic Auth and direct P2P messaging."""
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
                await alice.login("alice", "123")
                await bob.login("user1", "password")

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

    def test_4c_hybrid_tracker_and_peer_unified_api_convention(self):
        """Verify unified Tracker (/login, /tracker/*) and Peer UI (/api/*) APIs with trailing-slash normalization."""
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
                # 1. Tracker unified /login & /tracker/* routes (including trailing-slash normalization)
                st, hdrs, _ = await loop.run_in_executor(
                    None, http_request, tracker_url + "/login/", "POST", None,
                    {"Authorization": "Basic " + base64.b64encode(
                        b"alice:123"
                    ).decode()}
                )
                self.assertEqual(st, 200)
                cookie = hdrs["Set-Cookie"].split(";", 1)[0]

                st, _, _ = await loop.run_in_executor(
                    None,
                    http_request,
                    tracker_url + "/tracker/register/",
                    "POST",
                    {"peer_id": "sub-1", "user_id": "alice", "listen_port": 9401},
                    {"Cookie": cookie},
                )
                self.assertEqual(st, 201)

                st, _, list_raw = await loop.run_in_executor(
                    None, http_request, tracker_url + "/tracker/peers", "POST", {}, {"Cookie": cookie}
                )
                self.assertEqual(st, 200)
                self.assertEqual(len(json.loads(list_raw)["peers"]), 1)

                # 2. Peer UI unified /api/* routes
                await bob.login("bob", "123")

                st, _, _ = await loop.run_in_executor(
                    None, http_request, ui_url + "/api/login/", "POST", {"username": "alice", "password": "123"}
                )
                self.assertEqual(st, 200)

                st, _, peer_list = await loop.run_in_executor(
                    None, http_request, ui_url + "/api/peers", "GET"
                )
                self.assertEqual(st, 200)
                self.assertIn("peer-b", [p["peer_id"] for p in json.loads(peer_list)["peers"]])

                st, _, _ = await loop.run_in_executor(
                    None, http_request, ui_url + "/api/peers/connect", "POST", {"target_peer_id": "peer-b"}
                )
                self.assertEqual(st, 200)

                st, _, _ = await loop.run_in_executor(
                    None,
                    http_request,
                    ui_url + "/api/messages/send",
                    "POST",
                    {"scope": "direct", "target_id": "peer-b", "text": "via-unified-direct"},
                )
                self.assertEqual(st, 200)
                await wait_msg(bob, "direct", "peer-a", "via-unified-direct")

                st, _, _ = await loop.run_in_executor(
                    None,
                    http_request,
                    ui_url + "/api/messages/send",
                    "POST",
                    {"scope": "group", "target_id": "broadcast", "text": "via-unified-broadcast"},
                )
                self.assertEqual(st, 200)
                await wait_msg(bob, "group", "broadcast", "via-unified-broadcast")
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
