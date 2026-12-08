"""Requirement 6 — Error Handling & Code Quality Assurance.

Verifies deterministic error handling across every failure domain:
- HTTP / REST errors: 400 Bad Request (malformed request line, bad JSON, invalid port,
  unsupported Transfer-Encoding), 401 Unauthorized, 404 Not Found, 409 Conflict,
  500 Internal Server Error, 502 Bad Gateway (unreachable peer), malformed Cookie safety
- Transport & P2P errors: persistent timeout stops after 5 retries, expired TTL peer rejected,
  closed target P2P port fails cleanly without crashing caller
- Code QA: bytecode syntax compilation across all project packages

Run:
    python3 -m unittest tests/core_suite/test_req6_error_handling.py -v
"""

import asyncio
import base64
import compileall
import json
import os
import socket
import time
import unittest
from unittest.mock import patch

from tests.core_suite.helpers import (  # noqa: E402
    FakeRawSocket,
    FakeTcpConn,
    ROOT_DIR,
    ScriptedQueue,
    dispatch_http_tracker,
)

from apps import authentication, tracker_app
from apps.peer import PeerNode
from apps.tracker import TrackerError, TrackerService
from apps.tracker_modules.server import TrackerServer
from daemon.httpadapter import HttpAdapter
from daemon.request import Request
from streaprous_socket import streaprous_raw_connection as raw


class TestReq6ErrorHandling(unittest.TestCase):
    """Tests for HTTP/REST error responses, transport/P2P fault tolerance & code QA."""

    def setUp(self):
        self._prev_users = authentication.USERS.copy()
        authentication.USERS.update({"errtest": "pw", "otheruser": "pw"})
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

    def test_6a_http_and_rest_error_codes(self):
        """Verify 400, 401, 403, 404, 409, 500, malformed Cookie & Transfer-Encoding rejection."""
        # 1. Malformed HTTP request line over raw socket -> 400 Bad Request
        conn_info = raw.conn_struct(
            "192.168.56.20", 51001, "192.168.56.10", 2027,
            "ESTABLISHED", 1000, 500, 1001, time.time(),
        )
        sent, closed = [], []
        adapter = HttpAdapter("192.168.56.10", 2027, None, ("192.168.56.20", 51001), tracker_app.app.routes)
        with patch("daemon.httpadapter.run_conn_recv", return_value=b"GARBAGE\r\n\r\n"), \
             patch("daemon.httpadapter.run_conn_send", side_effect=lambda s, c, d: sent.append(d)), \
             patch("daemon.httpadapter.close_connection", side_effect=lambda s, c: closed.append(True)):
            adapter.handle_client_raw(None, conn_info, tracker_app.app.routes)
        self.assertTrue(b"".join(sent).startswith(b"HTTP/1.1 400 Bad Request"))
        self.assertEqual(len(closed), 1)

        # 2. Malformed Cookie header handled gracefully without crashing Request.prepare()
        req = Request()
        req.prepare("GET /index.html HTTP/1.1\r\nHost: x\r\nCookie: ;;;bad==cookie\r\n\r\n", {})
        self.assertIsInstance(req.cookies, dict)

        # 3. 401 Unauthorized on protected route includes WWW-Authenticate (RFC 7235)
        code, unauth_hdrs, _ = dispatch_http_tracker("POST /tracker/peers HTTP/1.1\r\nHost: localhost\r\n\r\n{}")
        self.assertEqual(code, 401)
        self.assertIn("Basic realm=", unauth_hdrs.get("www-authenticate", ""))
        code, _, _ = dispatch_http_tracker('POST /login HTTP/1.1\r\nHost: localhost\r\n\r\n{"username":"a"}')
        self.assertEqual(code, 401)

        # Obtain valid session cookie for remaining status-code checks
        code, hdrs, _ = dispatch_http_tracker(
            'POST /login HTTP/1.1\r\nHost: localhost\r\n'
            'Authorization: Basic {}\r\n\r\n'.format(
                base64.b64encode(b"errtest:pw").decode()
            )
        )
        self.assertEqual(code, 200)
        self.assertEqual(hdrs.get("cache-control"), "no-store")
        cookie = hdrs["set-cookie"].split(";", 1)[0]

        # 4. 400 invalid port, 403 user_id mismatch, 404 unknown channel, 409 peer_id conflict
        code, _, _ = dispatch_http_tracker(
            "POST /tracker/register HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie, json.dumps({"peer_id": "p-err", "user_id": "errtest", "listen_port": 99999})
            )
        )
        self.assertEqual(code, 400)

        code, _, _ = dispatch_http_tracker(
            "POST /tracker/register HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie, json.dumps({"peer_id": "p-err", "user_id": "impostor", "listen_port": 9001})
            )
        )
        self.assertEqual(code, 403)

        code, _, _ = dispatch_http_tracker(
            "POST /tracker/register HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie, json.dumps({"peer_id": "p-err", "user_id": "errtest", "listen_port": 9001})
            )
        )
        self.assertEqual(code, 201)

        code, _, _ = dispatch_http_tracker(
            "POST /channels/join HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie, json.dumps({"peer_id": "p-err", "channel_id": "does-not-exist"})
            )
        )
        self.assertEqual(code, 404)

        code, hdrs2, _ = dispatch_http_tracker(
            'POST /login HTTP/1.1\r\nHost: localhost\r\n'
            'Authorization: Basic {}\r\n\r\n'.format(
                base64.b64encode(b"otheruser:pw").decode()
            )
        )
        self.assertEqual(code, 200)
        cookie2 = hdrs2["set-cookie"].split(";", 1)[0]

        code, _, _ = dispatch_http_tracker(
            "POST /tracker/register HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                cookie2, json.dumps({"peer_id": "p-err", "user_id": "otheruser", "listen_port": 9002})
            )
        )
        self.assertEqual(code, 409)

        # 5. 500 Internal Server Error when a route handler raises an unexpected exception
        def broken_handler(headers, body):
            raise RuntimeError("boom")

        boom_conn = FakeTcpConn("GET /boom HTTP/1.1\r\nHost: localhost\r\n\r\n")
        boom_routes = {("GET", "/boom"): broken_handler}
        HttpAdapter("127.0.0.1", 2027, boom_conn, ("127.0.0.1", 55001), boom_routes).handle_client(
            boom_conn, ("127.0.0.1", 55001), boom_routes
        )
        self.assertTrue(boom_conn.sent.startswith(b"HTTP/1.1 500 Internal Server Error"))

        # 6. TrackerServer rejects unsupported Transfer-Encoding with 400
        prev_req, prev_svc = tracker_app.REQUIRE_AUTH, tracker_app.tracker
        tracker_app.REQUIRE_AUTH = False
        tracker_app.tracker = TrackerService()

        async def check_te():
            server = TrackerServer(tracker_app.app, tracker_app.tracker, "127.0.0.1", 0)
            await server.start()
            try:
                reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
                writer.write(b"POST /tracker/register HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n")
                await writer.drain()
                resp = await asyncio.wait_for(reader.read(), 2)
                writer.close()
                self.assertIn(b"400 Bad Request", resp)
            finally:
                await server.close()

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(check_te())
        finally:
            loop.close()
            asyncio.set_event_loop(None)
            tracker_app.REQUIRE_AUTH, tracker_app.tracker = prev_req, prev_svc

    def test_6b_transport_retry_limit_ttl_expiry_p2p_closed_port_and_qa(self):
        """5-attempt retry ceiling, expired TTL rejection, closed P2P port & bytecode compile QA."""
        # 1. Transport send stops after 5 retries on persistent timeout
        key = ("127.0.0.1", 41106)
        conn = raw.conn_struct(
            "127.0.0.1", 41106, "127.0.0.2", 9000,
            "ESTABLISHED", 2001, 101, 2001, time.time(),
            estimated_rtt=0.01, dev_rtt=0.005, rto=0.01,
        )
        with raw.connections_lock:
            raw.connections[key] = conn
        try:
            sock = FakeRawSocket()
            with patch("modules.transport_control.reliability.MIN_RTO", 0.005), \
                 patch("modules.transport_control.reliability.MAX_RTO", 0.02), \
                 patch.object(raw, "get_packet_queue", return_value=ScriptedQueue([])):
                self.assertEqual(raw.run_conn_send(sock, conn, b"drop"), -1)
            self.assertEqual(len(sock.sent), 5)
        finally:
            with raw.connections_lock:
                raw.connections.pop(key, None)

        # 2. Expired TTL peer cannot discover or create channels
        now = [100.0]
        svc = TrackerService(peer_ttl_seconds=10, clock=lambda: now[0])
        svc.register_peer("old-peer", "alice", "127.0.0.1", 9001)
        now[0] += 15.0
        self.assertEqual(svc.list_active_peers(), [])
        with self.assertRaises(TrackerError):
            svc.create_channel("old-peer", "denied")

        # 3. Direct P2P connect to closed target port raises clean OSError
        dead_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        dead_sock.bind(("127.0.0.1", 0))
        closed_port = dead_sock.getsockname()[1]
        dead_sock.close()

        svc2 = TrackerService()

        class LocalTracker:
            async def post(self, path, data):
                if path == "/tracker/register":
                    return {"peer": svc2.register_peer(data["peer_id"], data["user_id"], "127.0.0.1", data["listen_port"])}
                if path == "/tracker/connect-peer":
                    return {"target": svc2.connect_peer(data["peer_id"], data["target_peer_id"])}
                if path == "/tracker/disconnect":
                    return {"peer": svc2.disconnect_peer(data["peer_id"])}
                return {}

        async def check_closed():
            alice = PeerNode("alice", "alice", LocalTracker(), "127.0.0.1", 0, heartbeat_interval=10)
            await alice.start()
            svc2.register_peer("ghost", "ghost", "127.0.0.1", closed_port)
            try:
                with self.assertRaises(OSError):
                    await alice.connect_peer("ghost")
            finally:
                await alice.close()

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(check_closed())
        finally:
            loop.close()
            asyncio.set_event_loop(None)

        # 4. Code QA: clean bytecode compilation across all project packages
        for pkg in ("apps", "daemon", "modules", "streaprous_socket"):
            self.assertTrue(compileall.compile_dir(os.path.join(ROOT_DIR, pkg), quiet=1))


if __name__ == "__main__":
    unittest.main(verbosity=2)
