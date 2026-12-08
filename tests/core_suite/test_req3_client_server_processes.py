"""Requirement 3 — Client-server process programming (Direct & Reverse Proxy).

Verifies:
- Three independent OS Python processes (1 Tracker + 2 Peers) communicating over TCP sockets
  with zero shared Python memory
- Reverse Proxy forwarding (daemon/proxy.py) routing by Host header to a live backend
  while preserving peer advertised_ip, plus 404 fallback on unreachable backend

Run:
    python3 -m unittest tests/core_suite/test_req3_client_server_processes.py -v
"""

import asyncio
import json
import os
import subprocess
import sys
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from tests.core_suite.helpers import FakeTcpConn, ROOT_DIR  # noqa: E402

from apps import tracker_app
from apps.tracker import TrackerService
from apps.tracker_modules.server import TrackerServer
from daemon import proxy as proxy_mod


class TestReq3ClientServerProcesses(unittest.TestCase):
    """Tests for multi-process OS isolation and reverse proxy client-server forwarding."""

    def test_3a_three_independent_os_processes(self):
        """Spawn 3 separate OS Python processes (tracker + receiver + sender) over TCP."""
        env = dict(os.environ, PYTHONPATH=ROOT_DIR, PYTHONUNBUFFERED="1")
        procs = []
        tracker_proc = subprocess.Popen(
            [sys.executable, "start_tracker_app.py", "--server-ip", "127.0.0.1", "--server-port", "0"],
            cwd=ROOT_DIR, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
        )
        procs.append(tracker_proc)
        try:
            ready = tracker_proc.stdout.readline().strip()
            self.assertTrue(ready.startswith("TRACKER_READY"), ready)
            tracker_url = "http://127.0.0.1:" + ready.split()[-1]
            request = Request(
                tracker_url + "/tracker/peers", data=b"{}", method="POST"
            )
            with self.assertRaises(HTTPError) as denied:
                urlopen(request, timeout=5)
            self.assertEqual(denied.exception.code, 401)

            receiver = subprocess.Popen(
                [sys.executable, "tests/peer_worker.py", tracker_url, "receiver"],
                cwd=ROOT_DIR, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
            )
            procs.append(receiver)
            self.assertEqual(receiver.stdout.readline().strip(), "READY")

            sender = subprocess.Popen(
                [sys.executable, "tests/peer_worker.py", tracker_url, "sender"],
                cwd=ROOT_DIR, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
            )
            procs.append(sender)

            s_out, s_err = sender.communicate(timeout=15)
            r_out, r_err = receiver.communicate(timeout=15)
            self.assertEqual(sender.returncode, 0, s_err)
            self.assertEqual(receiver.returncode, 0, r_err)
            self.assertIn("PASS", s_out)
            self.assertIn("PASS", r_out)
        finally:
            for proc in reversed(procs):
                if proc.poll() is None:
                    proc.terminate()
                if not proc.stdout.closed:
                    proc.communicate(timeout=5)
                else:
                    proc.wait(timeout=5)

    def test_3b_reverse_proxy_forwarding_and_advertised_ip(self):
        """Reverse Proxy (daemon/proxy.py) forwards by Host header to Tracker & preserves advertised_ip."""
        prev_req, prev_svc = tracker_app.REQUIRE_AUTH, tracker_app.tracker
        tracker_app.REQUIRE_AUTH = False
        tracker_app.tracker = TrackerService()

        async def scenario():
            server = TrackerServer(tracker_app.app, tracker_app.tracker, "127.0.0.1", 0)
            await server.start()
            try:
                routes = {
                    "app1.local": (["127.0.0.1:{}".format(server.port)], "round-robin"),
                }
                payload = json.dumps({
                    "peer_id": "proxied-peer",
                    "user_id": "alice",
                    "listen_port": 9300,
                    "advertised_ip": "192.168.56.88",
                })
                raw_http = (
                    "POST /tracker/register HTTP/1.1\r\n"
                    "Host: app1.local\r\n"
                    "Content-Type: application/json\r\n"
                    "Content-Length: {}\r\n\r\n{}"
                ).format(len(payload), payload)

                # Run blocking proxy.handle_client in worker thread so asyncio TrackerServer serves it
                client_conn = FakeTcpConn(raw_http)
                loop = asyncio.get_event_loop()
                await loop.run_in_executor(
                    None,
                    proxy_mod.handle_client,
                    "127.0.0.1", 8080, client_conn, ("127.0.0.1", 54321), routes,
                )
                self.assertTrue(client_conn.closed)
                self.assertIn(b"HTTP/1.1 201 Created", client_conn.sent)
                self.assertIn(b"192.168.56.88", client_conn.sent)

                # Round-robin load balancing alternates evenly across multiple backends
                rr_routes = {
                    "app2.local": (["192.168.56.210:9002", "192.168.56.220:9002"], "round-robin")
                }
                rr_targets = [
                    proxy_mod.resolve_routing_policy("app2.local", rr_routes)
                    for _ in range(4)
                ]
                self.assertEqual(
                    rr_targets,
                    [
                        ("192.168.56.210", "9002"),
                        ("192.168.56.220", "9002"),
                        ("192.168.56.210", "9002"),
                        ("192.168.56.220", "9002"),
                    ],
                )

                # Missing Host header returns 404 Not Found without crashing
                no_host_conn = FakeTcpConn("GET / HTTP/1.1\r\n\r\n")
                await loop.run_in_executor(
                    None,
                    proxy_mod.handle_client,
                    "127.0.0.1", 8080, no_host_conn, ("127.0.0.1", 54323), routes,
                )
                self.assertIn(b"HTTP/1.1 404 Not Found", no_host_conn.sent)

                # Unreachable backend through proxy returns 404 Not Found cleanly
                dead_routes = {"dead.local": (["127.0.0.1:1"], "round-robin")}
                dead_conn = FakeTcpConn("GET /tracker/peers HTTP/1.1\r\nHost: dead.local\r\n\r\n")
                await loop.run_in_executor(
                    None,
                    proxy_mod.handle_client,
                    "127.0.0.1", 8080, dead_conn, ("127.0.0.1", 54322), dead_routes,
                )
                self.assertIn(b"HTTP/1.1 404 Not Found", dead_conn.sent)
            finally:
                await server.close()

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(scenario())
        finally:
            loop.close()
            asyncio.set_event_loop(None)
            tracker_app.REQUIRE_AUTH, tracker_app.tracker = prev_req, prev_svc


if __name__ == "__main__":
    unittest.main(verbosity=2)
