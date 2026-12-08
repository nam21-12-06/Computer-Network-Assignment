"""Requirement 2 — Non-blocking multi-daemon communication & Python stdlib backend.

Verifies:
- Coroutine-based (asyncio) peer daemon communication and async HTTP route (PUT /hello)
- Non-blocking TrackerClient offloaded to executor without stalling P2P event loop
- Client-side JS UI (chat.html) asynchronous cursor polling via PeerWebUIServer (/api/events)
- Pure Python standard library backend (strictly no Flask/Django/FastAPI/aiohttp/Tornado)

Run:
    python3 -m unittest tests/core_suite/test_req2_nonblocking_async.py -v
"""

import ast
import asyncio
import json
import os
import unittest

from tests.core_suite.helpers import (  # noqa: E402
    ROOT_DIR,
    dispatch_http_tracker,
    http_request,
)

from apps import authentication, tracker_app
from apps.peer_modules.messaging_bridge import HybridPeerApp
from apps.peer_modules.web_ui import PeerWebUIServer
from apps.tracker import TrackerService
from apps.tracker_modules.server import TrackerServer


FORBIDDEN_WEB_FRAMEWORKS = {
    "flask", "django", "fastapi", "starlette", "aiohttp", "tornado", "bottle", "quart"
}


class TestReq2NonBlockingAsync(unittest.TestCase):
    """Tests for non-blocking asyncio daemons, client UI polling & stdlib-only backend."""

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

    def test_2a_nonblocking_coroutine_daemons_and_async_route(self):
        """Async HTTP route (PUT /async-ping) & non-blocking asyncio PeerWebUIServer event polling."""
        # 1. Coroutine route handler (async def) executes cleanly through HttpAdapter
        async def async_ping(headers, body):
            await asyncio.sleep(0)
            return {"status": "ok", "mode": "coroutine"}, 200

        code, _, body = dispatch_http_tracker(
            "PUT /async-ping HTTP/1.1\r\nHost: localhost\r\n\r\n",
            routes={("PUT", "/async-ping"): async_ping},
        )
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body)["mode"], "coroutine")

        # 2. Non-blocking multi-daemon communication + async browser UI cursor polling
        async def scenario():
            server = TrackerServer(tracker_app.app, tracker_app.tracker, "127.0.0.1", 0)
            await server.start()
            url = "http://127.0.0.1:{}".format(server.port)
            alice = HybridPeerApp("peer-a", "alice", url, listen_ip="127.0.0.1", listen_port=0)
            bob = HybridPeerApp("peer-b", "bob", url, listen_ip="127.0.0.1", listen_port=0)
            ui = PeerWebUIServer(alice, host="127.0.0.1", port=0)
            await ui.start()
            ui_base = "http://127.0.0.1:{}".format(ui.port)
            loop = asyncio.get_event_loop()
            try:
                await bob.login("bob", "123")

                # Serve client-side HTML/JS SPA
                st, _, html = await loop.run_in_executor(None, http_request, ui_base + "/chat")
                self.assertEqual(st, 200)
                self.assertIn("StreapRous Hybrid Chat", html)

                # Login + connect P2P through non-blocking local UI server
                st, _, _ = await loop.run_in_executor(
                    None, http_request, ui_base + "/api/login", "POST", {"username": "alice", "password": "123"}
                )
                self.assertEqual(st, 200)
                st, _, _ = await loop.run_in_executor(
                    None, http_request, ui_base + "/api/peers/connect", "POST", {"target_peer_id": "peer-b"}
                )
                self.assertEqual(st, 200)

                # Async delivery from Bob triggers EventBus -> incremental cursor poll via X-After-Id
                await bob.send_direct("peer-a", "async-ping")
                await asyncio.sleep(0.1)

                st, _, ev1_raw = await loop.run_in_executor(
                    None, http_request, ui_base + "/api/events", "GET", None, {"X-After-Id": "0"}
                )
                self.assertEqual(st, 200)
                ev1 = json.loads(ev1_raw)
                self.assertGreater(ev1["cursor"], 0)
                self.assertTrue(
                    any(e.get("payload", {}).get("text") == "async-ping" for e in ev1["events"])
                )

                # Second poll with updated cursor returns no duplicate events
                st, _, ev2_raw = await loop.run_in_executor(
                    None, http_request, ui_base + "/api/events", "GET", None, {"X-After-Id": str(ev1["cursor"])}
                )
                self.assertEqual(st, 200)
                self.assertEqual(json.loads(ev2_raw)["events"], [])
            finally:
                await ui.close()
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

    def test_2b_backend_uses_pure_python_stdlib_no_web_frameworks(self):
        """Static AST check: backend packages (apps/, daemon/, modules/) import zero web frameworks."""
        violations = []
        for pkg in ("apps", "daemon", "modules"):
            pkg_dir = os.path.join(ROOT_DIR, pkg)
            for dirpath, _, filenames in os.walk(pkg_dir):
                for fname in filenames:
                    if not fname.endswith(".py"):
                        continue
                    fpath = os.path.join(dirpath, fname)
                    with open(fpath, "r", encoding="utf-8") as fh:
                        tree = ast.parse(fh.read(), filename=fpath)
                    for node in ast.walk(tree):
                        if isinstance(node, ast.Import):
                            for alias in node.names:
                                root_mod = alias.name.split(".")[0].lower()
                                if root_mod in FORBIDDEN_WEB_FRAMEWORKS:
                                    violations.append((fpath, root_mod))
                        elif isinstance(node, ast.ImportFrom) and node.module:
                            root_mod = node.module.split(".")[0].lower()
                            if root_mod in FORBIDDEN_WEB_FRAMEWORKS:
                                violations.append((fpath, root_mod))
        self.assertEqual(violations, [], "Forbidden web framework imports found: {}".format(violations))


if __name__ == "__main__":
    unittest.main(verbosity=2)
