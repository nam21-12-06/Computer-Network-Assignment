"""Requirement 5 — Concurrency (Multi-threaded HTTP, Simultaneous P2P & TCP State Locks).

Verifies:
- Concurrent multi-thread HTTP requests to TrackerApp (login, peer registration, channel creation)
  with zero data corruption across shared locks
- Simultaneous dual-side P2P connect (Alice <-> Bob dialing each other at the exact same time)
- Thread-safe TcpControlState locking across concurrent workers

Run:
    python3 -m unittest tests/core_suite/test_req5_concurrency.py -v
"""

import asyncio
import base64
import json
import threading
import unittest

from tests.core_suite.helpers import dispatch_http_tracker  # noqa: E402

from apps import authentication, tracker_app
from apps.peer import PeerNode
from apps.tracker import TrackerService
from modules.transport_control.tcp_state import create_tcp_state, drop_tcp_state


class TestReq5Concurrency(unittest.TestCase):
    """Tests for concurrent client handling, simultaneous P2P dial, and lock safety."""

    def setUp(self):
        self._prev_users = authentication.USERS.copy()
        authentication.USERS.update({"u{}".format(i): "pw" for i in range(10)})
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

    def test_5a_concurrent_multithreaded_http_and_tcp_locks(self):
        """10 concurrent client threads log in, register peers, create channels & contend on TCP lock."""
        errors = []
        num_clients = 10

        def client_worker(idx):
            try:
                user = "u{}".format(idx)
                peer_id = "peer-{}".format(idx)
                creds = base64.b64encode((user + ":pw").encode()).decode()
                code, hdrs, _ = dispatch_http_tracker(
                    "POST /login HTTP/1.1\r\nHost: localhost\r\n"
                    "Authorization: Basic {}\r\n\r\n".format(creds)
                )
                if code != 200:
                    errors.append(("login", idx, code))
                    return
                cookie = hdrs["set-cookie"].split(";", 1)[0]

                reg_body = json.dumps({
                    "peer_id": peer_id,
                    "user_id": user,
                    "listen_port": 9100 + idx,
                    "advertised_ip": "10.0.0.{}".format(idx + 1),
                })
                code, _, _ = dispatch_http_tracker(
                    "POST /tracker/register HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                        cookie, reg_body
                    )
                )
                if code != 201:
                    errors.append(("register", idx, code))
                    return

                ch_body = json.dumps({"peer_id": peer_id, "name": "room-{}".format(idx)})
                code, _, _ = dispatch_http_tracker(
                    "POST /channels/create HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                        cookie, ch_body
                    )
                )
                if code != 201:
                    errors.append(("channel", idx, code))
            except Exception as exc:
                errors.append(("exc", idx, str(exc)))

        threads = [threading.Thread(target=client_worker, args=(i,)) for i in range(num_clients)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()

        self.assertEqual(errors, [])
        self.assertEqual(len(tracker_app.tracker.list_active_peers()), num_clients)
        self.assertEqual(len(tracker_app.tracker.list_all_channels()), num_clients)

        # Verify TcpControlState lock serialization across concurrent threads
        key = ("127.0.0.1", 49999)
        state = create_tcp_state(key)
        counter = [0]
        try:
            def bump():
                for _ in range(50):
                    with state.lock:
                        counter[0] += 1

            lock_threads = [threading.Thread(target=bump) for _ in range(4)]
            for th in lock_threads:
                th.start()
            for th in lock_threads:
                th.join()
            self.assertEqual(counter[0], 200)
        finally:
            drop_tcp_state(key)

    def test_5b_simultaneous_dual_side_p2p_connect(self):
        """Alice and Bob dial each other simultaneously via asyncio.gather without race failure."""
        svc = TrackerService()

        class LocalTracker:
            async def post(self, path, data):
                if path == "/tracker/register":
                    return {"peer": svc.register_peer(data["peer_id"], data["user_id"], "127.0.0.1", data["listen_port"])}
                if path == "/tracker/heartbeat":
                    return {"peer": svc.heartbeat(data["peer_id"])}
                if path == "/tracker/peers":
                    return {"peers": svc.list_active_peers(data["peer_id"])}
                if path == "/tracker/connect-peer":
                    return {"target": svc.connect_peer(data["peer_id"], data["target_peer_id"])}
                if path == "/tracker/disconnect":
                    return {"peer": svc.disconnect_peer(data["peer_id"])}
                raise AssertionError(path)

        async def scenario():
            client = LocalTracker()
            alice = PeerNode("alice", "alice", client, "127.0.0.1", 0, heartbeat_interval=0.05)
            bob = PeerNode("bob", "bob", client, "127.0.0.1", 0, heartbeat_interval=0.05)
            await alice.start()
            await bob.start()
            try:
                await asyncio.gather(alice.connect_peer("bob"), bob.connect_peer("alice"))
                await alice.send("bob", {"msg": "a-to-b"})
                await bob.send("alice", {"msg": "b-to-a"})
                s1, f1 = await asyncio.wait_for(bob.incoming.get(), 2)
                s2, f2 = await asyncio.wait_for(alice.incoming.get(), 2)
                self.assertEqual((s1, f1["msg"]), ("alice", "a-to-b"))
                self.assertEqual((s2, f2["msg"]), ("bob", "b-to-a"))
            finally:
                await alice.close()
                await bob.close()

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(scenario())
        finally:
            loop.close()
            asyncio.set_event_loop(None)


if __name__ == "__main__":
    unittest.main(verbosity=2)
