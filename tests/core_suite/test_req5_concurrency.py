"""Requirement 5 — Concurrency (Multi-threaded HTTP, Simultaneous P2P & TCP State Locks).

Verifies:
- Concurrent multi-thread HTTP requests to SampleApp (login, submit-info, channel messages)
  with zero data corruption across shared locks
- Simultaneous dual-side P2P connect (Alice <-> Bob dialing each other at the exact same time)
- Thread-safe TcpControlState locking across concurrent workers

Run:
    python3 -m unittest tests/core_suite/test_req5_concurrency.py -v
"""

import asyncio
import json
import threading
import unittest

from tests.core_suite.helpers import dispatch_http_sampleapp  # noqa: E402

from apps import auth, authentication, channels, tracker
from apps.peer import PeerNode
from apps.tracker import TrackerService
from modules.transport_control.tcp_state import create_tcp_state, drop_tcp_state


class TestReq5Concurrency(unittest.TestCase):
    """Tests for concurrent client handling, simultaneous P2P dial, and lock safety."""

    def setUp(self):
        with auth._AUTH_LOCK:
            auth._ACTIVE_SESSIONS.clear()
        with authentication._lock:
            authentication._sessions.clear()
        with tracker._TRACKER_LOCK:
            tracker._PEER_REGISTRY.clear()
        with channels._CHANNEL_LOCK:
            channels._CHANNELS.clear()
            channels._CHANNELS["general"] = {
                "name": "general", "creator": "system", "members": set()
            }
            channels._CHANNEL_MESSAGES.clear()
            channels._CHANNEL_MESSAGES["general"] = []

    def test_5a_concurrent_multithreaded_http_and_tcp_locks(self):
        """10 concurrent client threads log in, register peers, post messages & contend on TCP lock."""
        errors = []
        num_clients = 10

        def client_worker(idx):
            try:
                creds = json.dumps({"username": "u{}".format(idx), "password": "pw"})
                code, hdrs, _ = dispatch_http_sampleapp(
                    "POST /login HTTP/1.1\r\nHost: localhost\r\n\r\n{}".format(creds)
                )
                if code != 200:
                    errors.append(("login", idx, code))
                    return
                cookie = hdrs["set-cookie"].split(";", 1)[0]

                peer_body = json.dumps({"ip": "10.0.0.{}".format(idx + 1), "port": 9100 + idx})
                code, _, _ = dispatch_http_sampleapp(
                    "POST /submit-info HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                        cookie, peer_body
                    )
                )
                if code != 200:
                    errors.append(("submit", idx, code))
                    return

                msg_body = json.dumps({"channel_name": "general", "content": "msg-{}".format(idx)})
                code, _, _ = dispatch_http_sampleapp(
                    "POST /channels/send HTTP/1.1\r\nHost: localhost\r\nCookie: {}\r\n\r\n{}".format(
                        cookie, msg_body
                    )
                )
                if code != 200:
                    errors.append(("send", idx, code))
            except Exception as exc:
                errors.append(("exc", idx, str(exc)))

        threads = [threading.Thread(target=client_worker, args=(i,)) for i in range(num_clients)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()

        self.assertEqual(errors, [])
        self.assertEqual(len(tracker.get_online_peers()), num_clients)
        self.assertEqual(len(channels.channel_get_messages("general")), num_clients)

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
