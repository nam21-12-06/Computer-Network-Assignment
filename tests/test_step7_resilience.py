"""Regression tests for connection timeouts and socket cleanup."""

import asyncio
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from apps.peer import PeerNode
from apps.peer_modules.client import TrackerClientError
from apps.peer_modules.protocol import FrameMixin, _close_writer
from daemon.httpadapter import HttpAdapter


def run_async(scenario):
    """Run an async test on its own event loop."""
    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(scenario)
    finally:
        loop.close()


def fake_writer(drain):
    """Create a writer whose drain behavior is controlled by the test."""
    async def wait_closed():
        pass

    writer = Mock()
    writer.drain = drain
    writer.wait_closed = wait_closed
    return writer


class PeerResilienceTests(unittest.TestCase):
    """Verify that failed connections do not disrupt other peers."""

    def test_broken_pipe_and_reset_remove_failed_writer(self):
        async def scenario(error):
            async def fail():
                raise error

            async def succeed():
                pass

            peer = PeerNode("alice", "alice", None)
            failed, healthy = fake_writer(fail), fake_writer(succeed)
            peer.connections.update(bob=failed, carol=healthy)

            with self.assertRaises(type(error)):
                await peer.send("bob", {"type": "probe"})
            self.assertNotIn("bob", peer.connections)
            failed.transport.abort.assert_called_once_with()
            await peer.send("carol", {"type": "probe"})
            healthy.write.assert_called_once()

        for error in (BrokenPipeError(), ConnectionResetError()):
            with self.subTest(error=type(error).__name__):
                run_async(scenario(error))

    def test_send_timeout_aborts_stalled_transport(self):
        async def scenario():
            async def stall():
                await asyncio.Future()

            peer = PeerNode("alice", "alice", None)
            peer.send_timeout = 0.01
            writer = fake_writer(stall)
            peer.connections["bob"] = writer

            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(peer.send("bob", {"type": "probe"}), 0.5)
            self.assertNotIn("bob", peer.connections)
            writer.transport.abort.assert_called_once_with()

        run_async(scenario())

    def test_inflight_failure_preserves_replacement_writer(self):
        async def scenario():
            peer = PeerNode("alice", "alice", None)
            replacement = Mock()

            async def fail():
                peer.connections["bob"] = replacement
                raise BrokenPipeError()

            original = fake_writer(fail)
            peer.connections["bob"] = original
            with self.assertRaises(BrokenPipeError):
                await peer.send("bob", {"type": "probe"})
            self.assertIs(peer.connections["bob"], replacement)
            original.transport.abort.assert_called_once_with()

        run_async(scenario())

    def test_listener_survives_idle_handshake_and_peer_eof(self):
        class Tracker:
            async def post(self, path, payload):
                return {}

        async def scenario():
            peer = PeerNode("alice", "alice", Tracker(), "127.0.0.1")
            peer.connect_timeout = 0.05
            await peer.start()
            try:
                reader, writer = await asyncio.open_connection("127.0.0.1", peer.listen_port)
                try:
                    self.assertEqual(await asyncio.wait_for(reader.read(), 1), b"")
                    self.assertEqual(peer.connections, {})
                finally:
                    await _close_writer(writer)

                peer.connect_timeout = 1
                framing = FrameMixin()
                for peer_id in ("bob", "carol"):
                    reader, writer = await asyncio.open_connection("127.0.0.1", peer.listen_port)
                    try:
                        await framing._write_frame(writer, {"type": "hello", "peer_id": peer_id})
                        reply = await asyncio.wait_for(framing._read_frame(reader), 1)
                        self.assertEqual(reply, {"type": "hello", "peer_id": "alice"})
                        self.assertIn(peer_id, peer.connections)
                        probe = {"type": "probe"}
                        await framing._write_frame(writer, probe)
                        self.assertEqual(await asyncio.wait_for(peer.incoming.get(), 1),
                                         (peer_id, probe))
                        await peer.send(peer_id, {"type": "ack"})
                        self.assertEqual(await asyncio.wait_for(framing._read_frame(reader), 1),
                                         {"type": "ack"})
                    finally:
                        await _close_writer(writer)

                    async def wait_for_cleanup():
                        while peer_id in peer.connections:
                            await asyncio.sleep(0.01)

                    await asyncio.wait_for(wait_for_cleanup(), 1)
                    self.assertNotIn(peer_id, peer.connections)
            finally:
                await peer.close()

        run_async(scenario())

    def test_heartbeat_retries_then_registers_missing_peer(self):
        async def scenario():
            registered = asyncio.Event()
            calls = []

            class Tracker:
                async def post(self, path, payload):
                    calls.append((path, payload))
                    if len(calls) == 1:
                        raise TrackerClientError("network timeout")
                    if len(calls) == 2:
                        raise TrackerClientError("peer not found", 404)
                    registered.set()

            peer = PeerNode("alice", "alice", Tracker(), listen_port=9100,
                            heartbeat_interval=0.01)
            task = asyncio.ensure_future(peer._heartbeat_loop())
            try:
                with self.assertLogs("apps.peer", "WARNING"):
                    await asyncio.wait_for(registered.wait(), 1)
                self.assertEqual([path for path, _ in calls[:3]], [
                    "/tracker/heartbeat", "/tracker/heartbeat", "/tracker/register",
                ])
                self.assertEqual(calls[2][1]["peer_id"], "alice")
                self.assertEqual(calls[2][1]["listen_port"], 9100)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

        run_async(scenario())


class RawTrackerResilienceTests(unittest.TestCase):
    """Exercise the raw Tracker's HTTP handler without raw-socket privileges."""

    def setUp(self):
        self.conn = SimpleNamespace(client_ip="127.0.0.1", client_port=50001)
        self.sock = Mock()
        self.adapter = HttpAdapter("127.0.0.1", 2027, None, None, {})
        self.request = b"POST /tracker/heartbeat HTTP/1.1\r\nContent-Length: 2\r\n\r\n{}"

    def test_timeout_or_eof_before_request_closes_connection(self):
        with patch("daemon.httpadapter.run_conn_recv", return_value=b""), \
             patch("daemon.httpadapter.run_conn_send") as send, \
             patch("daemon.httpadapter.close_connection") as close:
            self.adapter.handle_client_raw(self.sock, self.conn, {})

        send.assert_not_called()
        close.assert_called_once_with(self.sock, self.conn)

    def test_truncated_body_is_rejected_before_dispatch(self):
        with patch("daemon.httpadapter.run_conn_recv", side_effect=[self.request[:-1], b""]), \
             patch("daemon.httpadapter.run_conn_send") as send, \
             patch("daemon.httpadapter.close_connection") as close, \
             patch.object(self.adapter, "_dispatch_request") as dispatch:
            self.adapter.handle_client_raw(self.sock, self.conn, {})

        dispatch.assert_not_called()
        self.assertTrue(send.call_args[0][2].startswith(b"HTTP/1.1 400 Bad Request"))
        close.assert_called_once_with(self.sock, self.conn)

    def test_response_send_failure_does_not_escape_handler(self):
        parts = [self.request[:25], self.request[25:-1], self.request[-1:]]
        response = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
        with patch("daemon.httpadapter.run_conn_recv", side_effect=parts), \
             patch.object(self.adapter, "_dispatch_request", return_value=response) as dispatch, \
             patch("daemon.httpadapter.run_conn_send", side_effect=BrokenPipeError) as send, \
             patch("daemon.httpadapter.close_connection", side_effect=ConnectionResetError) as close:
            self.adapter.handle_client_raw(self.sock, self.conn, {})

        dispatch.assert_called_once()
        send.assert_called_once_with(self.sock, self.conn, response)
        close.assert_called_once_with(self.sock, self.conn)


if __name__ == "__main__":
    unittest.main()
