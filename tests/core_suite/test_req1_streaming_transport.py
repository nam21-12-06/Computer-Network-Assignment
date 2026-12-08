"""Requirement 1 — Streaming-based connection among multi-daemons & raw-socket HTTP.

Verifies:
- Active 3-way TCP handshake over raw socket + Flow Control (rwnd, zero-window)
- Congestion Control (Slow Start, CUBIC, 3x Dup-ACK, RTO timeout)
- Reliable Data Transfer (1400B MSS segmentation, in-order/dup/32-bit wraparound, Karn)
- Raw-socket HTTP/1.1 request/response lifecycle (HttpAdapter.handle_client_raw)
- Multi-segment TCP stream reassembly for HTTP (Content-Length framing)

Run:
    python3 -m unittest tests/core_suite/test_req1_streaming_transport.py -v
"""

import asyncio
import json
import queue
import struct
import threading
import time
import unittest
from unittest.mock import patch

from tests.core_suite.helpers import (  # noqa: E402
    FakeRawSocket,
    ScriptedQueue,
    build_raw_segment,
)

from apps import tracker_app
from apps.tracker import TrackerService
from apps.tracker_modules.server import TrackerServer
from daemon.httpadapter import HttpAdapter
from modules.transport_control.congestion_control import CUBIC_BETA, CubicCC, MSS
from modules.transport_control.flow_control import (
    MAX_WINDOW,
    ReceiveBuffer,
    usable_window,
)
from modules.transport_control.tcp_state import (
    create_tcp_state,
    drop_tcp_state,
    get_tcp_state,
)
from streaprous_socket import streaprous_raw_connection as raw
from streaprous_socket.streaprous_packet_dispatcher import (
    get_packet_queue,
    remove_packet_queue,
)


class TestReq1StreamingTransport(unittest.TestCase):
    """Tests for streaming-based transport connections and raw-socket HTTP framing."""

    def test_1a_flow_and_congestion_control(self):
        """Flow Control (rwnd, zero-window probe/update) & Congestion Control (Slow Start, CUBIC, 3x dup-ACK)."""
        # Flow control: 16-bit clamp, overflow drop, zero-window probe & window update
        self.assertEqual(ReceiveBuffer(10 ** 6).rcv_buffer, MAX_WINDOW)
        buf = ReceiveBuffer(10)
        self.assertEqual(buf.on_data(b"x" * 15), 10)
        self.assertEqual(buf.rwnd, 0)
        self.assertEqual(buf.advertise(), 0)
        self.assertEqual(usable_window(1000, 1000, cwnd=2000, rwnd=0), 1)
        self.assertEqual(usable_window(1001, 1000, cwnd=2000, rwnd=0), 0)
        self.assertEqual(buf.read(4), b"xxxx")
        self.assertTrue(buf.window_update_needed())
        self.assertEqual(buf.advertise(), 4)
        self.assertFalse(buf.window_update_needed())

        # Out-of-order streaming reassembly in ReceiveBuffer
        ooo = ReceiveBuffer(32)
        self.assertEqual(ooo.on_segment(3, b"DEF"), 0)
        self.assertEqual(ooo.on_segment(0, b"ABC"), 6)
        self.assertEqual(ooo.read(), b"ABCDEF")

        # Congestion control: Slow Start -> CUBIC at ssthresh, 3 dup-ACK cuts once, timeout resets
        cc = CubicCC()
        cc.ssthresh = 4 * MSS
        for _ in range(3):
            cc.on_new_ack(0.0)
        self.assertEqual(cc.cwnd, 4 * MSS)
        self.assertEqual(cc.state, "congestion_avoidance")

        cc.cwnd = 100.0 * MSS
        self.assertFalse(cc.on_dup_ack())
        self.assertFalse(cc.on_dup_ack())
        self.assertTrue(cc.on_dup_ack())
        cut_cwnd = cc.cwnd
        self.assertAlmostEqual(cut_cwnd, 100.0 * MSS * CUBIC_BETA)
        self.assertFalse(cc.on_dup_ack())  # 4th dup-ACK must not cut again
        cc.on_new_ack(0.0)
        self.assertAlmostEqual(cc.w_cubic(cc.k), cc.w_max)

        cc.on_timeout()
        self.assertEqual(cc.cwnd, MSS)
        self.assertEqual(cc.state, "slow_start")

    def test_1b_raw_socket_handshake_reliability_and_hooks(self):
        """3-way handshake, 32-bit wraparound recv, MSS segmentation, Karn's rule & rwnd/cwnd hooks."""
        # 1. Active 3-way handshake connect()
        src_ip, src_port = "192.168.1.100", 45200
        dst_ip, dst_port = "192.168.1.200", 8080
        hs_key = (dst_ip, dst_port)
        hs_sock = FakeRawSocket()
        hs_q = get_packet_queue(hs_key)

        def send_syn_ack():
            while not hs_sock.sent:
                time.sleep(0.005)
            syn_ack = build_raw_segment(
                dst_port, src_port, seq=5000, ack=1001, flags=0x12,
                window=16384, src_ip=dst_ip, dst_ip=src_ip,
            )
            hs_q.put((syn_ack, (dst_ip, dst_port)))

        threading.Thread(target=send_syn_ack, daemon=True).start()
        try:
            conn_info = raw.connect(hs_sock, src_ip, src_port, dst_ip, dst_port)
            self.assertEqual(conn_info.state, "ESTABLISHED")
            self.assertEqual(len(hs_sock.sent), 2)
            self.assertEqual(get_tcp_state(hs_key).peer_rwnd, 16384)
        finally:
            with raw.connections_lock:
                raw.connections.pop(hs_key, None)
            drop_tcp_state(hs_key)
            remove_packet_queue(hs_key)

        # 2. Out-of-order + 32-bit wraparound recv, MSS streaming, Karn & live TCP header hooks
        key = ("127.0.0.1", 41101)
        conn = raw.conn_struct(
            "127.0.0.1", 41101, "127.0.0.2", 9000,
            "ESTABLISHED", 2001, 0xFFFFFFFE, 2001, time.time(),
            estimated_rtt=0.5, dev_rtt=0.25, rto=0.05,
        )
        with raw.connections_lock:
            raw.connections[key] = conn
        state = create_tcp_state(key)
        try:
            # Deliver segment 2 ("cd" at wrapped seq 0) before segment 1 ("ab" at 0xFFFFFFFE)
            pkt_q = queue.Queue()
            pkt_q.put((build_raw_segment(41101, 9000, 0, 2001, 0x18, payload=b"cd"), ("127.0.0.1", 0)))
            pkt_q.put((build_raw_segment(41101, 9000, 0xFFFFFFFE, 2001, 0x18, payload=b"ab"), ("127.0.0.1", 0)))
            recv_sock = FakeRawSocket()
            with patch.object(raw, "get_packet_queue", return_value=pkt_q):
                self.assertEqual(raw.run_conn_recv(recv_sock, conn, timeout=0.5), b"abcd")
            self.assertEqual(raw.connections[key].client_seq, 2)

            # Pipelined streaming: 1400B (MSS cap) + 60B (fills initial cwnd=1460), then 140B after ACK
            payload = b"A" * 1400 + b"B" * 200
            a1 = (build_raw_segment(41101, 9000, 2, 2001 + 1400, 0x10, window=4096), ("127.0.0.1", 0))
            a2 = (build_raw_segment(41101, 9000, 2, 2001 + len(payload), 0x10, window=4096), ("127.0.0.1", 0))
            send_sock = FakeRawSocket()
            with patch.object(raw, "get_packet_queue", return_value=ScriptedQueue([a1, a2])):
                self.assertEqual(raw.run_conn_send(send_sock, raw.connections[key], payload), len(payload))
            self.assertEqual([len(p[40:]) for p, _ in send_sock.sent], [1400, 60, 140])
            self.assertEqual(struct.unpack("!H", send_sock.sent[0][0][34:36])[0], state.rcv.rwnd)
            self.assertEqual(state.peer_rwnd, 4096)

            # Karn's algorithm: retransmitted segment does not alter estimated_rtt
            rtt_before = raw.connections[key].estimated_rtt
            seq_now = raw.connections[key].server_seq
            karn_ack = (build_raw_segment(41101, 9000, 2, seq_now + 3, 0x10), ("127.0.0.1", 0))
            karn_sock = FakeRawSocket()

            class DelayedAckQueue:
                def __init__(self):
                    self.calls = 0

                def get(self, timeout=None):
                    self.calls += 1
                    if self.calls == 1:
                        time.sleep(0.02)
                        raise queue.Empty()
                    return karn_ack

            with patch("modules.transport_control.reliability.MIN_RTO", 0.01), \
                 patch.object(raw, "get_packet_queue", return_value=DelayedAckQueue()):
                raw.connections[key] = raw.connections[key]._replace(rto=0.01)
                self.assertEqual(raw.run_conn_send(karn_sock, raw.connections[key], b"xyz"), 3)
            self.assertEqual(len(karn_sock.sent), 2)
            self.assertEqual(raw.connections[key].estimated_rtt, rtt_before)
        finally:
            with raw.connections_lock:
                raw.connections.pop(key, None)
            drop_tcp_state(key)

    def test_1c_raw_socket_http_and_tcp_stream_fragmentation(self):
        """Raw-socket HTTP/1.1 exchange (handle_client_raw) and multi-segment TCP HTTP framing."""
        # 1. Raw-socket HTTP/1.1 request/response through HttpAdapter.handle_client_raw
        conn_info = raw.conn_struct(
            "192.168.56.20", 51000, "192.168.56.10", 2026,
            "ESTABLISHED", 1000, 500, 1001, time.time(),
        )
        sent, closed = [], []
        adapter = HttpAdapter("192.168.56.10", 2027, None, ("192.168.56.20", 51000), tracker_app.app.routes)
        adapter.conn_info = conn_info
        raw_req = (
            b'POST /login HTTP/1.1\r\nHost: 192.168.56.10\r\n'
            b'Authorization: Basic dXNlcjE6cGFzc3dvcmQ=\r\n\r\n'
        )
        with patch("daemon.httpadapter.run_conn_recv", return_value=raw_req), \
             patch("daemon.httpadapter.run_conn_send", side_effect=lambda s, c, d: sent.append(d)), \
             patch("daemon.httpadapter.close_connection", side_effect=lambda s, c: closed.append(True)), \
             patch("daemon.httpadapter.time.sleep", return_value=None):
            adapter.handle_client_raw(None, conn_info, tracker_app.app.routes)
        response = b"".join(sent)
        self.assertEqual(len(closed), 1)
        self.assertIn(b"HTTP/1.1 200 OK", response)
        self.assertIn(b"Set-Cookie: session_id=", response)

        # 2. Fragmented HTTP request split across 2 TCP segments reassembled via Content-Length
        prev_req, prev_svc = tracker_app.REQUIRE_AUTH, tracker_app.tracker
        tracker_app.REQUIRE_AUTH = False
        tracker_app.tracker = TrackerService()

        async def check_fragmented():
            server = TrackerServer(tracker_app.app, tracker_app.tracker, "127.0.0.1", 0)
            await server.start()
            try:
                reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
                body = json.dumps({
                    "peer_id": "frag-p1", "user_id": "u1", "listen_port": 9123, "advertised_ip": "192.168.56.50"
                }).encode("utf-8")
                head = (
                    "POST /tracker/register HTTP/1.1\r\nHost: tracker\r\nContent-Length: {}\r\n\r\n"
                ).format(len(body)).encode("utf-8")
                writer.write(head + body[:10])
                await writer.drain()
                await asyncio.sleep(0.01)
                writer.write(body[10:])
                await writer.drain()
                resp = await asyncio.wait_for(reader.read(), 2)
                writer.close()
                self.assertIn(b"201 Created", resp)
                self.assertIn(b"192.168.56.50", resp)
            finally:
                await server.close()

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(check_fragmented())
        finally:
            loop.close()
            asyncio.set_event_loop(None)
            tracker_app.REQUIRE_AUTH, tracker_app.tracker = prev_req, prev_svc


if __name__ == "__main__":
    unittest.main(verbosity=2)
