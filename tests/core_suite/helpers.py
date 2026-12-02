"""Shared lightweight test helpers for the modular 12-scenario core suite."""

import json
import os
import queue
import socket
import struct
import sys
import time
import types
from urllib.request import Request as UrlRequest, urlopen

ROOT_DIR = os.path.dirname(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
)
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

# Allow running on environments where optional netifaces is not installed.
sys.modules.setdefault("netifaces", types.ModuleType("netifaces"))

from apps import tracker_app
from daemon.httpadapter import HttpAdapter
from streaprous_socket import streaprous_raw_connection as raw


class FakeRawSocket:
    """In-memory raw socket capturing outgoing packets without root privileges."""

    def __init__(self):
        self.sent = []

    def sendto(self, packet, address):
        self.sent.append((packet, address))
        return len(packet)

    def settimeout(self, timeout):
        pass

    def recvfrom(self, bufsize):
        time.sleep(0.05)
        raise socket.timeout()

    def close(self):
        pass


class ScriptedQueue:
    """Deterministic packet queue replaying scripted packets or timeouts."""

    def __init__(self, items):
        self.items = list(items)

    def get(self, timeout=None):
        if not self.items:
            raise queue.Empty()
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def build_raw_segment(
    src_port,
    dst_port,
    seq,
    ack,
    flags,
    window=5840,
    payload=b"",
    src_ip="127.0.0.1",
    dst_ip="127.0.0.2",
):
    """Construct a minimal IPv4 + TCP packet for transport tests."""
    tcp_hdr = struct.pack(
        "!HHLLBBHHH", src_port, dst_port, seq, ack, 5 << 4, flags, window, 0, 0
    )
    ip_hdr = raw.build_ip_header(
        src_ip, dst_ip, socket.IPPROTO_TCP, len(tcp_hdr) + len(payload)
    )
    return ip_hdr + tcp_hdr + payload


class FakeTcpConn:
    """In-memory TCP socket for driving HttpAdapter.handle_client()."""

    def __init__(self, raw_request):
        self._data = (
            raw_request.encode("utf-8")
            if isinstance(raw_request, str)
            else raw_request
        )
        self.sent = b""
        self.closed = False

    def recv(self, bufsize):
        chunk, self._data = self._data[:bufsize], self._data[bufsize:]
        return chunk

    def sendall(self, data):
        self.sent += data

    def close(self):
        self.closed = True


def dispatch_http_tracker(raw_request, routes=None):
    """Send one raw HTTP/1.1 request through HttpAdapter -> TrackerApp (or custom routes)."""
    target_routes = tracker_app.app.routes if routes is None else routes
    conn = FakeTcpConn(raw_request)
    adapter = HttpAdapter(
        "127.0.0.1", 2027, conn, ("127.0.0.1", 55000), target_routes
    )
    adapter.handle_client(conn, ("127.0.0.1", 55000), target_routes)
    header_bytes, body_bytes = conn.sent.split(b"\r\n\r\n", 1)
    header_text = header_bytes.decode("utf-8")
    status_code = int(header_text.splitlines()[0].split()[1])
    headers = {}
    for line in header_text.splitlines()[1:]:
        if ":" in line:
            key, val = line.split(":", 1)
            headers[key.strip().lower()] = val.strip()
    return status_code, headers, body_bytes.decode("utf-8")


def http_request(url, method="GET", payload=None, headers=None):
    """Perform a synchronous HTTP request against a local test server."""
    req_headers = dict(headers or {})
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        req_headers.setdefault("Content-Type", "application/json")
    req = UrlRequest(url, data=data, headers=req_headers, method=method)
    with urlopen(req, timeout=5) as resp:
        return resp.status, dict(resp.headers), resp.read().decode("utf-8")
