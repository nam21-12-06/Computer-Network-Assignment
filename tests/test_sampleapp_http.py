"""Unit tests for HTTP mechanisms, Auth, Tracker, and Channels/UI in SampleApp.

Run from the project root:
    python3 -m unittest tests/test_sampleapp_http.py -v
"""

import contextlib
import io
import json
import os
import sys
import types
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.modules.setdefault("netifaces", types.ModuleType("netifaces"))

from apps import auth, channels, sampleapp, tracker
from daemon.http_protocol import (
    build_html_response,
    build_json_response,
    extract_cookies,
    extract_header_value,
    format_hook_response,
    parse_request_body,
)
from daemon.httpadapter import HttpAdapter
from daemon.request import Request


def parse_http_response(raw_bytes):
    """Split raw HTTP/1.1 bytes into (status_line, headers_dict, body_bytes)."""
    head, body = raw_bytes.split(b"\r\n\r\n", 1)
    lines = head.decode("utf-8").split("\r\n")
    status_line = lines[0]
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    return status_line, headers, body


class TestHttpProtocolMechanisms(unittest.TestCase):
    """Test core HTTP request parsing and response building in daemon/."""

    def test_request_line_headers_body_and_cookies(self):
        """Request.prepare parses request line, headers, cookies, and body."""
        raw_req = (
            "POST /login?next=/chat HTTP/1.1\r\n"
            "Host: localhost:2026\r\n"
            "Content-Type: application/json\r\n"
            "Cookie: theme=dark; session_id=abc123\r\n"
            "\r\n"
            '{"username": "alice", "password": "secret"}'
        )
        req = Request()
        with contextlib.redirect_stdout(io.StringIO()):
            req.prepare(raw_req, routes=sampleapp.app.routes)

        self.assertEqual(req.method, "POST")
        self.assertEqual(req.path, "/login?next=/chat")
        self.assertEqual(req.version, "HTTP/1.1")
        self.assertEqual(req.headers["host"], "localhost:2026")
        self.assertEqual(req.cookies["session_id"], "abc123")
        self.assertEqual(req.cookies["theme"], "dark")
        self.assertIsNotNone(req.hook)
        self.assertEqual(
            json.loads(req.body), {"username": "alice", "password": "secret"}
        )

    def test_extract_header_and_cookies_case_insensitive(self):
        """Header lookup and cookie extraction work with dict or raw string."""
        raw_hdrs = "Host: example.com\r\ncookie: a=1; session_id=xyz"
        self.assertEqual(
            extract_header_value(raw_hdrs, "HOST"), "example.com"
        )
        self.assertEqual(
            extract_cookies(raw_hdrs), {"a": "1", "session_id": "xyz"}
        )

    def test_parse_request_body_json_form_and_invalid(self):
        """parse_request_body handles JSON, form-urlencoded, empty, invalid."""
        self.assertEqual(parse_request_body('{"k": "v"}'), {"k": "v"})
        self.assertEqual(
            parse_request_body("username=bob&password=123"),
            {"username": "bob", "password": "123"},
        )
        self.assertEqual(parse_request_body(""), {})
        self.assertIsNone(parse_request_body("not-valid-json"))
        self.assertIsNone(parse_request_body("[1, 2, 3]"))

    def test_build_json_and_html_response_headers(self):
        """Response builders emit valid status line, MIME type, Content-Length."""
        raw_json = build_json_response(
            201,
            "Created",
            {"msg": "Xin chào"},
            extra_headers={"Set-Cookie": "session_id=tok; HttpOnly; Path=/"},
        )
        status, hdrs, body = parse_http_response(raw_json)
        self.assertEqual(status, "HTTP/1.1 201 Created")
        self.assertEqual(
            hdrs["content-type"], "application/json; charset=utf-8"
        )
        self.assertEqual(int(hdrs["content-length"]), len(body))
        self.assertEqual(hdrs["connection"], "close")
        self.assertEqual(
            hdrs["set-cookie"], "session_id=tok; HttpOnly; Path=/"
        )

        raw_html = build_html_response(200, "OK", "<h1>Chào</h1>")
        status, hdrs, body = parse_http_response(raw_html)
        self.assertEqual(status, "HTTP/1.1 200 OK")
        self.assertEqual(hdrs["content-type"], "text/html; charset=utf-8")
        self.assertEqual(int(hdrs["content-length"]), len(body))

    def test_format_hook_response_wraps_raw_bytes(self):
        """Raw JSON bytes (like /echo) are wrapped in HTTP/1.1 200 OK."""
        wrapped = format_hook_response(b'{"ok": true}')
        status, hdrs, body = parse_http_response(wrapped)
        self.assertEqual(status, "HTTP/1.1 200 OK")
        self.assertEqual(int(hdrs["content-length"]), len(body))
        self.assertEqual(body, b'{"ok": true}')


class SampleAppHttpTestCase(unittest.TestCase):
    """Base test case resetting in-memory App state and driving HttpAdapter."""

    def setUp(self):
        """Reset all in-memory stores before each test."""
        with auth._AUTH_LOCK:
            auth._ACTIVE_SESSIONS.clear()
        with tracker._TRACKER_LOCK:
            tracker._PEER_REGISTRY.clear()
        with channels._CHANNEL_LOCK:
            channels._CHANNELS.clear()
            channels._CHANNELS["general"] = {
                "name": "general",
                "creator": "system",
                "members": set(),
            }
            channels._CHANNEL_MESSAGES.clear()
            channels._CHANNEL_MESSAGES["general"] = []

    def send_http(
        self,
        method,
        path,
        body="",
        cookie=None,
        content_type=None,
        extra_headers=None,
    ):
        """Send a raw HTTP/1.1 request through HttpAdapter and parse reply."""
        header_lines = [f"{method} {path} HTTP/1.1", "Host: localhost:2026"]
        if content_type:
            header_lines.append(f"Content-Type: {content_type}")
        if cookie:
            header_lines.append(f"Cookie: {cookie}")
        if extra_headers:
            for key, val in extra_headers.items():
                header_lines.append(f"{key}: {val}")
        raw_req = ("\r\n".join(header_lines) + "\r\n\r\n" + body).encode(
            "utf-8"
        )

        conn = MagicMock()
        conn.recv.return_value = raw_req
        adapter = HttpAdapter(
            "127.0.0.1", 2026, conn, ("127.0.0.1", 50000), sampleapp.app.routes
        )
        with contextlib.redirect_stdout(io.StringIO()):
            adapter.handle_client(
                conn, ("127.0.0.1", 50000), sampleapp.app.routes
            )
        raw_resp = conn.sendall.call_args[0][0]
        return parse_http_response(raw_resp)

    def login_and_get_cookie(self, username="alice", password="123"):
        """Log in via POST /login and return the Cookie header value."""
        status, hdrs, body = self.send_http(
            "POST",
            "/login",
            json.dumps({"username": username, "password": password}),
            content_type="application/json",
        )
        self.assertEqual(status, "HTTP/1.1 200 OK")
        self.assertIn("set-cookie", hdrs)
        sid = json.loads(body.decode("utf-8"))["session_id"]
        return f"session_id={sid}"


class TestPart1AuthenticationHttp(SampleAppHttpTestCase):
    """Part 1: HTTP Cookie Authentication (/login and session protection)."""

    def test_login_success_sets_cookie_and_returns_json(self):
        """Valid JSON login returns 200 OK with Set-Cookie header."""
        status, hdrs, body = self.send_http(
            "POST",
            "/login",
            json.dumps({"username": "alice", "password": "secret"}),
        )
        self.assertEqual(status, "HTTP/1.1 200 OK")
        payload = json.loads(body.decode("utf-8"))
        self.assertEqual(payload["username"], "alice")
        self.assertIn(f"session_id={payload['session_id']}", hdrs["set-cookie"])
        self.assertIn("HttpOnly", hdrs["set-cookie"])

    def test_login_form_urlencoded_supported(self):
        """Login accepts application/x-www-form-urlencoded payload."""
        status, _, body = self.send_http(
            "POST",
            "/login",
            "username=bob&password=456",
            content_type="application/x-www-form-urlencoded",
        )
        self.assertEqual(status, "HTTP/1.1 200 OK")
        self.assertEqual(json.loads(body.decode("utf-8"))["username"], "bob")

    def test_login_missing_fields_returns_400(self):
        """Malformed JSON or missing credentials return 400 Bad Request."""
        status, _, _ = self.send_http("POST", "/login", "{bad json")
        self.assertEqual(status, "HTTP/1.1 400 Bad Request")

        status, _, _ = self.send_http(
            "POST", "/login", json.dumps({"username": "alice"})
        )
        self.assertEqual(status, "HTTP/1.1 400 Bad Request")

    def test_login_empty_password_or_rejected_returns_401(self):
        """Empty password or failed verify_user returns 401 Unauthorized."""
        status, _, _ = self.send_http(
            "POST",
            "/login",
            json.dumps({"username": "alice", "password": ""}),
        )
        self.assertEqual(status, "HTTP/1.1 401 Unauthorized")

        with patch("apps.auth.verify_user", return_value=None):
            status, _, _ = self.send_http(
                "POST",
                "/login",
                json.dumps({"username": "alice", "password": "wrong"}),
            )
            self.assertEqual(status, "HTTP/1.1 401 Unauthorized")

    def test_protected_routes_reject_missing_or_invalid_cookie(self):
        """Protected endpoints return 401 without a valid session_id cookie."""
        for method, path in [
            ("GET", "/get-list"),
            ("GET", "/channels"),
            ("POST", "/submit-info"),
        ]:
            status, _, _ = self.send_http(method, path)
            self.assertEqual(status, "HTTP/1.1 401 Unauthorized")

            status, _, _ = self.send_http(
                method, path, cookie="session_id=fake-token"
            )
            self.assertEqual(status, "HTTP/1.1 401 Unauthorized")


class TestPart2TrackerHttp(SampleAppHttpTestCase):
    """Part 2: Tracker HTTP endpoints (/submit-info, /add-list, /get-list)."""

    def test_submit_info_and_get_list(self):
        """Authenticated peer registers IP/port and appears in /get-list."""
        cookie = self.login_and_get_cookie("alice")
        status, _, body = self.send_http(
            "POST",
            "/submit-info",
            json.dumps({"ip": "192.168.1.10", "port": 9001}),
            cookie=cookie,
        )
        self.assertEqual(status, "HTTP/1.1 200 OK")
        self.assertEqual(
            json.loads(body.decode("utf-8"))["peer"],
            {"ip": "192.168.1.10", "port": 9001, "username": "alice"},
        )

        status, _, body = self.send_http("GET", "/get-list", cookie=cookie)
        self.assertEqual(status, "HTTP/1.1 200 OK")
        data = json.loads(body.decode("utf-8"))
        self.assertEqual(data["count"], 1)
        self.assertEqual(data["peers"][0]["port"], 9001)

    def test_submit_info_validation_errors(self):
        """Missing IP or out-of-range port returns 400 Bad Request."""
        cookie = self.login_and_get_cookie()
        for bad_body in [
            json.dumps({"ip": "127.0.0.1"}),
            json.dumps({"ip": "127.0.0.1", "port": 0}),
            json.dumps({"ip": "127.0.0.1", "port": 70000}),
            json.dumps({"ip": "127.0.0.1", "port": "abc"}),
        ]:
            status, _, _ = self.send_http(
                "POST", "/submit-info", bad_body, cookie=cookie
            )
            self.assertEqual(status, "HTTP/1.1 400 Bad Request")

    def test_add_list_single_and_batch_peers(self):
        """POST /add-list supports both single peer and peer array."""
        cookie = self.login_and_get_cookie("alice")
        status, _, body = self.send_http(
            "POST",
            "/add-list",
            json.dumps({
                "peers": [
                    {"ip": "10.0.0.1", "port": 9001, "username": "bob"},
                    {"ip": "10.0.0.2", "port": 9002},
                ]
            }),
            cookie=cookie,
        )
        self.assertEqual(status, "HTTP/1.1 200 OK")
        data = json.loads(body.decode("utf-8"))
        self.assertEqual(len(data["added"]), 2)
        self.assertEqual(data["count"], 2)

        status, _, _ = self.send_http(
            "POST",
            "/add-list",
            json.dumps({"peers": []}),
            cookie=cookie,
        )
        self.assertEqual(status, "HTTP/1.1 400 Bad Request")

        status, _, _ = self.send_http(
            "POST",
            "/add-list",
            json.dumps({"peers": ["invalid-item"]}),
            cookie=cookie,
        )
        self.assertEqual(status, "HTTP/1.1 400 Bad Request")


class TestPart4ChannelsAndUiHttp(SampleAppHttpTestCase):
    """Part 4: Channel HTTP endpoints (/channels*) and UI (GET /chat)."""

    def test_channel_lifecycle_and_status_codes(self):
        """Create (201), duplicate (409), join (200/404), list (200)."""
        cookie = self.login_and_get_cookie("alice")

        status, _, _ = self.send_http(
            "POST",
            "/channels/create",
            json.dumps({"channel_name": "dev"}),
            cookie=cookie,
        )
        self.assertEqual(status, "HTTP/1.1 201 Created")

        status, _, _ = self.send_http(
            "POST",
            "/channels/create",
            json.dumps({"channel_name": "dev"}),
            cookie=cookie,
        )
        self.assertEqual(status, "HTTP/1.1 409 Conflict")

        status, _, _ = self.send_http(
            "POST",
            "/channels/join",
            json.dumps({"channel_name": "missing"}),
            cookie=cookie,
        )
        self.assertEqual(status, "HTTP/1.1 404 Not Found")

        status, _, _ = self.send_http(
            "POST",
            "/channels/join",
            json.dumps({"channel_name": "general"}),
            cookie=cookie,
        )
        self.assertEqual(status, "HTTP/1.1 200 OK")

        status, _, body = self.send_http("GET", "/channels", cookie=cookie)
        self.assertEqual(status, "HTTP/1.1 200 OK")
        names = [c["name"] for c in json.loads(body.decode("utf-8"))["channels"]]
        self.assertIn("general", names)
        self.assertIn("dev", names)

    def test_send_and_get_immutable_channel_messages(self):
        """Messages are appended in order; empty content/unknown channel fail."""
        cookie = self.login_and_get_cookie("alice")

        status, _, _ = self.send_http(
            "POST",
            "/channels/send",
            json.dumps({"channel_name": "general", "content": "   "}),
            cookie=cookie,
        )
        self.assertEqual(status, "HTTP/1.1 400 Bad Request")

        status, _, _ = self.send_http(
            "POST",
            "/channels/send",
            json.dumps({"channel_name": "ghost", "content": "hi"}),
            cookie=cookie,
        )
        self.assertEqual(status, "HTTP/1.1 404 Not Found")

        for text in ["msg 1", "msg 2"]:
            status, _, _ = self.send_http(
                "POST",
                "/channels/send",
                json.dumps({"channel_name": "general", "content": text}),
                cookie=cookie,
            )
            self.assertEqual(status, "HTTP/1.1 200 OK")

        status, _, body = self.send_http(
            "GET",
            "/channels/messages",
            json.dumps({"channel_name": "general"}),
            cookie=cookie,
        )
        self.assertEqual(status, "HTTP/1.1 200 OK")
        data = json.loads(body.decode("utf-8"))
        self.assertEqual(data["count"], 2)
        self.assertEqual(
            [m["content"] for m in data["messages"]], ["msg 1", "msg 2"]
        )

    def test_chat_ui_404_when_missing_and_200_when_present(self):
        """GET /chat returns 404 when chat.html is missing and 200 text/html when present."""
        with patch("apps.channels.load_ui_html", return_value=None):
            status, hdrs, _ = self.send_http("GET", "/chat")
        self.assertEqual(status, "HTTP/1.1 404 Not Found")
        self.assertEqual(hdrs["content-type"], "text/html; charset=utf-8")

        status, hdrs, body = self.send_http("GET", "/chat")
        self.assertEqual(status, "HTTP/1.1 200 OK")
        self.assertEqual(hdrs["content-type"], "text/html; charset=utf-8")
        self.assertEqual(int(hdrs["content-length"]), len(body))
        self.assertIn("StreapRous Hybrid Chat", body.decode("utf-8"))

    def test_get_channel_messages_via_header_and_logout_revokes_session(self):
        """GET /channels/messages accepts X-Channel-Name and POST /logout revokes cookie."""
        cookie = self.login_and_get_cookie("alice")
        status, _, _ = self.send_http(
            "POST",
            "/channels/create",
            json.dumps({"channel_name": "room1"}),
            cookie=cookie,
        )
        self.assertEqual(status, "HTTP/1.1 201 Created")

        status, _, _ = self.send_http(
            "POST",
            "/channels/send",
            json.dumps({"channel_name": "room1", "content": "hello room1"}),
            cookie=cookie,
        )
        self.assertEqual(status, "HTTP/1.1 200 OK")

        status, _, body = self.send_http(
            "GET",
            "/channels/messages",
            cookie=cookie,
            extra_headers={"X-Channel-Name": "room1"},
        )
        self.assertEqual(status, "HTTP/1.1 200 OK")
        data = json.loads(body.decode("utf-8"))
        self.assertEqual(data["channel"], "room1")
        self.assertEqual(data["messages"][0]["content"], "hello room1")

        status, _, _ = self.send_http("POST", "/logout", cookie=cookie)
        self.assertEqual(status, "HTTP/1.1 200 OK")

        status, _, _ = self.send_http("GET", "/channels", cookie=cookie)
        self.assertEqual(status, "HTTP/1.1 401 Unauthorized")

    def test_teacher_routes_echo_and_async_hello_through_http_adapter(self):
        """Original /echo and async /hello return valid HTTP/1.1 responses."""
        status, hdrs, body = self.send_http(
            "POST", "/echo", json.dumps({"ping": 1})
        )
        self.assertEqual(status, "HTTP/1.1 200 OK")
        self.assertEqual(int(hdrs["content-length"]), len(body))
        self.assertEqual(json.loads(body.decode("utf-8")), {"received": {"ping": 1}})

        status, _, body = self.send_http("PUT", "/hello")
        self.assertEqual(status, "HTTP/1.1 200 OK")
        self.assertEqual(json.loads(body.decode("utf-8"))["name"], "Alice")


if __name__ == "__main__":
    unittest.main()
