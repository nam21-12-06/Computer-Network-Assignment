"""Lightweight asyncio HTTP server exposing a Peer's local Web UI and REST API."""

import asyncio
import base64
import binascii
from contextlib import suppress
import json
import os
from typing import Optional
from urllib.parse import parse_qs

from apps.peer_modules.client import TrackerClientError
from apps.peer_modules.messaging_bridge import HybridPeerApp
from daemon.http_protocol import build_html_response, build_json_response
from daemon.request import Request
from modules.p2p.messaging.models import ProtocolError
from modules.p2p.messaging.service import ChannelAccessDenied, PeerUnavailable

MAX_BODY = 16 * 1024 * 1024
WWW_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "www"
)


class PeerWebUIServer:
    """Local HTTP UI controller for a single HybridPeerApp (Python 3.6+ stdlib)."""

    def __init__(self, app: HybridPeerApp, host: str = "0.0.0.0", port: int = 8100) -> None:
        self.app = app
        self.host = host
        self.port = port
        self.server = None
        self.tasks = set()

    def _accept(self, reader, writer) -> None:
        task = asyncio.ensure_future(self._handle(reader, writer))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def start(self) -> None:
        """Start the local asyncio HTTP server for the peer Web UI."""
        self.server = await asyncio.start_server(self._accept, self.host, self.port)
        self.port = self.server.sockets[0].getsockname()[1]

    async def close(self) -> None:
        """Stop the local HTTP server and cancel in-flight requests."""
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()
            self.server = None
        for task in list(self.tasks):
            task.cancel()
        if self.tasks:
            await asyncio.gather(*list(self.tasks), return_exceptions=True)

    @staticmethod
    def _load_html(filename: str) -> Optional[str]:
        path = os.path.join(WWW_DIR, os.path.basename(filename))
        if not os.path.isfile(path):
            return None
        with open(path, "r", encoding="utf-8") as fh:
            return fh.read()

    @staticmethod
    def _parse_json(body: str) -> dict:
        if not body or not body.strip():
            return {}
        data = json.loads(body)
        if not isinstance(data, dict):
            raise ValueError("JSON body must be an object")
        return data

    async def _dispatch(self, req: Request) -> bytes:
        raw_path = (req.path or "/").split("?", 1)[0]
        path = raw_path.rstrip("/") or "/"
        method = (req.method or "GET").upper()
        headers = req.headers or {}

        if method == "GET" and path in ("/", "/index.html", "/chat", "/chat.html"):
            html = self._load_html("chat.html")
            if html is None:
                return build_html_response(404, "Not Found", "<h1>chat.html missing</h1>")
            return build_html_response(200, "OK", html)

        if method == "GET" and path == "/api/state":
            return build_json_response(200, "OK", self.app.status_dict())

        if method == "POST" and path == "/api/login":
            data = self._parse_json(req.body or "")
            username = str(data.get("username", "")).strip()
            password = str(data.get("password", ""))
            if not username or not password:
                return build_json_response(
                    400, "Bad Request", {"error": "Username and password are required."}
                )
            res = await self.app.login(username, password)
            return build_json_response(200, "OK", res)

        if method == "POST" and path == "/api/logout":
            res = await self.app.logout()
            return build_json_response(200, "OK", res)

        if method == "GET" and path == "/api/peers":
            peers = await self.app.refresh_peers()
            return build_json_response(200, "OK", {"peers": peers, "count": len(peers)})

        if method == "POST" and path == "/api/peers/connect":
            data = self._parse_json(req.body or "")
            target = str(data.get("target_peer_id", "")).strip()
            if not target:
                return build_json_response(
                    400, "Bad Request", {"error": "Missing target_peer_id."}
                )
            res = await self.app.connect_peer(target)
            return build_json_response(200, "OK", res)

        if method == "POST" and path == "/api/peers/disconnect":
            data = self._parse_json(req.body or "")
            target = str(data.get("target_peer_id", "")).strip()
            if not target:
                return build_json_response(
                    400, "Bad Request", {"error": "Missing target_peer_id."}
                )
            res = await self.app.disconnect_peer(target)
            return build_json_response(200, "OK", res)

        if method == "GET" and path == "/api/channels":
            channels = await self.app.refresh_channels()
            return build_json_response(200, "OK", {"channels": channels})

        if method == "POST" and path == "/api/channels/create":
            data = self._parse_json(req.body or "")
            name = str(data.get("name", "")).strip()
            if not name:
                return build_json_response(400, "Bad Request", {"error": "Missing channel name."})
            ch = await self.app.create_channel(name)
            return build_json_response(201, "Created", {"channel": ch})

        if method == "POST" and path == "/api/channels/join":
            data = self._parse_json(req.body or "")
            cid = str(data.get("channel_id", "")).strip()
            if not cid:
                return build_json_response(400, "Bad Request", {"error": "Missing channel_id."})
            ch = await self.app.join_channel(cid)
            return build_json_response(200, "OK", {"channel": ch})

        if method == "POST" and path == "/api/channels/leave":
            data = self._parse_json(req.body or "")
            cid = str(data.get("channel_id", "")).strip()
            if not cid:
                return build_json_response(400, "Bad Request", {"error": "Missing channel_id."})
            ch = await self.app.leave_channel(cid)
            return build_json_response(200, "OK", {"channel": ch})

        if method == "GET" and path == "/api/messages":
            scope = str(headers.get("x-scope", "group")).strip().lower()
            target_id = str(headers.get("x-target-id", "broadcast")).strip()
            messages = self.app.get_history(scope, target_id)
            return build_json_response(
                200,
                "OK",
                {
                    "scope": scope,
                    "target_id": target_id,
                    "messages": messages,
                    "count": len(messages),
                },
            )

        if method == "POST" and path == "/api/messages/send":
            data = self._parse_json(req.body or "")
            scope = str(data.get("scope", "group")).strip().lower()
            target_id = str(data.get("target_id", "broadcast")).strip()
            text = str(data.get("text", "")).strip()
            if not text:
                return build_json_response(
                    400, "Bad Request", {"error": "Message text is required."}
                )
            if scope == "direct":
                if not target_id:
                    return build_json_response(400, "Bad Request", {"error": "Missing target_id."})
                res = await self.app.send_direct(target_id, text)
            else:
                res = await self.app.send_group(text, channel_id=target_id)
            return build_json_response(200, "OK", res)

        if method == "POST" and path == "/api/sync":
            data = self._parse_json(req.body or "")
            target = str(data.get("peer_id", "")).strip()
            if target:
                res = await self.app.sync_with_peer(target)
            else:
                res = await self.app.sync_all()
            return build_json_response(200, "OK", res)

        if method == "GET" and path == "/api/events":
            after_raw = headers.get("x-after-id", "0")
            try:
                after_id = max(0, int(after_raw))
            except ValueError:
                after_id = 0
            events, cursor, expired = self.app.poll_events(after_id=after_id)
            return build_json_response(
                200, "OK", {"events": events, "cursor": cursor, "expired": expired}
            )

        if method == "POST" and path == "/api/files/send":
            data = self._parse_json(req.body or "")
            target = str(data.get("target_peer_id", "")).strip()
            filename = os.path.basename(str(data.get("filename", "")).strip())
            data_b64 = str(data.get("data_b64", "")).strip()
            if not target or not filename or not data_b64:
                return build_json_response(
                    400,
                    "Bad Request",
                    {"error": "target_peer_id, filename, and data_b64 are required."},
                )
            try:
                raw_bytes = base64.b64decode(data_b64.encode("ascii"), validate=True)
            except (binascii.Error, UnicodeEncodeError, ValueError):
                return build_json_response(
                    400, "Bad Request", {"error": "Invalid base64 file payload."}
                )
            send_file = getattr(self.app, "send_file", None)
            if send_file is None:
                return build_json_response(
                    501,
                    "Not Implemented",
                    {"error": "UDP file transfer module is not connected yet."},
                )
            res = await send_file(target, filename, raw_bytes)
            return build_json_response(200, "OK", res)

        if method == "GET" and path == "/api/files/download":
            query = (req.path or "").split("?", 1)[1] if "?" in (req.path or "") else ""
            params = parse_qs(query)
            transfer_id = (
                (params.get("id") or [""])[0].strip()
                or str(headers.get("x-transfer-id", "")).strip()
            )
            if not transfer_id:
                return build_json_response(
                    400, "Bad Request", {"error": "Missing file transfer id."}
                )
            get_file = getattr(self.app, "get_received_file", None)
            if get_file is None:
                return build_json_response(
                    501,
                    "Not Implemented",
                    {"error": "UDP file transfer module is not connected yet."},
                )
            found = get_file(transfer_id)
            if not found:
                return build_json_response(404, "Not Found", {"error": "File not found."})
            fname, raw_bytes = found
            safe_name = os.path.basename(str(fname)).replace('"', "")
            header = (
                "HTTP/1.1 200 OK\r\n"
                "Content-Type: application/octet-stream\r\n"
                "Content-Disposition: attachment; filename=\"{}\"\r\n"
                "Content-Length: {}\r\n"
                "Connection: close\r\n\r\n"
            ).format(safe_name, len(raw_bytes)).encode("utf-8")
            return header + raw_bytes

        return build_json_response(404, "Not Found", {"error": "Endpoint not found"})

    async def _handle(self, reader, writer) -> None:
        req = Request()
        try:
            raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
            headers = req.prepare_headers(raw.decode("utf-8"))
            size = int(headers.get("content-length", "0"))
            if size < 0 or size > MAX_BODY:
                raise ValueError("body too large")
            body = await asyncio.wait_for(reader.readexactly(size), 5)
            req.prepare((raw + body).decode("utf-8"), routes={})
            response = await self._dispatch(req)
        except TrackerClientError as err:
            status = err.status or 502
            try:
                detail = json.loads(str(err))
                msg = detail.get("error", str(err))
            except Exception:
                msg = str(err)
            reason = {400: "Bad Request", 401: "Unauthorized", 403: "Forbidden",
                      404: "Not Found", 409: "Conflict"}.get(status, "Bad Gateway")
            response = build_json_response(status, reason, {"error": msg})
        except (PeerUnavailable, ChannelAccessDenied) as err:
            response = build_json_response(409, "Conflict", {"error": str(err)})
        except (ValueError, ProtocolError, json.JSONDecodeError) as err:
            response = build_json_response(400, "Bad Request", {"error": str(err)})
        except RuntimeError as err:
            response = build_json_response(401, "Unauthorized", {"error": str(err)})
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, asyncio.TimeoutError):
            response = build_json_response(400, "Bad Request", {"error": "Incomplete request"})
        except Exception as err:
            response = build_json_response(500, "Internal Server Error", {"error": str(err)})

        try:
            writer.write(response)
            await writer.drain()
        except OSError:
            pass
        finally:
            writer.close()
            wait_closed = getattr(writer, "wait_closed", None)
            if wait_closed is not None:
                with suppress(OSError):
                    await wait_closed()
