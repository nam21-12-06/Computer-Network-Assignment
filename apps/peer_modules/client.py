"""HTTP client for communicating with the central tracker."""

import asyncio
import base64
from functools import partial
import json
from typing import Optional
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


class TrackerClientError(Exception):
    """Raised when the tracker returns an error or cannot be reached."""

    def __init__(self, message: str, status: Optional[int] = None):
        super().__init__(message)
        self.status = status


class TrackerClient:
    """HTTP client offloaded to a worker thread so it never blocks the asyncio event loop."""

    def __init__(self, base_url: str, timeout: float = 5.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.cookie = None

    def _capture_cookie(self, headers) -> None:
        raw_cookie = headers.get("Set-Cookie") if headers else None
        if not raw_cookie:
            return
        pair = raw_cookie.split(";", 1)[0].strip()
        if "=" not in pair:
            return
        key, val = pair.split("=", 1)
        if key.strip() == "session_id":
            self.cookie = pair if val.strip() else None

    def _post(self, path: str, payload: dict, extra_headers: Optional[dict] = None) -> dict:
        headers = {"Content-Type": "application/json"}
        if self.cookie:
            headers["Cookie"] = self.cookie
        if extra_headers:
            headers.update(extra_headers)
        body_bytes = json.dumps(payload).encode("utf-8") if payload is not None else b""
        request = Request(
            self.base_url + path,
            data=body_bytes,
            headers=headers,
            method="POST",
        )
        try:
            with urlopen(request, timeout=self.timeout) as response:
                self._capture_cookie(response.headers)
                return json.loads(response.read().decode("utf-8"))
        except HTTPError as error:
            detail = error.read().decode("utf-8", errors="replace")
            if error.code == 401 and path != "/login":
                detail = (
                    "Session is invalid or expired. "
                    "Please log out and log in again."
                )
            raise TrackerClientError(detail, error.code) from error
        except (OSError, URLError, ValueError) as error:
            raise TrackerClientError(str(error)) from error

    async def post(self, path: str, payload: dict, extra_headers: Optional[dict] = None) -> dict:
        """Send an asynchronous HTTP POST request to the tracker."""
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(
            None, partial(self._post, path, payload, extra_headers)
        )

    async def login(self, username: str, password: str) -> dict:
        """Authenticate against the tracker using HTTP Basic Auth."""
        raw = "{}:{}".format(username, password).encode("utf-8")
        token = base64.b64encode(raw).decode("ascii")
        return await self.post(
            "/login", None, extra_headers={"Authorization": "Basic " + token}
        )

    async def logout(self) -> dict:
        """Revoke the active tracker session and clear the stored cookie."""
        try:
            return await self.post("/logout", {})
        finally:
            self.cookie = None
