#
# Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM.
# All rights reserved.
# This file is part of the CO3093/CO3094 course.
#
# StreapRous release
#
# The authors hereby grant to Licensee personal permission to use
# and modify the Licensed Source Code for the sole purpose of studying
# while attending the course
#

"""
daemon.request
~~~~~~~~~~~~~~~~~

This module provides a Request object to manage and persist
request settings (cookies, auth, proxies).
"""
from .dictionary import CaseInsensitiveDict
from http.cookies import CookieError, SimpleCookie

class Request():
    """Represent a parsed HTTP request with headers, cookies, body, and route hook.

    Instances are generated from a "class" `Request <Request>` object, and
    should not be instantiated manually; doing so may produce undesirable
    effects.

    Usage::

      >>> import deamon.request
      >>> req = request.Request()
      ## Incoming message obtain aka. incoming_msg
      >>> r = req.prepare(incoming_msg)
      >>> r
      <Request>
    """
    __attrs__ = [
        "method",
        "url",
        "headers",
        "body",
        "_raw_headers",
        "_raw_body",
        "reason",
        "cookies",
        "body",
        "routes",
        "hook",
    ]

    def __init__(self):
        #: HTTP verb to send to the server.
        self.method = None
        #: HTTP URL to send the request to.
        self.url = None
        #: dictionary of HTTP headers.
        self.headers = None
        #: HTTP path
        self.path = None
        # The cookies set used to create Cookie header
        self.cookies = None
        #: request body to send to the server.
        self.body = None
        # The raw header
        self._raw_headers = None
        #: The raw body
        self._raw_body = None
        #: Routes
        self.routes = {}
        #: Hook point for routed mapped-path
        self.hook = None

    def extract_request_line(self, request):
        """Parse the HTTP request line into (method, path, version)."""
        try:
            lines = request.splitlines()
            first_line = lines[0]
            method, path, version = first_line.split()

            if path == '/':
                path = '/index.html'
        except (IndexError, ValueError) as exc:
            raise ValueError("Invalid HTTP request line") from exc

        return method, path, version

    def prepare_headers(self, request):
        """Prepares the given HTTP headers."""
        lines = request.split('\r\n')
        headers = {}
        for line in lines[1:]:
            if ': ' in line:
                key, val = line.split(': ', 1)
                headers[key.lower()] = val
        return headers

    def fetch_headers_body(self, request):
        """Prepares the given HTTP headers."""
        # Split request into header section and body section
        parts = request.split("\r\n\r\n", 1)  # split once at blank line

        _headers = parts[0]
        _body = parts[1] if len(parts) > 1 else ""
        return _headers, _body

    def prepare(self, request, routes=None):
        """Prepares the entire request with the given parameters."""

        # Prepare the request line from the request header
        self.method, self.path, self.version = self.extract_request_line(request)
        print("[Request] {} path {} version {}".format(self.method, self.path, self.version))

        self._raw_headers, self._raw_body = self.fetch_headers_body(request)
        self.headers = CaseInsensitiveDict(self.prepare_headers(self._raw_headers))
        self.body = self._raw_body

        #
        # @bksysnet Preapring the webapp hook with StreapRous instance
        # The default behaviour with HTTP server is empty routed
        #
        self.routes = routes if routes is not None else {}
        route_path = self.path.split("?", 1)[0] if self.path else None
        if route_path and route_path != "/":
            route_path = route_path.rstrip("/") or "/"
        self.hook = self.routes.get((self.method, route_path))
        if self.hook is not None:
            print("[Request] Routing METHOD {} path {}".format(self.method, route_path))

        cookies = self.headers.get('cookie', '')
        parsed_cookies = SimpleCookie()
        try:
            parsed_cookies.load(cookies)
        except CookieError:
            parsed_cookies = SimpleCookie()
        self.cookies = {key: morsel.value for key, morsel in parsed_cookies.items()}

        return

    def prepare_body(self, data, files, json=None):
        """Prepare the request body and update Content-Length."""
        self.prepare_content_length(self.body)
        self.body = data
        return

    def prepare_content_length(self, body):
        """Set the Content-Length header for the request body."""
        self.headers["Content-Length"] = str(len(body or ""))
        return

    def prepare_auth(self, auth, url=""):
        """Attach authentication metadata to the request."""
        self.auth = auth
        return

    def prepare_cookies(self, cookies):
        """Set the raw Cookie header on the request."""
        self.headers["Cookie"] = cookies
