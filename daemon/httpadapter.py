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
daemon.httpadapter
~~~~~~~~~~~~~~~~~

This module provides a http adapter object to manage and persist
http settings (headers, bodies). The adapter supports both
raw URL paths and RESTful route definitions, and integrates with
Request and Response objects to handle client-server communication.
"""

from .request import Request
from .response import Response
from .dictionary import CaseInsensitiveDict
from .http_protocol import extract_cookies as parse_cookie_header
from .http_protocol import format_hook_response
from .route_helpers import RouteHelpers

import asyncio
import inspect
import time

# Import streaprous raw connection functions
from streaprous_socket.streaprous_raw_connection import (
    run_conn_recv,
    run_conn_send,
    close_connection
)

class HttpAdapter(RouteHelpers):
    """Manage client HTTP connections and route dispatch.

    The `HttpAdapter` class encapsulates the logic for receiving HTTP requests,
    dispatching them to appropriate route handlers, and constructing responses.
    It supports RESTful routing via hooks and integrates with :class:`Request <Request>`
    and :class:`Response <Response>` objects for full request lifecycle management.

    Attributes:
        ip (str): IP address of the client.
        port (int): Port number of the client.
        conn (socket): Active socket connection.
        connaddr (tuple): Address of the connected client.
        routes (dict): Mapping of route paths to handler functions.
        request (Request): Request object for parsing incoming data.
        response (Response): Response object for building and sending replies.
        conn_info (conn_struct): streaprous connection info for raw socket.
        raw_socket (socket): Raw socket for streaprous communication.
    """

    __attrs__ = [
        "ip",
        "port",
        "conn",
        "connaddr",
        "routes",
        "request",
        "response",
        "conn_info",
        "raw_socket",
    ]

    def __init__(self, ip, port, conn, connaddr, routes):
        """
        Initialize a new HttpAdapter instance.

        :param ip (str): IP address of the client.
        :param port (int): Port number of the client.
        :param conn (socket): Active socket connection.
        :param connaddr (tuple): Address of the connected client.
        :param routes (dict): Mapping of route paths to handler functions.
        """

        #: IP address.
        self.ip = ip
        #: Port.
        self.port = port
        #: Connection
        self.conn = conn
        #: Conndection address
        self.connaddr = connaddr
        #: Routes
        self.routes = routes
        #: Request
        self.request = Request()
        #: Response
        self.response = Response()
        #: streaprous connection info
        self.conn_info = None
        #: raw socket for streaprous communication
        self.raw_socket = None

    def _dispatch_request(self, req, resp):
        """Invoke the matched WebApp route hook or fall back to static Response."""
        if req.hook:
            headers = CaseInsensitiveDict(self._route_headers(req))
            kwargs = {"headers": headers, "body": req.body or ""}
            if "cookies" in inspect.signature(req.hook).parameters:
                kwargs["cookies"] = req.cookies
            if inspect.iscoroutinefunction(req.hook):
                loop = asyncio.new_event_loop()
                try:
                    result = loop.run_until_complete(req.hook(**kwargs))
                finally:
                    loop.close()
            else:
                result = req.hook(**kwargs)
            if isinstance(result, tuple):
                if len(result) == 2:
                    return self._serialize_hook_response(result)
                if len(result) == 3 and isinstance(result[1], int):
                    if isinstance(result[0], (dict, list)):
                        return self._serialize_hook_response(result)
                    content, resp.status_code, resp.headers = result
                    return resp.build_response(req, envelop_content=content)
            return format_hook_response(result)
        return resp.build_response(req)

    def handle_client(self, conn, addr, routes):
        """
        Handle an incoming client connection.

        This method reads the request from the socket, prepares the request object,
        invokes the appropriate route handler if available, builds the response,
        and sends it back to the client.

        :param conn (socket): The client socket connection.
        :param addr (tuple): The client's address.
        :param routes (dict): The route mapping for dispatching requests.
        """

        # Connection handler.
        self.conn = conn
        # Connection address.
        self.connaddr = addr
        # Request handler
        req = self.request
        # Response handler
        resp = self.response

        # Handle the request
        msg = conn.recv(1024).decode()
        req.prepare(msg, routes)
        print("[HttpAdapter] Invoke handle_client connection {}".format(addr))

        # Handle request hook
        response = b""
        try:
            response = self._dispatch_request(req, resp)
        except Exception as e:
            print("[HttpAdapter] Error building response: {}".format(e))
            response = b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n"

        #print("[HttpAdapter] Response content {}".format(response))
        conn.sendall(response)
        conn.close()

    @staticmethod
    def _recv_raw_http_request(raw_socket, conn_info, timeout=5.0):
        """Read HTTP headers and full Content-Length body across TCP segments."""
        buf = bytearray()
        deadline = time.monotonic() + timeout
        while True:
            sep = buf.find(b"\r\n\r\n")
            if sep != -1:
                content_length = 0
                for line in buf[:sep].decode("iso-8859-1").split("\r\n")[1:]:
                    if line.lower().startswith("content-length:"):
                        content_length = int(line.split(":", 1)[1].strip())
                        if content_length < 0:
                            raise ValueError("negative Content-Length")
                        break
                if len(buf) - (sep + 4) >= content_length:
                    return bytes(buf[:sep + 4 + content_length])
            remaining = deadline - time.monotonic()
            chunk = run_conn_recv(raw_socket, conn_info, timeout=remaining) if remaining > 0 else b""
            if not chunk:
                if buf:
                    raise ValueError("incomplete HTTP request")
                return b""
            buf.extend(chunk)

    def handle_client_raw(self, raw_socket, conn_info, routes):
        """
        Handle an incoming client connection using streaprous raw connection.

        This method reads the request from the raw socket, prepares the request object,
        invokes the appropriate route handler if available, builds the response,
        and sends it back to the client using raw sockets.

        :param raw_socket (socket): The raw socket for communication.
        :param conn_info (conn_struct): The connection info for the client.
        :param routes (dict): The route mapping for dispatching requests.
        """
        # Request handler
        req = self.request
        # Response handler
        resp = self.response

        print(
            "[HttpAdapter] Invoke handle_client_raw for {}:{}".format(
                conn_info.client_ip, conn_info.client_port
            )
        )

        try:
            try:
                data = self._recv_raw_http_request(raw_socket, conn_info)
                if not data:
                    print("[HttpAdapter] No data received or connection closed")
                    return
                req.prepare(data.decode("utf-8"), routes)
            except ValueError as exc:
                print("[HttpAdapter] Invalid request: {}".format(exc))
                response = (
                    b"HTTP/1.1 400 Bad Request\r\n"
                    b"Content-Length: 0\r\n"
                    b"Connection: close\r\n\r\n"
                )
            else:
                try:
                    response = self._dispatch_request(req, resp)
                except Exception as exc:
                    print("[HttpAdapter] Error building response: {}".format(exc))
                    response = b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n"

            response = response if isinstance(response, bytes) else response.encode("utf-8")
            print("[HttpAdapter] HTTP Response ({} bytes)".format(len(response)))
            run_conn_send(raw_socket, conn_info, response)
        except OSError as exc:
            print("[HttpAdapter] Raw connection failed: {}".format(exc))
        finally:
            try:
                close_connection(raw_socket, conn_info)
            except OSError as exc:
                print("[HttpAdapter] Raw connection close failed: {}".format(exc))

    async def handle_client_coroutine(self, reader, writer):
        """
        Handle an incoming client connection using stream reader writer asynchronously.

        This method reads the request from the socket, prepares the request object,
        invokes the appropriate route handler if available, builds the response,
        and sends it back to the client.

        :param conn (socket): The client socket connection.
        :param addr (tuple): The client's address.
        :param routes (dict): The route mapping for dispatching requests.
        """
        # Request handler
        req = self.request
        # Response handler
        resp = self.response

        addr = writer.get_extra_info("peername")
        print("[HttpAdapter] Invoke handle_client_coroutine connection {}".format(addr))

        # TODO Handle the request asynchronously
        msg = await reader.read(1024)


        req.prepare(msg.decode("utf-8"), routes={})

        # Handle request hook
        if req.hook:
            if inspect.iscoroutinefunction(req.hook):
                result = await req.hook(headers=req.headers, body=req.body)
            else:
                result = req.hook(headers=req.headers, body=req.body)
            response = format_hook_response(result)
        else:
            response = resp.build_response(req)

        # Send all the response asynchronously
        writer.write(response)
        await writer.drain()

    def extract_cookies(self, req, resp):
        """
        Build cookies from the :class:`Request <Request>` headers.

        :param req:(Request) The :class:`Request <Request>` object.
        :param resp: (Response) The res:class:`Response <Response>` object.
        :rtype: cookies - A dictionary of cookie key-value pairs.
        """
        return parse_cookie_header(getattr(req, "headers", None))

    def build_response(self, req, resp):
        """Build a :class:`Response <Response>` object.

        :param req: The :class:`Request <Request>` used to generate the response.
        :param resp: The response object.
        :rtype: Response
        """
        response = Response()

        # Set encoding.
        setattr(response, "encoding", "utf-8")
        setattr(response, "raw", resp)
        setattr(response, "reason", getattr(resp, "reason", None))

        if isinstance(req.url, bytes):
            setattr(response, "url", req.url.decode("utf-8"))
        else:
            setattr(response, "url", req.url)

        # Add new cookies from the server.
        response.cookies = CaseInsensitiveDict(self.extract_cookies(req, resp))

        # Give the Response some context.
        setattr(response, "request", req)
        setattr(response, "connection", self)

        return response

    def build_json_response(self, req, resp):
        """Build a :class:`Response <Response>` object from JSON data.

        :param req: The :class:`Request <Request>` used to generate the response.
        :param resp: The response object.
        :rtype: Response
        """
        response = Response(req)

        # Set encoding.
        setattr(response, "raw", resp)

        if isinstance(req.url, bytes):
            setattr(response, "url", req.url.decode("utf-8"))
        else:
            setattr(response, "url", req.url)

        # Give the Response some context.
        setattr(response, "request", req)
        setattr(response, "connection", self)

        return response


    # def get_connection(self, url, proxies=None):
        # """Returns a url connection for the given URL.

        # :param url: The URL to connect to.
        # :param proxies: (optional) A Requests-style dictionary of proxies used on this request.
        # :rtype: int
        # """

        # proxy = select_proxy(url, proxies)

        # if proxy:
            # proxy = prepend_scheme_if_needed(proxy, "http")
            # proxy_url = parse_url(proxy)
            # if not proxy_url.host:
                # raise InvalidProxyURL(
                    # "Please check proxy URL. It is malformed "
                    # "and could be missing the host."
                # )
            # proxy_manager = self.proxy_manager_for(proxy)
            # conn = proxy_manager.connection_from_url(url)
        # else:
            # # Only scheme should be lower case
            # parsed = urlparse(url)
            # url = parsed.geturl()
            # conn = self.poolmanager.connection_from_url(url)

        # return conn


    def add_headers(self, request):
        """
        Add headers to the request.

        This method is intended to be overridden by subclasses to inject
        custom headers. It does nothing by default.


        :param request: :class:`Request <Request>` to add headers to.
        """
        pass

    def build_proxy_headers(self, proxy):
        """Return headers to attach to requests sent through a proxy.

        :param proxy: The url of the proxy being used for this request.
        :rtype: dict
        """
        headers = {}
        #
        # TODO: build your authentication here
        #       username, password =...
        # we provide dummy auth here
        #
        username, password = ("user1", "password")

        if username:
            headers["Proxy-Authorization"] = (username, password)

        return headers
