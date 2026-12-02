"""Asynchronous HTTP listener using StreapRous routes (Python 3.6+)."""

import asyncio
from contextlib import suppress

from daemon.httpadapter import HttpAdapter

MAX_BODY = 1024 * 1024


class TrackerServer:
    """Asynchronous TCP HTTP server dispatching requests to StreapRous routes."""

    def __init__(self, app, tracker, host, port):
        self.app, self.tracker = app, tracker
        self.host, self.port = host, port
        self.server = None
        self.tasks = set()

    def _accept(self, reader, writer):
        task = asyncio.ensure_future(self._handle(reader, writer))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def start(self):
        """Start listening for HTTP connections and launch peer TTL cleanup."""
        self.server = await asyncio.start_server(self._accept, self.host, self.port)
        self.port = self.server.sockets[0].getsockname()[1]
        self._cleaner = asyncio.ensure_future(self._cleanup())

    async def _cleanup(self):
        while True:
            await asyncio.sleep(1)
            self.tracker.cleanup_expired_peers()

    async def _handle(self, reader, writer):
        adapter = HttpAdapter(self.host, self.port, None,
                              writer.get_extra_info("peername"), self.app.routes)
        try:
            # An HTTP request may arrive fragmented across multiple TCP segments.
            raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
            headers = adapter.request.prepare_headers(raw.decode("utf-8"))
            if "transfer-encoding" in headers:
                raise ValueError("Transfer-Encoding is not supported")
            size = int(headers.get("content-length", "0"))
            if size < 0 or size > MAX_BODY:
                raise ValueError("body too large")
            body = await asyncio.wait_for(reader.readexactly(size), 5)
            adapter.request.prepare((raw + body).decode("utf-8"), self.app.routes)
            if adapter.request.hook:
                response = adapter._dispatch_request(adapter.request, adapter.response)
            else:
                response = adapter._serialize_hook_response(({"error": "route not found"}, 404))
        except (ValueError, UnicodeError, asyncio.IncompleteReadError,
                asyncio.LimitOverrunError, asyncio.TimeoutError):
            response = adapter._serialize_hook_response(
                ({"error": "invalid or incomplete request"}, 400)
            )
        except Exception:
            response = adapter._serialize_hook_response(({"error": "internal error"}, 500))
        try:
            writer.write(response)
            await writer.drain()
        except OSError:
            pass
        finally:
            writer.close()
            wait_closed = getattr(writer, "wait_closed", None)
            if wait_closed:
                with suppress(OSError):
                    await wait_closed()

    async def close(self):
        """Shut down the HTTP listener and cancel all active tasks."""
        self.server.close()
        await self.server.wait_closed()
        self._cleaner.cancel()
        for task in list(self.tasks):
            task.cancel()
        await asyncio.gather(self._cleaner, *list(self.tasks), return_exceptions=True)


async def serve(app, tracker, host, port):
    """Run the TrackerServer until cancelled."""
    server = TrackerServer(app, tracker, host, port)
    await server.start()
    print("TRACKER_READY {} {}".format(host, server.port), flush=True)
    try:
        await asyncio.Future()
    finally:
        await server.close()
