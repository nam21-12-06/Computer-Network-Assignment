import asyncio
from collections import OrderedDict, namedtuple
import hashlib
import socket
import struct
import uuid

from .security import SECURITY_OVERHEAD, SecurityError, decrypt_payload, encrypt_payload

FILE_META = 0x20
FILE_CHUNK = 0x21
FILE_END = 0x22
FILE_RESULT = 0x23
FILE_ACK = 0x24

CHUNK_SIZE = 1024
MAX_FILE_SIZE = 8 * 1024 * 1024
MAX_NAME_BYTES = 255
MAX_ATTEMPTS = 5
RECEIVE_IDLE_SECONDS = 60
MAX_INCOMING = 4
MAX_DOWNLOADS = 8

HEADER = struct.Struct("!B16s")
META = struct.Struct("!QHI32s")
CHUNK_INDEX = struct.Struct("!I")
ACK = struct.Struct("!BI")
MAX_DATAGRAM = HEADER.size + CHUNK_INDEX.size + CHUNK_SIZE + SECURITY_OVERHEAD
RESULT_OK = bytes([1])
RESULT_FAILED = bytes([0])

FileInfo = namedtuple("FileInfo", "name size chunk_size chunk_count digest")


class FileTransferError(Exception):
    pass


class IncomingFile:
    def __init__(self, info, now):
        self.info = info
        self.chunks = {}
        self.received = 0
        self.last_seen = now


def _filename_bytes(filename):
    encoded = filename.encode("utf-8")
    if (
        not 1 <= len(encoded) <= MAX_NAME_BYTES
        or filename in (".", "..")
        or any(c in filename for c in ("/", "\\"))
        or any(ord(c) < 32 or ord(c) == 127 for c in filename)
    ):
        raise ValueError("Invalid file name")
    return encoded


class FileTransfer(asyncio.DatagramProtocol):
    def __init__(self, key, publish=None, ack_timeout=1.0):
        self.key = key
        self.publish = publish
        self.ack_timeout = ack_timeout
        self.transport = None
        self.incoming = {}
        self.downloads = OrderedDict()
        self.results = OrderedDict()
        self.sending = False
        self.reply = None

    async def start(self, host, port):
        loop = asyncio.get_event_loop()
        await loop.create_datagram_endpoint(
            lambda: self, local_addr=(host, port), family=socket.AF_INET
        )
        return self.transport.get_extra_info("sockname")[1]

    def close(self):
        transport = self.transport
        if transport is not None:
            self.transport = None
            transport.close()
        self.incoming.clear()
        self.downloads.clear()
        self.results.clear()

    def connection_made(self, transport):
        self.transport = transport

    def connection_lost(self, exc):
        self.transport = None
        if self.reply is not None:
            future = self.reply[-1]
            if not future.done():
                future.set_exception(FileTransferError("UDP listener closed"))

    def get_received_file(self, transfer_id):
        return self.downloads.get(transfer_id)

    def _packet(self, kind, transfer_id, body):
        header = HEADER.pack(kind, transfer_id)
        return header + encrypt_payload(body, self.key, aad=header)

    def _send_reply(self, address, kind, transfer_id, body):
        if self.transport is not None:
            try:
                self.transport.sendto(self._packet(kind, transfer_id, body), address)
            except OSError:
                pass

    async def _exchange(self, address, kind, transfer_id, body, reply_kind, reply_body):
        packet = self._packet(kind, transfer_id, body)
        future = asyncio.get_event_loop().create_future()
        self.reply = (address, transfer_id, reply_kind, reply_body, future)
        delay = self.ack_timeout
        try:
            for _ in range(MAX_ATTEMPTS):
                if future.done():
                    return future.result()
                if self.transport is None:
                    raise FileTransferError("UDP listener closed")
                try:
                    self.transport.sendto(packet, address)
                except OSError as error:
                    raise FileTransferError("Could not send the UDP packet") from error
                done, _ = await asyncio.wait((future,), timeout=delay)
                if done:
                    return future.result()
                delay *= 2
            if future.done():
                return future.result()
            raise FileTransferError("Peer did not acknowledge packet 0x{:02x}".format(kind))
        finally:
            self.reply = None
            if not future.done():
                future.cancel()

    async def send(self, address, filename, data, peer_id):
        if self.transport is None:
            raise FileTransferError("UDP listener closed")
        if self.sending:
            raise FileTransferError("Another file is being sent")
        name_bytes = _filename_bytes(filename)
        size = len(data)
        if size > MAX_FILE_SIZE:
            raise ValueError("File exceeds the 8 MiB limit")
        count = (size + CHUNK_SIZE - 1) // CHUNK_SIZE
        digest = hashlib.sha256(data).digest()
        meta = META.pack(size, CHUNK_SIZE, count, digest) + name_bytes
        transfer_id = uuid.uuid4().bytes
        percent = 0
        self.sending = True
        try:
            self._report(transfer_id, filename, peer_id, "OUT", 0, "Sending")
            await self._exchange(
                address, FILE_META, transfer_id, meta, FILE_ACK, ACK.pack(FILE_META, 0)
            )
            for index, start in enumerate(range(0, size, CHUNK_SIZE)):
                chunk = data[start:start + CHUNK_SIZE]
                await self._exchange(
                    address, FILE_CHUNK, transfer_id, CHUNK_INDEX.pack(index) + chunk,
                    FILE_ACK, ACK.pack(FILE_CHUNK, index),
                )
                progress = min(99, 100 * (start + len(chunk)) // size)
                if progress != percent:
                    percent = progress
                    self._report(transfer_id, filename, peer_id, "OUT", percent, "Sending")
            result = await self._exchange(
                address, FILE_END, transfer_id, b"", FILE_RESULT, None
            )
            if result != RESULT_OK:
                raise FileTransferError("Receiver could not verify the file")
            self._report(transfer_id, filename, peer_id, "OUT", 100, "Sent")
            return transfer_id.hex()
        except FileTransferError:
            self._report(transfer_id, filename, peer_id, "OUT", percent, "Failed")
            raise
        finally:
            self.sending = False

    def datagram_received(self, packet, address):
        if not HEADER.size + SECURITY_OVERHEAD <= len(packet) <= MAX_DATAGRAM:
            return
        header = packet[:HEADER.size]
        kind, transfer_id = HEADER.unpack(header)
        try:
            body = decrypt_payload(packet[HEADER.size:], self.key, aad=header)
        except SecurityError:
            return

        if kind in (FILE_ACK, FILE_RESULT):
            self._accept_reply(address, transfer_id, kind, body)
        elif kind == FILE_META:
            self._receive_meta(address, transfer_id, body)
        elif kind == FILE_CHUNK:
            self._receive_chunk(address, transfer_id, body)
        elif kind == FILE_END and body == b"":
            self._receive_end(address, transfer_id)

    def _accept_reply(self, address, transfer_id, kind, body):
        if self.reply is None:
            return
        peer, expected_id, reply_kind, reply_body, future = self.reply
        if (address, transfer_id, kind) != (peer, expected_id, reply_kind):
            return
        if kind == FILE_RESULT:
            if body not in (RESULT_OK, RESULT_FAILED):
                return
        elif body != reply_body:
            return
        if not future.done():
            future.set_result(body)

    def _receive_meta(self, address, transfer_id, body):
        if not META.size < len(body) <= META.size + MAX_NAME_BYTES:
            return
        size, chunk_size, count, digest = META.unpack_from(body)
        if size > MAX_FILE_SIZE or chunk_size != CHUNK_SIZE:
            return
        if count != (size + chunk_size - 1) // chunk_size:
            return
        try:
            filename = body[META.size:].decode("utf-8")
            _filename_bytes(filename)
        except ValueError:
            return

        now = asyncio.get_event_loop().time()
        for key, incoming in list(self.incoming.items()):
            if now - incoming.last_seen > RECEIVE_IDLE_SECONDS:
                del self.incoming[key]
        key = (address, transfer_id)
        if key in self.results:
            return
        info = FileInfo(filename, size, chunk_size, count, digest)
        incoming = self.incoming.get(key)
        if incoming is None:
            if len(self.incoming) >= MAX_INCOMING:
                return
            incoming = self.incoming[key] = IncomingFile(info, now)
        elif incoming.info != info:
            return
        incoming.last_seen = now
        self._send_reply(address, FILE_ACK, transfer_id, ACK.pack(FILE_META, 0))

    def _receive_chunk(self, address, transfer_id, body):
        incoming = self.incoming.get((address, transfer_id))
        if incoming is None or len(body) <= CHUNK_INDEX.size:
            return
        index, = CHUNK_INDEX.unpack_from(body)
        info = incoming.info
        if index >= info.chunk_count:
            return
        chunk = body[CHUNK_INDEX.size:]
        if len(chunk) != min(info.chunk_size, info.size - index * info.chunk_size):
            return
        incoming.last_seen = asyncio.get_event_loop().time()
        if index not in incoming.chunks:
            previous = min(99, 100 * incoming.received // info.size)
            incoming.chunks[index] = chunk
            incoming.received += len(chunk)
            percent = min(99, 100 * incoming.received // info.size)
            if percent != previous:
                self._report(transfer_id, info.name, address[0], "IN", percent, "Receiving")
        self._send_reply(address, FILE_ACK, transfer_id, ACK.pack(FILE_CHUNK, index))

    def _receive_end(self, address, transfer_id):
        key = (address, transfer_id)
        result = self.results.get(key)
        if result is not None:
            self._send_reply(address, FILE_RESULT, transfer_id, result)
            return

        result = RESULT_FAILED
        incoming = self.incoming.pop(key, None)
        if incoming is not None:
            info = incoming.info
            if len(incoming.chunks) == info.chunk_count:
                data = b"".join(incoming.chunks[i] for i in range(info.chunk_count))
                if len(data) == info.size and hashlib.sha256(data).digest() == info.digest:
                    result = RESULT_OK
                    self.downloads[transfer_id.hex()] = (info.name, data)
                    if len(self.downloads) > MAX_DOWNLOADS:
                        self.downloads.popitem(last=False)
            if result == RESULT_OK:
                self._report(transfer_id, info.name, address[0], "IN", 100, "Completed")
            else:
                self._report(transfer_id, info.name, address[0], "IN", 0, "Failed")
        self.results[key] = result
        if len(self.results) > 4 * MAX_DOWNLOADS:
            self.results.popitem(last=False)
        self._send_reply(address, FILE_RESULT, transfer_id, result)

    def _report(self, transfer_id, filename, peer_id, direction, percent, status):
        if self.publish is None:
            return
        payload = {
            "transfer_id": transfer_id.hex(), "filename": filename, "peer_id": peer_id,
            "direction": direction, "percent": percent, "status": status,
        }
        event = "file_progress"
        if direction == "IN" and status == "Completed":
            event = "file_received"
            payload["download_url"] = "/api/files/download?id=" + transfer_id.hex()
        self.publish(event, payload)
