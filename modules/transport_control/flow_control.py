RCV_BUFFER = 65535
MAX_WINDOW = 0xFFFF


class ReceiveBuffer:

    def __init__(self, rcv_buffer=RCV_BUFFER):
        self.rcv_buffer = min(rcv_buffer, MAX_WINDOW)
        self.last_byte_rcvd = 0
        self.last_byte_read = 0
        self.data = bytearray()
        self.last_advertised = self.rcv_buffer
        self.out_of_order = []

    @property
    def rwnd(self):
        return self.rcv_buffer - (self.last_byte_rcvd - self.last_byte_read)

    def on_data(self, payload):
        accepted = payload[:self.rwnd]
        self.data += accepted
        self.last_byte_rcvd += len(accepted)
        return len(accepted)

    def on_segment(self, offset, payload):
        if offset == 0 and not self.out_of_order:
            return self.on_data(payload)

        next_byte = self.last_byte_rcvd
        payload_start = next_byte + offset
        start = max(payload_start, next_byte)
        end = min(payload_start + len(payload), next_byte + self.rwnd)
        if start >= end:
            return 0

        missing = []
        cursor = start
        for queued_start, queued_data in self.out_of_order:
            if queued_start >= end:
                break
            if cursor < queued_start:
                missing.append((cursor, payload[cursor - payload_start:queued_start - payload_start]))
            cursor = max(cursor, queued_start + len(queued_data))
            if cursor >= end:
                break
        if cursor < end:
            missing.append((cursor, payload[cursor - payload_start:end - payload_start]))

        self.out_of_order.extend(missing)
        self.out_of_order.sort(key=lambda segment: segment[0])
        delivered = 0
        for queued_start, queued_data in self.out_of_order:
            if queued_start != self.last_byte_rcvd:
                break
            self.on_data(queued_data)
            delivered += 1
        del self.out_of_order[:delivered]
        return self.last_byte_rcvd - next_byte

    def read(self, max_bytes=None):
        n = len(self.data) if max_bytes is None else min(max_bytes, len(self.data))
        out = bytes(self.data[:n])
        del self.data[:n]
        self.last_byte_read += n
        return out

    def advertise(self):
        self.last_advertised = self.rwnd
        return self.last_advertised

    def window_update_needed(self):
        return self.last_advertised == 0 and self.rwnd > 0


def usable_window(last_byte_sent, last_byte_acked, cwnd, rwnd):
    inflight = last_byte_sent - last_byte_acked
    if rwnd == 0 and inflight == 0:
        return 1
    return max(0, min(int(cwnd), rwnd) - inflight)
