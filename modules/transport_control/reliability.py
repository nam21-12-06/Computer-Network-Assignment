"""Sliding-window reliable delivery, RTT/RTO estimation, and zero-window probing."""

import time


MAX_SEGMENT_SIZE = 1400
SEQ_MOD = 1 << 32
MAX_ATTEMPTS = 5
MIN_RTO = 0.25
MAX_RTO = 60.0


class PendingSegment:
    """Track an unacknowledged in-flight TCP segment."""

    def __init__(self, seq, payload, sent_at):
        self.seq = seq
        self.payload = payload
        self.sent_at = sent_at
        self.attempts = 1


def sequence_offset(seq, start):
    """Compute signed 32-bit modular sequence-number distance from start."""
    return (seq - start + SEQ_MOD // 2) % SEQ_MOD - SEQ_MOD // 2


def update_timeout(session, sample_rtt):
    """Update EWMA RTT estimates and RTO using Jacobson/Karels equations."""
    estimated_rtt = 0.875 * session.estimated_rtt + 0.125 * sample_rtt
    dev_rtt = 0.75 * session.dev_rtt + 0.25 * abs(sample_rtt - estimated_rtt)
    return session._replace(
        estimated_rtt=estimated_rtt,
        dev_rtt=dev_rtt,
        rto=estimated_rtt + 4 * dev_rtt,
    )


def receive_ack(session, state, seq, ack, window, pure_ack):
    """Process an incoming ACK, update peer rwnd, and advance the send window."""
    oldest_seq = state.pending[0].seq if state.pending else session.server_seq
    acknowledged = (ack - oldest_seq) % SEQ_MOD
    in_flight = (session.server_seq - oldest_seq) % SEQ_MOD
    if acknowledged > in_flight:
        return session

    last_update = state.last_window_update
    seq_advance = (seq - last_update[0]) % SEQ_MOD if last_update else 0
    window_unchanged = window == state.peer_rwnd
    if (last_update is None or 0 < seq_advance < SEQ_MOD // 2
            or seq_advance == 0 and (ack - last_update[1]) % SEQ_MOD < SEQ_MOD // 2):
        state.peer_rwnd = window
        state.last_window_update = (seq, ack)

    if not acknowledged:
        if state.pending and pure_ack and window_unchanged:
            state.cc.on_dup_ack()
        return session

    now = time.monotonic()
    sample_sent_at = None
    retransmitted = False
    while acknowledged:
        segment = state.pending[0]
        retransmitted |= segment.sent_at is None
        sample_sent_at = segment.sent_at
        if acknowledged < len(segment.payload):
            segment.seq = ack
            segment.payload = segment.payload[acknowledged:]
            segment.sent_at = None
            break
        acknowledged -= len(segment.payload)
        state.pending.popleft()

    if not retransmitted and sample_sent_at is not None:
        session = update_timeout(session, now - sample_sent_at)
    state.retransmit_at = now + max(session.rto, MIN_RTO) if state.pending else None
    state.cc.on_new_ack(now)
    return session


def transmit(raw, sock, session, state, seq, payload):
    """Send a single TCP data segment advertising the current receive window."""
    raw.send_tcp_data_segment(
        sock, session.server_ip, session.client_ip, session.server_port, session.client_port,
        seq=seq, ack_seq=session.client_seq, payload=payload, window=state.rcv.advertise(),
    )


def send_new_data(raw, sock, key, session, state, payload, probe=False):
    """Transmit new payload bytes, record them in flight, and advance server_seq."""
    sent_at = time.monotonic()
    transmit(raw, sock, session, state, session.server_seq, payload)
    if not state.pending:
        state.retransmit_at = sent_at + max(session.rto, MIN_RTO)
    state.pending.append(PendingSegment(session.server_seq, payload, None if probe else sent_at))
    session = session._replace(
        server_seq=(session.server_seq + len(payload)) % SEQ_MOD,
        last_activity=time.time(),
    )
    raw.store_connection(key, state, session)
    return session


def send_reliable(sock, conn_info, payload):
    """Reliably transmit payload over a raw-socket connection."""
    from streaprous_socket import streaprous_raw_connection as raw

    key = (conn_info.client_ip, conn_info.client_port)
    state = raw.connection_state(key)
    if state is None or not state.send_lock.acquire(blocking=False):
        return -1

    try:
        with state.changed:
            try:
                return send_with_window(raw, sock, key, state, payload)
            except OSError:
                raw.discard_connection(key, state)
                return -1
    finally:
        state.send_lock.release()


def send_with_window(raw, sock, key, state, payload):
    """Stream payload under sliding-window flow, congestion, and RTO control."""
    sent = 0
    probe_at = None
    probe_interval = None
    probe_seq = None

    while True:
        session = raw.connection_session(key, state)
        if session is None:
            return -1
        if sent == len(payload) and not state.pending:
            return sent

        now = time.monotonic()
        if state.peer_rwnd == 0:
            if probe_at is None:
                probe_interval = max(session.rto, MIN_RTO)
                probe_at = now + probe_interval
            if now >= probe_at:
                if state.pending:
                    first = state.pending[0]
                    transmit(raw, sock, session, state, first.seq, first.payload[:1])
                    first.sent_at = None
                    probe_seq = first.seq
                else:
                    probe_seq = session.server_seq
                    send_new_data(
                        raw, sock, key, session, state, payload[sent:sent + 1], probe=True
                    )
                    sent += 1
                probe_interval = min(2 * probe_interval, MAX_RTO)
                probe_at = now + probe_interval
            raw.read_connection_packet(sock, key, state, probe_at - now)
            continue

        if probe_at is not None and state.pending:
            first = state.pending[0]
            if first.seq == probe_seq:
                transmit(raw, sock, session, state, first.seq, first.payload[:1])
            state.retransmit_at = now + max(session.rto, MIN_RTO)
        probe_at = None
        probe_seq = None
        if state.pending and now >= state.retransmit_at:
            first = state.pending[0]
            if first.attempts >= MAX_ATTEMPTS:
                raw.discard_connection(key, state)
                return -1
            state.cc.on_timeout()
            transmit(raw, sock, session, state, first.seq, first.payload)
            first.sent_at = None
            first.attempts += 1
            session = session._replace(rto=min(2 * max(session.rto, MIN_RTO), MAX_RTO))
            raw.store_connection(key, state, session)
            state.retransmit_at = now + session.rto

        oldest_seq = state.pending[0].seq if state.pending else session.server_seq
        in_flight = (session.server_seq - oldest_seq) % SEQ_MOD
        available = state.usable_window(in_flight, 0)
        while available and sent < len(payload):
            size = min(MAX_SEGMENT_SIZE, available, len(payload) - sent)
            session = send_new_data(raw, sock, key, session, state, payload[sent:sent + size])
            sent += size
            available -= size

        raw.read_connection_packet(sock, key, state, state.retransmit_at - time.monotonic())
