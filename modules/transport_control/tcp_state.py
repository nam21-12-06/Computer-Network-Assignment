"""Per-connection TCP flow, congestion, and synchronization state registry."""

import threading
from collections import deque

from .flow_control import ReceiveBuffer, MAX_WINDOW, usable_window
from .congestion_control import CubicCC, MSS


class TcpControlState:
    """Hold per-connection receive buffer, CUBIC state, and condition locks."""

    def __init__(self, peer_rwnd=MAX_WINDOW, mss=MSS):
        self.rcv = ReceiveBuffer()
        self.cc = CubicCC(mss)
        self.peer_rwnd = peer_rwnd
        self.lock = threading.Lock()
        self.changed = threading.Condition(self.lock)
        self.send_lock = threading.Lock()
        self.reading_packet = False
        self.pending = deque()
        self.last_window_update = None
        self.retransmit_at = None
        self.peer_finished = False

    def usable_window(self, last_byte_sent, last_byte_acked):
        """Return usable transmit window constrained by cwnd and peer rwnd."""
        return usable_window(last_byte_sent, last_byte_acked, self.cc.cwnd, self.peer_rwnd)


tcp_states = {}
tcp_states_lock = threading.Lock()


def create_tcp_state(client_key, peer_rwnd=MAX_WINDOW, **kwargs):
    """Create and register a TcpControlState entry for client_key."""
    state = TcpControlState(peer_rwnd=peer_rwnd)
    with tcp_states_lock:
        tcp_states[client_key] = state
    return state


def get_tcp_state(client_key):
    """Return the TcpControlState for client_key, or None if absent."""
    with tcp_states_lock:
        return tcp_states.get(client_key)


def update_peer_rwnd(client_key, rwnd):
    """Update the advertised peer receive window for client_key."""
    state = get_tcp_state(client_key) or create_tcp_state(client_key)
    state.peer_rwnd = rwnd
    return state


def drop_tcp_state(client_key):
    """Remove and discard the TcpControlState entry for client_key."""
    with tcp_states_lock:
        tcp_states.pop(client_key, None)
