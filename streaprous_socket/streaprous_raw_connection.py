#
# Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM.
# All rights reserved.
# This file is part of the CO3093/CO3094 course,
# and is released under the LICENSE. Please see the LICENSE
# file that should have been included as part of this package.
#
# StreapRous release
#
# The authors hereby grant to Licensee personal permission to use
# and modify the Licensed Source Code for the sole purpose of studying
# while attending the course
#

"""
StreapRous Raw Connection Library
A library for handling TCP connections with raw sockets.
Based on raw_connection_server.py implementation.
Provides connection management, send/receive functionality using raw sockets.
"""

import socket
import struct
import sys
import threading
import time
import queue
from collections import namedtuple
try:
    import netifaces
except ImportError:
    netifaces = None

from modules.transport_control import reliability

# Import streaprout packet dispatcher functions
from .streaprous_packet_dispatcher import (
    start_packet_dispatcher,
    stop_packet_dispatcher,
    get_packet_queue,
    remove_packet_queue,
    _packet_dispatcher_lock,
    _SYN_KEY,
)

from modules.transport_control.flow_control import MAX_WINDOW
from modules.transport_control.tcp_state import (
    create_tcp_state,
    get_tcp_state,
    update_peer_rwnd,
    drop_tcp_state,
    tcp_states,
    tcp_states_lock,
)


# Connection structure
# This structure holds connection and its state information
conn_struct = namedtuple('conn_struct', [
    'client_ip',
    'client_port',
    'server_ip',
    'server_port',
    'state',
    'server_seq',
    'client_seq',
    'expected_final_ack',
    'last_activity',
    'estimated_rtt',
    'dev_rtt',
    'rto',
])
# Default values so existing 9-argument instantiation continues to work
conn_struct.__new__.__defaults__ = (0.5, 0.25, 1.0)

# Alias for Transport Layer interface (PDF spec p.29)
ConnectionInfo = conn_struct


# Global table to manage multiple connections
# The mapping include {key: value} as { (client_ip, client_port): conn_struct }
connections = {}
connections_lock = threading.Lock()

# Management structure to serialize the 3-way handshake
# Each handshake is managed by a unique ID client_key
# including client_ip, client_port
handshake_lock = threading.Lock()
handshake_in_progress = {}


# Default raw port listener
DEFAULT_LISTEN_IP = "0.0.0.0"
DEFAULT_LISTEN_PORT = 22239
DEFAULT_INTERFACE_NAME = "lo0"

# Constants used by connect() (originally inline in our transport integration)
SEQ_MOD = 1 << 32          # TCP sequence numbers wrap at 2^32
RECV_BUFFER_SIZE = 65535   # Must match flow_control.RCV_BUFFER


def register_keep_port_alive(listen_ip="0.0.0.0", listen_port=22239, retry_interval=10):
    """
    Periodically register and maintain TCP port.
    Retry registration whenever binding/listening fails.
    Never accept incoming connections.

    Args:
        listen_ip: IP address to bind to (default: "0.0.0.0")
        listen_port: Port to bind to (default: 22239)
        retry_interval: Seconds to wait before retrying after failure (default: 10)

    Returns:
        threading.Thread: The background thread running the port keep-alive
    """
    def _keep_alive():
        print(f"[Streap_raw]  Start port keep-alive thread for {listen_ip}:{listen_port}")
        attempt = 0
        while True:
            attempt += 1
            standard_sock = None
            try:
                print(f"[Streap_raw] register_keep_port_alive: Attempt #{attempt} - Create socket...")
                standard_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                standard_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

                print(f"[Streap_raw] register_keep_port_alive: Bind to {listen_ip}:{listen_port}...")
                standard_sock.bind((listen_ip, listen_port))

                print(f"[Streap_raw] register_keep_port_alive: Listen on port {listen_port}...")
                standard_sock.listen(0)  # No backlog, we won't accept connections
                print(f"[Streap_raw] register_keep_port_alive: Done port {listen_port} registration.")

                # Keep socket alive until an error occurs.
                while True:
                    time.sleep(3600)
            except Exception as e:
                print(f"[Streap_raw] register_keep_port_alive: Fail port registration with error {e}")
            finally:
                if standard_sock:
                    print(f"[Streap_raw] register_keep_port_alive: Close socket...")
                    standard_sock.close()

            print(f"[Streap_raw] register_keep_port_alive: Retry port registration in {retry_interval}s... (attempt #{attempt + 1})")
            time.sleep(retry_interval)

    print(f"[Streap_raw] register_keep_port_alive: Starting background thread for port {listen_port}")
    thread = threading.Thread(target=_keep_alive, daemon=True, name=f"port-keep-alive-{listen_port}")
    thread.start()
    print(f"[Streap_raw] register_keep_port_alive: Thread started (name={thread.name})")
    return thread


def checksum(msg):
    """Calculates a checksum and returns computed values.

    Args:
         msg message data
    """
    if len(msg) % 2 == 1:
        msg += b'\x00'
    s = 0
    for i in range(0, len(msg), 2):
        w = struct.unpack('!H', msg[i:i+2])[0]
        s += w
    s = (s >> 16) + (s & 0xffff)
    s += (s >> 16)
    return ~s & 0xffff


def build_tcp_packet(src_ip, dest_ip, src_port, dst_port, seq, ack_seq, syn=0, ack=0, fin=0, window=5840):
    """Stitches a structurally flawless 20-byte TCP header.

    Args:
         src_ip    Source IP address
         dest_ip   Destination IP address
         src_port  Source port
         dst_port  Destination port
         seq       Sequence number
         ack_seq   ACK for sequence
         syn=0     SYN flag
         ack=0     ACK flag
         fin=0     FIN flag
         window    Advertised receive window (clamped to 16-bit)
    """
    flags = (ack << 4) + (syn << 1) + fin
    offset_res = (5 << 4) + 0  # 20 bytes data offset (5 * 4)
    window = max(0, min(int(window), MAX_WINDOW))
    urg_ptr = 0
    draft_checksum = 0

    # Build a draft (20 byte) header with no checksum
    tcp_header_temp = struct.pack('!HHLLBBHHH',
        src_port, dst_port, seq, ack_seq,
        offset_res, flags, window, draft_checksum, urg_ptr
    )

    # Build addressing-header
    address_header = struct.pack('!4s4sBBH',
        socket.inet_aton(src_ip), socket.inet_aton(dest_ip),
        0, socket.IPPROTO_TCP, len(tcp_header_temp)
    )

    # Calculate mathematical checksum integer
    tcp_checksum = checksum(address_header + tcp_header_temp)

    # Build the final TCP packet
    tcp_header = struct.pack('!HHLLBBHHH',
        src_port, dst_port, seq, ack_seq,
        offset_res, flags, window, tcp_checksum, urg_ptr
    )

    return tcp_header


def build_ip_header(src_ip, dest_ip, protocol, payload_len):
    """Builds a structurally flawless 20-byte IP header.

    Args:
         src_ip       Source IP address
         dest_ip      Destination IP address
         protocol     Protocol number
         payload_len  Payload length
    """
    version_ihl = (4 << 4) | 5  # Version 4, IHL 5 (20 bytes)
    tos = 0
    total_len = 20 + payload_len  # IP header + payload

    # TODO: We draft with no-fragment package
    #       Full implementation must include fragment
    #       handling function
    identification = 0x1234
    flags_fragment = 0x4000
    flags_offset = 0
    ttl = 64
    draft_checksum = 0

    # Build draft header with no checksum
    ip_header_temp = struct.pack('!BBHHHBBH4s4s',
        version_ihl, tos, total_len, identification,
        flags_offset, ttl, protocol, draft_checksum,
        socket.inet_aton(src_ip), socket.inet_aton(dest_ip)
    )

    # Calculate the checksum
    ip_checksum = checksum(ip_header_temp)

    # Build the final IP header
    ip_header = struct.pack('!BBHHHBBH4s4s',
        version_ihl, tos, total_len, identification,
        flags_offset, ttl, protocol, ip_checksum,
        socket.inet_aton(src_ip), socket.inet_aton(dest_ip)
    )

    return ip_header


def send_tcp_data_segment(s, src_ip, dest_ip, src_port, dst_port, seq, ack_seq, payload, window=5840):
    """Assembles and transmits a single TCP segment containing data payload.

    Args:
         src_ip       Source IP address
         dest_ip      Destination IP address
         src_port     Source port
         dst_port     Destination port
         seq          Sequence number
         ack_seq      ACK for sequence
         payload      Payload bytes
         window       Advertised window (clamped to 16-bit)
    """
    # TODO: Hardcode for fast data pushing
    #       The setting PSH + ACK
    #       need to modify in full schema
    flags = 0x18
    offset_res = (5 << 4) + 0
    window = max(0, min(int(window), MAX_WINDOW))
    urg_ptr = 0
    draft_checksum = 0

    # Build draft header with no checksum
    tcp_header_temp = struct.pack('!HHLLBBHHH',
        src_port, dst_port, seq, ack_seq,
        offset_res, flags, window, draft_checksum, urg_ptr
    )

    tcp_len = len(tcp_header_temp) + len(payload)
    pseudo = struct.pack('!4s4sBBH',
        socket.inet_aton(src_ip), socket.inet_aton(dest_ip),
        0, socket.IPPROTO_TCP, tcp_len
    )

    # Calculate the checksum
    tcp_checksum = checksum(pseudo + tcp_header_temp + payload)

    # Build the full TCP packet header
    tcp_header = struct.pack('!HHLLBBHHH',
        src_port, dst_port, seq, ack_seq,
        offset_res, flags, window, tcp_checksum, urg_ptr
    )

    # Build the full IP packet header
    ip_header = build_ip_header(src_ip, dest_ip, socket.IPPROTO_TCP, len(tcp_header) + len(payload))

    # Build the full packet header
    full_packet = ip_header + tcp_header + payload

    # Send packet
    print(f"[Streap_raw] send_tcp_data_segment: seq={seq}, ack_seq={ack_seq}, payload_len={len(payload)}, flags=0x{flags:02x}")
    print(f"[Streap_raw] send_tcp_data_segment: TCP header seq={seq}, ack_seq={ack_seq}, flags=0x{flags:02x}")
    s.sendto(full_packet, (dest_ip, 0))

    return len(payload)


def clean_expired_connections(timeout=60):
    """Background thread to clean up stale or timed-out connections.

    Args:
         timeout Time expiration for clean-up working
    """
    while True:
        time.sleep(10)
        now = time.time()
        with connections_lock:
            expired = [k for k, session in connections.items() if now - session.last_activity > timeout]
        for key in expired:
            state = connection_state(key)
            if state is not None:
                with state.changed:
                    session = connection_session(key, state)
                    if session is not None and now - session.last_activity > timeout:
                        discard_connection(key, state)


def create_raw_socket() -> socket.socket:
    """
    Create a raw socket for TCP protocol. The raw socket requires root privileges.
    It is raw with listen all packet for incoming port.

    Returns:
        Raw socket object
    """
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_RAW, socket.IPPROTO_TCP)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_HDRINCL, 1)

        # TODO: port listener need to be post-procesed later
        #       raw_socket ignore the transport protocol deatails

        print(f"[Streap_raw] Create raw socket binding for 0.0.0.0 listening")
        return sock
    except PermissionError:
        print("Error: Root privileges required (sudo).")
        sys.exit(1)
    except OSError as e:
        print(f"Error creating raw socket: {e}")
        sys.exit(1)


def get_interface_ip(interface_name: str = None) -> str:
    """
    Get the IPv4 address of a network interface.

    Args:
        interface_name: Network interface name (e.g., 'enp0s8', 'eth0', 'en0')
                        If None, tries to find the default route interface.

    Returns:
        IPv4 address string
    """
    try:
        if netifaces and interface_name:
            addrs = netifaces.ifaddresses(interface_name)
            if netifaces.AF_INET in addrs:
                return addrs[netifaces.AF_INET][0]['addr']
        elif netifaces:
            # Try to get default route interface
            gateways = netifaces.gateways()
            default_gateway = gateways.get('default', {}).get(netifaces.AF_INET)
            if default_gateway:
                iface = default_gateway[1]
                addrs = netifaces.ifaddresses(iface)
                if netifaces.AF_INET in addrs:
                    return addrs[netifaces.AF_INET][0]['addr']
    except Exception:
        pass

    # Fallback: try to get any non-loopback IP
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def accept(s: socket.socket, listen_ip: str, listen_port: int, interface_name: str = None) -> conn_struct:
    """
    Accept a new connection by performing the 3-way handshake using raw sockets.
    Returns a conn_struct tuple for the established connection.
    Handshakes are serialized to ensure only one 3-way handshake is processed at a time.

    Args:
        s: Raw socket
        listen_ip: Server IP to listen on (e.g., '0.0.0.0')
        listen_port: Server port to listen on
        interface_name: Network interface name for sending packets (optional)

    Returns:
        conn_struct: Established connection information
    """
    # Start packet dispatcher for this port
    start_packet_dispatcher(s, listen_port)

    # Get actual source IP for sending packets
    if listen_ip == "0.0.0.0":
        send_ip = get_interface_ip(interface_name)
        print(f"[Streap_raw] accept: listen_ip=0.0.0.0, using send_ip={send_ip} for outgoing packets")
    else:
        send_ip = listen_ip

    server_seq = 2000
    client_ip = None
    client_port = None

    print(f"[Streap_raw] accept: Waiting for incoming connections on {listen_ip}:{listen_port} (send_ip={send_ip})...")
    try:
        while True:
            # Get packet from dispatcher queue (for SYN packets)
            syn_q = get_packet_queue(_SYN_KEY)
            try:
                packet, addr = syn_q.get(timeout=1.0)
                print(f"[Streap_raw] accept: Got packet from SYN queue")
            except queue.Empty:
                continue

            # Extract IP Header Length
            ihl = (packet[0] & 0x0F) * 4
            tcp_packet = packet[ihl:]

            if len(tcp_packet) < 20:
                continue

            # Unpack the received TCP header
            tcph = struct.unpack('!HHLLBBHHH', tcp_packet[:20])
            src_port, dest_port, pkt_seq, pkt_ack, flags = (
                tcph[0],
                tcph[1],
                tcph[2],
                tcph[3],
                tcph[5],
            )

            # Bypass non-listen port
            if dest_port != listen_port:
                continue

            syn_flag = (flags & 0x02) >> 1
            ack_flag = (flags & 0x10) >> 4

            # Build client_key from client IP and client port
            client_ip = socket.inet_ntoa(packet[12:16])
            client_port = src_port
            client_key = (client_ip, client_port)
            print(f"\n[Streap_raw] accept: Receiv packet from Client ({client_ip}:{client_port}) (Seq={pkt_seq}, SYN={syn_flag}, ACK={ack_flag})")

            # Create queue for each connection associated
            # with tuple client_key=(client_ip, client_port)
            q = get_packet_queue(client_key)
            print(f"[Streap_raw] accept: Createet per-connection queue for {client_key}")
            with connections_lock:
                # Declare initialized session if not available
                if client_key not in connections:
                    connections[client_key] = conn_struct(
                        client_ip=client_ip,
                        client_port=client_port,
                        server_ip=send_ip,
                        server_port=listen_port,
                        state="LISTEN",
                        server_seq=2000,
                        client_seq=0,
                        expected_final_ack=0,
                        last_activity=time.time()
                    )
                session = connections[client_key]

            # Perform 3 handshake step
            # STEP 1: Obtain client SYN
            if syn_flag == 1 and ack_flag == 0:
                print(f"\nHandshake1: Received SYN from Client ({client_ip}:{client_port}) (Seq={pkt_seq})")

                # Quick duplicate handshake check (fast, no heavy operations)
                with handshake_lock:
                    if handshake_in_progress.get(client_key, False):
                        print(f"[Streap_raw] accept: Handshake already in progress for {client_ip}:{client_port}, dropping SYN")
                        continue
                    handshake_in_progress[client_key] = True

                # STEP 2: Reply SYN-ACK immediately
                # Build TCP packet for SYN-ACK; advertise our receive window
                next_ack = pkt_seq + 1
                syn_ack_packet = build_tcp_packet(send_ip, client_ip, listen_port, client_port,
                                                  seq=server_seq, ack_seq=next_ack, syn=1, ack=1,
                                                  window=create_tcp_state(client_key, peer_rwnd=tcph[6]).rcv.advertise())
                ip_header = build_ip_header(send_ip, client_ip, socket.IPPROTO_TCP, len(syn_ack_packet))
                full_packet = ip_header + syn_ack_packet

                # Send SYN-ACK packet
                print(f"[Streap_raw] accept: Sending SYN-ACK to {client_ip}:{client_port} from {send_ip}:{listen_port}")
                print(f"[Streap_raw] accept: SYN-ACK packet size: {len(full_packet)} bytes (IP={len(ip_header)}, TCP={len(syn_ack_packet)})")
                bytes_sent = s.sendto(full_packet, (client_ip, 0))
                print(f"Handshake2: Sent SYN-ACK to Client (Seq={server_seq}, Ack={next_ack}, bytes_sent={bytes_sent})")

                # Register connection to the associated queue for each connection
                # with tuple client_key=(client_ip, client_port)
                with connections_lock:
                    connections[client_key] = conn_struct(
                        client_ip=client_ip,
                        client_port=client_port,
                        server_ip=send_ip,  # Use actual sending IP
                        server_port=listen_port,
                        state="SYN_RCVD",
                        server_seq=server_seq,
                        client_seq=pkt_seq,
                        expected_final_ack=server_seq + 1,
                        last_activity=time.time()
                    )
                    session = connections[client_key]

                # STEP 3: Wait for client final ACK
                # The final ACK will arrive on the per-connection queue, not the SYN queue
                deadline = time.time() + 10.0
                while time.time() < deadline:
                    try:
                        packet, addr = q.get(timeout=0.5)
                        print(f"[Streap_raw] accept: Got packet from per-connection queue for {client_ip}:{client_port}")
                    except queue.Empty:
                        print(f"[Streap_raw] accept: Per-connection queue empty for {client_ip}:{client_port}, waiting...")
                        continue

                    # Extract IP Header Length
                    ihl = (packet[0] & 0x0F) * 4
                    tcp_packet = packet[ihl:]

                    if len(tcp_packet) < 20:
                        continue

                    # Unpack the received TCP header
                    tcph = struct.unpack('!HHLLBBHHH', tcp_packet[:20])
                    src_port, dest_port, pkt_seq, pkt_ack, flags = (
                        tcph[0],
                        tcph[1],
                        tcph[2],
                        tcph[3],
                        tcph[5],
                    )

                    syn_flag = (flags & 0x02) >> 1
                    ack_flag = (flags & 0x10) >> 4
                    print(f"[Streap_raw] accept: Received packet in handshake wait - SYN={syn_flag}, ACK={ack_flag}, Seq={pkt_seq}, Ack={pkt_ack}")

                    # Check if this is the final ACK (ACK only, no SYN)
                    if syn_flag == 0 and ack_flag == 1:
                        print(f"[Streap_raw] accept: handshake3 Received FIN-ACK from Client (Seq={pkt_seq}, Ack={pkt_ack})")

                        with connections_lock:
                            if session.state != "SYN_RCVD":
                                print(f"[Streap_raw] accept: Non handshake state for {client_ip}:{client_port}")
                                break

                            # Update connection to ESTABLISHED
                            connections[client_key] = conn_struct(
                                client_ip=client_ip,
                                client_port=client_port,
                                server_ip=send_ip,
                                server_port=listen_port,
                                state="ESTABLISHED",
                                server_seq=pkt_ack,
                                client_seq=pkt_seq,
                                expected_final_ack=session.expected_final_ack,
                                last_activity=time.time()
                            )
                            session = connections[client_key]

                        update_peer_rwnd(client_key, tcph[6])

                        # Clear handshake in progress flag
                        with handshake_lock:
                            handshake_in_progress[client_key] = False

                        print(f"[Streap_raw] Etablished handshak with connection: ({client_ip}:{client_port}) ESTABLISHED")

                        # Return the established connection info
                        return session

                # Fallback of the handshake timeout
                print(f"[Streap_raw] Handshake timeout for {client_ip}:{client_port}")
                with handshake_lock:
                    handshake_in_progress[client_key] = False
                remove_packet_queue(client_key)
                with connections_lock:
                    connections.pop(client_key, None)
                drop_tcp_state(client_key)
                continue

            # STEP 3 Exception handling: Capture final ACK on SYN queue
            if session.state == "SYN_RCVD" and syn_flag == 0 and ack_flag == 1:
                print(f"[Streap_raw] accept: handshake3 received Final ACK from Client on SYN queue (Seq={pkt_seq}, Ack={pkt_ack})")
                print(f"[Streap_raw] accept: Fallback - got final ACK on SYN queue for {client_ip}:{client_port}")

                with connections_lock:
                    if session.state != "SYN_RCVD":
                        print(f"[Streap_raw] accept: Non handshake state for {client_ip}:{client_port}")
                        continue

                    # Update connection to ESTABLISHED
                    connections[client_key] = conn_struct(
                        client_ip=client_ip,
                        client_port=client_port,
                        server_ip=send_ip,
                        server_port=listen_port,
                        state="ESTABLISHED",
                        server_seq=pkt_ack,
                        client_seq=pkt_seq,
                        expected_final_ack=session.expected_final_ack,
                        last_activity=time.time()
                    )
                    session = connections[client_key]

                update_peer_rwnd(client_key, tcph[6])

                # Clear handshake in progress flag
                with handshake_lock:
                    handshake_in_progress[client_key] = False

                print(f"[Streap_raw] Etablished handshak with connection: ({client_ip}:{client_port}) ESTABLISHED")

                # Return the established connection info
                return session

    except KeyboardInterrupt:
        print("\n[-] Server stopped.")
        # Clear handshake flags on interrupt
        with handshake_lock:
            handshake_in_progress.clear()
        raise


def connect(s: socket.socket, src_ip: str, src_port: int, dst_ip: str,
            dst_port: int, interface_name: str = None) -> conn_struct:
    """Perform active 3-way handshake to connect to remote server/peer."""
    client_key = (dst_ip, dst_port)
    start_packet_dispatcher(s, src_port)
    packet_queue = get_packet_queue(client_key)

    initial_seq = 1000
    syn_packet = build_tcp_packet(src_ip, dst_ip, src_port, dst_port,
                                  seq=initial_seq, ack_seq=0, syn=1, window=RECV_BUFFER_SIZE)
    ip_hdr = build_ip_header(src_ip, dst_ip, socket.IPPROTO_TCP, len(syn_packet))

    # Send SYN
    s.sendto(ip_hdr + syn_packet, (dst_ip, 0))
    print(f"[Streap_raw] connect: Sent SYN to {dst_ip}:{dst_port}")

    # Wait for SYN-ACK
    deadline = time.time() + 5.0
    server_seq = 0
    server_win = MAX_WINDOW

    while time.time() < deadline:
        try:
            packet, addr = packet_queue.get(timeout=1.0)
        except queue.Empty:
            continue

        ihl = (packet[0] & 0x0F) * 4
        tcp_pkt = packet[ihl:]
        if len(tcp_pkt) < 20:
            continue

        src_p, dst_p, seq, ack, off_res, flags, win = struct.unpack('!HHLLBBH', tcp_pkt[:16])
        if src_p == dst_port and dst_p == src_port:
            is_syn = bool(flags & 0x02)
            is_ack = bool(flags & 0x10)
            if is_syn and is_ack and ack == initial_seq + 1:
                server_seq = seq
                server_win = win
                break
    else:
        raise TimeoutError(f"Connection to {dst_ip}:{dst_port} timed out")

    # Send final ACK
    final_seq = initial_seq + 1
    next_ack = (server_seq + 1) % SEQ_MOD
    ack_packet = build_tcp_packet(src_ip, dst_ip, src_port, dst_port,
                                  seq=final_seq, ack_seq=next_ack, ack=1, window=RECV_BUFFER_SIZE)
    ip_hdr = build_ip_header(src_ip, dst_ip, socket.IPPROTO_TCP, len(ack_packet))
    s.sendto(ip_hdr + ack_packet, (dst_ip, 0))
    print(f"[Streap_raw] connect: Sent final ACK to {dst_ip}:{dst_port}")

    conn_info = conn_struct(
        client_ip=dst_ip,
        client_port=dst_port,
        server_ip=src_ip,
        server_port=src_port,
        state="ESTABLISHED",
        server_seq=final_seq,
        client_seq=next_ack,
        expected_final_ack=final_seq,
        last_activity=time.time()
    )

    with connections_lock:
        connections[client_key] = conn_info

    create_tcp_state(client_key, peer_rwnd=server_win)
    return conn_info


def connection_state(key):
    """Return or initialize the TcpControlState for an established connection."""
    with connections_lock:
        session = connections.get(key)
        if session is None or session.state != "ESTABLISHED":
            return None
        return get_tcp_state(key) or create_tcp_state(key)


def connection_session(key, state):
    """Return the active conn_struct if state still owns key."""
    with connections_lock:
        if get_tcp_state(key) is state:
            return connections.get(key)
    return None


def store_connection(key, state, session):
    """Persist an updated conn_struct if state still owns key."""
    with connections_lock:
        if get_tcp_state(key) is state:
            connections[key] = session


def discard_connection(key, state):
    """Remove connection state and packet queue, then wake waiting threads."""
    with connections_lock:
        if get_tcp_state(key) is state:
            connections.pop(key, None)
            remove_packet_queue(key)
            drop_tcp_state(key)
    state.changed.notify_all()


def send_connection_ack(sock, session, state):
    """Transmit a pure TCP ACK advertising the current receive window."""
    packet = build_tcp_packet(
        session.server_ip, session.client_ip, session.server_port, session.client_port,
        seq=session.server_seq, ack_seq=session.client_seq, ack=1, window=state.rcv.advertise(),
    )
    header = build_ip_header(session.server_ip, session.client_ip, socket.IPPROTO_TCP, len(packet))
    sock.sendto(header + packet, (session.client_ip, 0))


def process_connection_packet(sock, key, state, packet):
    """Parse and apply one incoming TCP segment for an established connection."""
    session = connection_session(key, state)
    if session is None or not packet:
        return

    ip_length = (packet[0] & 0x0F) * 4
    tcp = packet[ip_length:]
    if ip_length < 20 or len(tcp) < 20:
        return

    src_port, dst_port, seq, ack, data_offset, flags, window, _, _ = struct.unpack(
        "!HHLLBBHHH", tcp[:20],
    )
    header_length = (data_offset >> 4) * 4
    if (src_port != session.client_port or dst_port != session.server_port
            or not 20 <= header_length <= len(tcp)):
        return

    if flags & 0x04:
        discard_connection(key, state)
        return
    if not flags & 0x10 or flags & 0x02:
        return
    if reliability.sequence_offset(ack, session.server_seq) > 0:
        send_connection_ack(sock, session, state)
        return

    payload = tcp[header_length:]
    fin = bool(flags & 0x01)
    offset = reliability.sequence_offset(seq, session.client_seq)
    if (0 <= offset < max(state.rcv.rwnd, 1)
            or state.rcv.rwnd > 0 and offset < 0 < offset + len(payload)):
        session = reliability.receive_ack(session, state, seq, ack, window, not payload and not fin)

    if payload and not state.peer_finished:
        accepted = state.rcv.on_segment(offset, payload)
        session = session._replace(client_seq=(session.client_seq + accepted) % SEQ_MOD)

    if fin and not state.peer_finished and (seq + len(payload)) % SEQ_MOD == session.client_seq:
        session = session._replace(client_seq=(session.client_seq + 1) % SEQ_MOD)
        state.peer_finished = True

    store_connection(key, state, session._replace(last_activity=time.time()))
    if payload or fin:
        send_connection_ack(sock, session, state)


def read_connection_packet(sock, key, state, timeout):
    """Wait for and process the next queued packet for connection key."""
    timeout = min(max(0.0, timeout), 1.0)
    if state.reading_packet:
        state.changed.wait(timeout)
        return

    packets = get_packet_queue(key)
    state.reading_packet = True
    state.changed.release()
    try:
        packet, _ = packets.get(timeout=timeout)
    except queue.Empty:
        return
    finally:
        state.changed.acquire()
        state.reading_packet = False
        state.changed.notify_all()

    process_connection_packet(sock, key, state, packet)


def run_conn_recv(s: socket.socket, conn_info: conn_struct, timeout: float = None) -> bytes:
    """Receive ordered payload bytes from an established raw-socket connection."""
    key = (conn_info.client_ip, conn_info.client_port)
    state = connection_state(key)
    if state is None:
        return b""

    deadline = None if timeout is None else time.monotonic() + timeout
    with state.changed:
        try:
            while True:
                session = connection_session(key, state)
                if session is None:
                    return b""
                if state.rcv.data:
                    data = state.rcv.read()
                    if state.rcv.window_update_needed():
                        send_connection_ack(s, session, state)
                    return data
                if state.peer_finished:
                    return b""
                remaining = 1.0 if deadline is None else deadline - time.monotonic()
                if remaining <= 0:
                    return b""
                read_connection_packet(s, key, state, remaining)
        except OSError:
            discard_connection(key, state)
    return b""


def run_conn_send(s: socket.socket, conn_info: conn_struct, payload: bytes) -> int:
    """
    Send data reliably on an established connection using raw sockets.

    Args:
        s: Raw socket
        conn_info: conn_struct tuple for the connection
        payload: Bytes payload to send

    Returns:
        int: Number of bytes sent and acknowledged, or -1 on error
    """
    return reliability.send_reliable(s, conn_info, payload)


def close_connection(s: socket.socket, conn_info: conn_struct):
    """Send FIN-ACK to terminate conn_info and discard its state."""
    key = (conn_info.client_ip, conn_info.client_port)
    state = connection_state(key)
    if state is None:
        return
    with state.changed:
        session = connection_session(key, state)
        if session is None:
            return
        try:
            packet = build_tcp_packet(
                session.server_ip, session.client_ip, session.server_port, session.client_port,
                seq=session.server_seq, ack_seq=session.client_seq, ack=1, fin=1,
                window=state.rcv.advertise(),
            )
            header = build_ip_header(
                session.server_ip, session.client_ip, socket.IPPROTO_TCP, len(packet)
            )
            s.sendto(header + packet, (session.client_ip, 0))
        finally:
            discard_connection(key, state)


def close_all_connections():
    """Discard all active connections, queues, and TCP control states."""
    with connections_lock:
        with tcp_states_lock:
            states = list(tcp_states.values())
            tcp_states.clear()
        for key in connections:
            remove_packet_queue(key)
        connections.clear()
    for state in states:
        with state.changed:
            state.changed.notify_all()


# ---------------------------------------------------------------------------
# Unified interface functions for Application layer (transport integration)
# ---------------------------------------------------------------------------

def transport_send(s: socket.socket, conn_info: conn_struct, payload: bytes) -> int:
    """Transmit payload over the custom transport layer."""
    return run_conn_send(s, conn_info, payload)


def transport_recv(s: socket.socket, conn_info: conn_struct, timeout: float = None) -> bytes:
    """Receive payload bytes from the custom transport layer."""
    return run_conn_recv(s, conn_info, timeout=timeout)


def transport_close(s: socket.socket, conn_info: conn_struct):
    """Close an established custom transport connection."""
    close_connection(s, conn_info)


class RawTransportSocket:
    """Object-oriented wrapper for the raw-socket transport layer."""

    def __init__(self, raw_sock=None, interface=None):
        self.sock = raw_sock or create_raw_socket()
        self.interface = interface
        self.conn_info = None

    def accept(self, listen_ip, listen_port):
        """Accept an incoming raw-socket TCP connection."""
        self.conn_info = accept(self.sock, listen_ip, listen_port, self.interface)
        return self.conn_info

    def connect(self, src_ip, src_port, dst_ip, dst_port):
        """Open an outbound raw-socket TCP connection."""
        self.conn_info = connect(self.sock, src_ip, src_port, dst_ip, dst_port, self.interface)
        return self.conn_info

    def send(self, data: bytes) -> int:
        """Send bytes reliably over the active connection."""
        return run_conn_send(self.sock, self.conn_info, data)

    def recv(self, timeout: float = None) -> bytes:
        """Receive bytes from the active connection."""
        return run_conn_recv(self.sock, self.conn_info, timeout=timeout)

    def close(self):
        """Close the active connection if established."""
        if self.conn_info:
            close_connection(self.sock, self.conn_info)
            self.conn_info = None
