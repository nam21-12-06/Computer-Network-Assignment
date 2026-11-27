"""Direct peer-to-peer connection setup, sending, and broadcasting."""

import socket
import threading
import time

from daemon.http_protocol import build_json_response

from .auth import require_auth_json
from .tracker import get_online_peers, parse_peer_endpoint

_P2P_LOCK = threading.Lock()
_CONNECTED_PEERS = {}


def p2p_send_bytes(dest_ip, dest_port, content):
    """Transmit a payload directly to a target peer over TCP."""
    payload_bytes = (
        content.encode("utf-8") if isinstance(content, str) else content
    )
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as peer_sock:
        peer_sock.settimeout(5.0)
        peer_sock.connect((dest_ip, int(dest_port)))
        peer_sock.sendall(payload_bytes)


def p2p_connect_peer(dest_ip, dest_port, username):
    """Verify reachability and record an active P2P peer connection."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as peer_sock:
        peer_sock.settimeout(5.0)
        peer_sock.connect((dest_ip, int(dest_port)))

    peer_record = {
        "ip": dest_ip,
        "port": int(dest_port),
        "connected_by": username,
        "connected_at": time.time(),
    }
    with _P2P_LOCK:
        _CONNECTED_PEERS[(dest_ip, int(dest_port))] = peer_record
    return peer_record


def p2p_broadcast(content):
    """Broadcast a message to all connected or registered online peers."""
    with _P2P_LOCK:
        targets = list(_CONNECTED_PEERS.values())
    if not targets:
        targets = get_online_peers()

    delivered = []
    failed = []
    for peer in targets:
        peer_ip = peer["ip"]
        peer_port = peer["port"]
        try:
            p2p_send_bytes(peer_ip, peer_port, str(content))
            delivered.append({"ip": peer_ip, "port": peer_port})
        except OSError as exc:
            failed.append(
                {"ip": peer_ip, "port": peer_port, "error": str(exc)}
            )

    return len(targets), delivered, failed


def handle_connect_peer(headers="", body=""):
    """Handle POST /connect-peer to establish a direct P2P connection."""
    username, data, err_resp = require_auth_json(headers, body)
    if err_resp is not None or username is None or data is None:
        return err_resp or build_json_response(
            400, "Bad Request", {"error": "Invalid request."}
        )

    dest_ip, dest_port, err = parse_peer_endpoint(data)
    if err or dest_ip is None or dest_port is None:
        return build_json_response(
            400, "Bad Request", {"error": err or "Invalid peer address."}
        )

    try:
        peer_record = p2p_connect_peer(dest_ip, dest_port, username)
    except OSError as exc:
        return build_json_response(
            502,
            "Bad Gateway",
            {
                "error": (
                    f"Failed to connect to peer "
                    f"{dest_ip}:{dest_port}: {exc}"
                )
            },
        )

    print(
        f"[SampleApp] User '{username}' connected to peer "
        f"{dest_ip}:{dest_port}"
    )
    return build_json_response(
        200, "OK", {"message": "Connected to peer", "peer": peer_record}
    )


def handle_send_peer(headers="", body=""):
    """Handle POST /send-peer to dispatch a message to one peer."""
    username, data, err_resp = require_auth_json(headers, body)
    if err_resp is not None or username is None or data is None:
        return err_resp or build_json_response(
            400, "Bad Request", {"error": "Invalid request."}
        )

    dest_ip, dest_port, err = parse_peer_endpoint(
        data, ip_keys=("dest_ip", "ip"), port_keys=("dest_port", "port")
    )
    if err or dest_ip is None or dest_port is None:
        return build_json_response(
            400, "Bad Request", {"error": err or "Invalid peer address."}
        )

    content = data.get("content")
    if content is None:
        return build_json_response(
            400, "Bad Request", {"error": "Missing required field: content."}
        )

    try:
        p2p_send_bytes(dest_ip, dest_port, str(content))
    except OSError as exc:
        return build_json_response(
            502,
            "Bad Gateway",
            {
                "error": (
                    f"Failed to deliver message to "
                    f"{dest_ip}:{dest_port}: {exc}"
                )
            },
        )

    print(
        f"[SampleApp] User '{username}' dispatched P2P message "
        f"to {dest_ip}:{dest_port}"
    )
    return build_json_response(
        200,
        "OK",
        {
            "message": "P2P message sent",
            "dest_ip": dest_ip,
            "dest_port": dest_port,
        },
    )


def handle_broadcast_peer(headers="", body=""):
    """Handle POST /broadcast-peer to send a message to all peers."""
    username, data, err_resp = require_auth_json(headers, body)
    if err_resp is not None or username is None or data is None:
        return err_resp or build_json_response(
            400, "Bad Request", {"error": "Invalid request."}
        )

    content = data.get("content")
    if content is None or not str(content).strip():
        return build_json_response(
            400, "Bad Request", {"error": "Missing required field: content."}
        )

    target_count, delivered, failed = p2p_broadcast(content)
    print(
        f"[SampleApp] User '{username}' broadcast message: "
        f"delivered={len(delivered)}, failed={len(failed)}"
    )
    msg = (
        "Broadcast completed"
        if target_count
        else "No peers available to broadcast"
    )
    return build_json_response(
        200, "OK", {"message": msg, "delivered": delivered, "failed": failed}
    )
