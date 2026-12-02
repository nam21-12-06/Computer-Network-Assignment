"""Centralized peer registration, discovery, and tracker service."""

import threading
import time
from typing import Callable

from daemon.http_protocol import build_json_response

from .auth import require_auth, require_auth_json
from .tracker_modules.channels import ChannelMixin
from .tracker_modules.models import Channel, Peer, TrackerError
from .tracker_modules.registry import PeerRegistryMixin

DEFAULT_PEER_TTL_SECONDS = 60

_TRACKER_LOCK = threading.Lock()
_PEER_REGISTRY = {}  # (ip, port) -> {"ip": str, "port": int, "username": str}


class TrackerService(PeerRegistryMixin, ChannelMixin):
    """Manage the in-memory peer registry and chat channels."""

    def __init__(
        self,
        peer_ttl_seconds: int = DEFAULT_PEER_TTL_SECONDS,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if peer_ttl_seconds <= 0:
            raise ValueError("peer_ttl_seconds must be positive")
        self._peer_ttl_seconds = peer_ttl_seconds
        self._clock = clock
        self._peers = {}
        self._channels = {}
        self._lock = threading.RLock()


def parse_peer_endpoint(
    item,
    ip_keys=("ip", "peer_ip", "dest_ip"),
    port_keys=("port", "peer_port", "dest_port"),
):
    """Extract and validate an (ip, port) pair from a request dictionary."""
    if not isinstance(item, dict):
        return None, None, "Peer entry must be a JSON object."

    peer_ip = next((item.get(k) for k in ip_keys if item.get(k)), None)
    peer_port = next(
        (
            item.get(k)
            for k in port_keys
            if k in item and item.get(k) is not None
        ),
        None,
    )
    if not peer_ip or peer_port is None:
        return None, None, "Missing required peer address fields (ip, port)."

    try:
        port_num = int(peer_port)
        if not (1 <= port_num <= 65535):
            raise ValueError("Port out of range")
    except (TypeError, ValueError):
        return (
            None,
            None,
            "Field 'port' must be a valid integer between 1 and 65535.",
        )

    return str(peer_ip).strip(), port_num, None


def register_peer(peer_ip, peer_port, username="anonymous"):
    """Register or update an online peer in the tracker registry."""
    with _TRACKER_LOCK:
        _PEER_REGISTRY[(peer_ip, peer_port)] = {
            "ip": peer_ip,
            "port": peer_port,
            "username": username,
        }


def get_online_peers():
    """Return a snapshot list of all registered online peers."""
    with _TRACKER_LOCK:
        return list(_PEER_REGISTRY.values())


def handle_submit_info(headers="", body=""):
    """Handle POST /submit-info to register a peer's IP and port."""
    username, data, err_resp = require_auth_json(headers, body)
    if err_resp is not None or username is None or data is None:
        return err_resp or build_json_response(
            400, "Bad Request", {"error": "Invalid request."}
        )

    peer_ip, peer_port, err = parse_peer_endpoint(
        data, ip_keys=("ip", "peer_ip"), port_keys=("port", "peer_port")
    )
    if err or peer_ip is None or peer_port is None:
        return build_json_response(
            400, "Bad Request", {"error": err or "Invalid peer address."}
        )

    register_peer(peer_ip, peer_port, username=username)
    print(
        f"[SampleApp] Registered peer {peer_ip}:{peer_port} "
        f"for user '{username}'"
    )
    return build_json_response(
        200,
        "OK",
        {
            "message": "Peer info submitted successfully",
            "peer": {"ip": peer_ip, "port": peer_port, "username": username},
        },
    )


def handle_add_list(headers="", body=""):
    """Handle POST /add-list to add peers to the tracker list."""
    username, data, err_resp = require_auth_json(headers, body)
    if err_resp is not None or username is None or data is None:
        return err_resp or build_json_response(
            400, "Bad Request", {"error": "Invalid request."}
        )

    raw_items = (
        data.get("peers") if isinstance(data.get("peers"), list) else [data]
    )
    if not raw_items:
        return build_json_response(
            400, "Bad Request", {"error": "Peer list cannot be empty."}
        )

    validated = []
    for item in raw_items:
        if not isinstance(item, dict):
            return build_json_response(
                400,
                "Bad Request",
                {"error": "Peer entry must be a JSON object."},
            )
        peer_ip, peer_port, err = parse_peer_endpoint(item)
        if err or peer_ip is None or peer_port is None:
            return build_json_response(
                400, "Bad Request", {"error": err or "Invalid peer address."}
            )
        validated.append(
            (peer_ip, peer_port, str(item.get("username") or username))
        )

    added = []
    for peer_ip, peer_port, peer_user in validated:
        register_peer(peer_ip, peer_port, username=peer_user)
        added.append(
            {"ip": peer_ip, "port": peer_port, "username": peer_user}
        )

    peers = get_online_peers()
    print(
        f"[SampleApp] User '{username}' added {len(added)} peer(s) to list"
    )
    return build_json_response(
        200,
        "OK",
        {
            "message": "Peer list updated",
            "added": added,
            "peers": peers,
            "count": len(peers),
        },
    )


def handle_get_list(headers="", body=""):
    """Handle GET /get-list to return currently online peers."""
    _, err_resp = require_auth(headers)
    if err_resp is not None:
        return err_resp

    peers = get_online_peers()
    return build_json_response(
        200, "OK", {"peers": peers, "count": len(peers)}
    )
