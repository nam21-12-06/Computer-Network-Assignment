"""REST routes for tracker, authentication, peer discovery, and channels."""

import json
import threading
from typing import Optional, Tuple

from daemon import StreapRous

from . import authentication
from .tracker import TrackerError, TrackerService


app = StreapRous()
tracker = TrackerService()
REQUIRE_AUTH = True


def _session_user(headers: dict) -> Optional[str]:
    username = authentication.authenticate_session(headers)
    if username is not None:
        return str(username)
    if REQUIRE_AUTH:
        raise TrackerError("Authentication required. Please login first.", 401)
    return None


def _payload(body: object) -> dict:
    if isinstance(body, bytes):
        body = body.decode("utf-8")
    if not isinstance(body, str) or not body.strip():
        return {}
    try:
        payload = json.loads(body)
    except json.JSONDecodeError as error:
        raise TrackerError("request body must be valid JSON") from error
    if not isinstance(payload, dict):
        raise TrackerError("request body must be a JSON object")
    return payload


WWW_AUTHENTICATE_HEADER = 'Basic realm="StreapRous", charset="UTF-8"'


def _error_response(error: TrackerError):
    if error.status_code == 401:
        return (
            {"error": str(error)},
            401,
            {"WWW-Authenticate": WWW_AUTHENTICATE_HEADER},
        )
    return {"error": str(error)}, error.status_code


def _request_ip(headers: dict, payload: dict) -> object:
    """Prefer the connection address injected by HttpAdapter over client JSON."""
    # Advertised endpoint lets a peer publish its own reachable IP behind a proxy.
    # This is only a network address and must never be used for identity verification.
    return payload.get("advertised_ip") or headers.get("x-remote-ip") or payload.get("ip")



@app.route("/login", methods=["POST"])
def login(headers: dict, body: object, cookies=None):
    """Authenticate a user via HTTP Basic Auth."""
    token = (cookies or {}).get("session_id")
    existing = authentication.session_user(token)
    if existing is not None:
        return (
            json.dumps({"message": "Already logged in", "username": existing}),
            200,
            {},
        )

    auth_header = headers.get("authorization", "") if hasattr(headers, "get") else ""
    username = authentication.authenticate(auth_header)
    if username is None:
        return (
            {"error": "Invalid credentials"}, 401,
            {
                "WWW-Authenticate": WWW_AUTHENTICATE_HEADER,
                "Cache-Control": "no-store",
            },
        )
    token = authentication.create_session(username)
    cookie = "session_id={}; Path=/; HttpOnly; Max-Age={}".format(
        token, authentication.SESSION_LIFETIME
    )
    return (
        {"message": "Logged in", "username": username}, 200,
        {"Set-Cookie": cookie, "Cache-Control": "no-store"},
    )


@app.route("/logout", methods=["POST"])
def logout(headers: dict, body: object, cookies=None):
    """Invalidate the current HTTP session cookie."""
    token = (cookies or {}).get("session_id")
    authentication.delete_session(token)
    return (
        json.dumps({"message": "Logged out"}),
        200,
        {"Set-Cookie": "session_id=; Path=/; HttpOnly; Max-Age=0"},
    )


@app.route("/tracker/register", methods=["POST"])
def register_peer(headers: dict, body: object) -> Tuple[dict, int]:
    """Register or refresh an active peer endpoint on the tracker."""
    try:
        session_user = _session_user(headers)
        data = _payload(body)
        requested_user = data.get("user_id") or data.get("username")
        if REQUIRE_AUTH and session_user:
            if requested_user and str(requested_user).strip() != session_user:
                raise TrackerError("user_id does not match authenticated session", 403)
            effective_user = session_user
        else:
            effective_user = requested_user or session_user
        peer = tracker.register_peer(
            data.get("peer_id"),
            effective_user,
            _request_ip(headers, data),
            data.get("listen_port", data.get("port")),
        )
        return {"peer": peer}, 201
    except TrackerError as error:
        return _error_response(error)


@app.route("/tracker/heartbeat", methods=["POST"])
def heartbeat(headers: dict, body: object) -> Tuple[dict, int]:
    """Refresh peer liveness and optionally update its endpoint."""
    try:
        user = _session_user(headers)
        data = _payload(body)
        observed_ip = (
            _request_ip(headers, data)
            if (headers.get("x-remote-ip") or data.get("ip"))
            else None
        )
        peer = tracker.heartbeat(
            data.get("peer_id"),
            ip=observed_ip,
            listen_port=data.get("listen_port"),
            user_id=user,
        )
        return {"peer": peer}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/tracker/peers", methods=["POST"])
def list_peers(headers: dict, body: object) -> Tuple[dict, int]:
    """Return all currently active peers, excluding the caller if provided."""
    try:
        user = _session_user(headers)
        data = _payload(body)
        peers = tracker.list_active_peers(
            exclude_peer_id=data.get("peer_id"), user_id=user
        )
        return {"peers": peers}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/tracker/disconnect", methods=["POST"])
def disconnect_peer(headers: dict, body: object) -> Tuple[dict, int]:
    """Mark a peer as inactive and remove it from active discovery."""
    try:
        user = _session_user(headers)
        data = _payload(body)
        peer = tracker.disconnect_peer(data.get("peer_id"), user_id=user)
        return {"peer": peer}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/tracker/connect-peer", methods=["POST"])
def connect_peer(headers: dict, body: object) -> Tuple[dict, int]:
    """Resolve an active target peer's endpoint for direct P2P setup."""
    try:
        user = _session_user(headers)
        data = _payload(body)
        target = tracker.connect_peer(
            data.get("peer_id"), data.get("target_peer_id"), user_id=user
        )
        return {"target": target}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/channels/list", methods=["POST"])
def list_all_channels(headers: dict, body: object) -> Tuple[dict, int]:
    """List all channels and indicate whether the requesting peer joined."""
    try:
        user = _session_user(headers)
        data = _payload(body)
        channels = tracker.list_all_channels(data.get("peer_id"), user_id=user)
        return {"channels": channels}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/channels/create", methods=["POST"])
def create_channel(headers: dict, body: object) -> Tuple[dict, int]:
    """Create a new chat channel owned by the requesting peer's user."""
    try:
        user = _session_user(headers)
        data = _payload(body)
        channel = tracker.create_channel(
            data.get("peer_id"), data.get("name"), user_id=user
        )
        return {"channel": channel}, 201
    except TrackerError as error:
        return _error_response(error)


@app.route("/channels/join", methods=["POST"])
def join_channel(headers: dict, body: object) -> Tuple[dict, int]:
    """Add the requesting peer's user account to an existing channel."""
    try:
        user = _session_user(headers)
        data = _payload(body)
        channel = tracker.join_channel(
            data.get("peer_id"), data.get("channel_id"), user_id=user
        )
        return {"channel": channel}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/channels/leave", methods=["POST"])
def leave_channel(headers: dict, body: object) -> Tuple[dict, int]:
    """Remove the requesting peer's user account from a channel."""
    try:
        user = _session_user(headers)
        data = _payload(body)
        channel = tracker.leave_channel(
            data.get("peer_id"), data.get("channel_id"), user_id=user
        )
        return {"channel": channel}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/channels/mine", methods=["POST"])
def list_my_channels(headers: dict, body: object) -> Tuple[dict, int]:
    """List all channels currently joined by the requesting peer."""
    try:
        user = _session_user(headers)
        data = _payload(body)
        channels = tracker.list_channels_for_peer(
            data.get("peer_id"), user_id=user
        )
        return {"channels": channels}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/channels/members", methods=["POST"])
def list_channel_members(headers: dict, body: object) -> Tuple[dict, int]:
    """List active member peer endpoints belonging to a channel."""
    try:
        _session_user(headers)
        data = _payload(body)
        members = tracker.list_channel_members(data.get("channel_id"))
        return {"members": members}, 200
    except TrackerError as error:
        return _error_response(error)


def create_tracker_app(ip: str, port: int, interface: Optional[str] = None) -> None:
    """Start the tracker REST application at the supplied address."""
    stop_cleanup = threading.Event()

    def cleanup_peers():
        while not stop_cleanup.wait(5):
            tracker.cleanup_expired_peers()

    cleanup_thread = threading.Thread(target=cleanup_peers, daemon=True)
    cleanup_thread.start()
    app.prepare_address(ip, port)
    try:
        app.run(interface=interface)
    finally:
        stop_cleanup.set()
        cleanup_thread.join()
