"""REST routes for tracker, authentication, peer discovery, and channels."""

import json
from typing import Optional, Tuple

from daemon import StreapRous

from . import authentication
from .auth import authenticate_session, handle_login, revoke_session
from .tracker import TrackerError, TrackerService


app = StreapRous()
tracker = TrackerService()
REQUIRE_AUTH = False


def _session_user(headers: dict) -> Optional[str]:
    is_auth, username = authenticate_session(headers)
    if is_auth and username is not None:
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


def _error_response(error: TrackerError) -> Tuple[dict, int]:
    return {"error": str(error)}, error.status_code


def _request_ip(headers: dict, payload: dict) -> object:
    """Prefer the connection address injected by HttpAdapter over client JSON."""
    # Advertised endpoint lets a peer publish its own reachable IP behind a proxy.
    # This is only a network address and must never be used for identity verification.
    return payload.get("advertised_ip") or headers.get("x-remote-ip") or payload.get("ip")



@app.route("/login", methods=["POST"])
@app.route("/login/", methods=["POST"])
def login(headers: dict, body: object, cookies=None):
    """Authenticate a user via HTTP Basic Auth or JSON credentials."""
    token = (cookies or {}).get("session_id")
    existing = authentication.session_user(token)
    if existing is not None:
        return (
            json.dumps({"message": "Already logged in", "username": existing}),
            200,
            {},
        )

    auth_header = headers.get("authorization", "") if hasattr(headers, "get") else ""
    if auth_header:
        username = authentication.authenticate(auth_header)
        if username is None:
            return (
                json.dumps({"error": "Invalid credentials"}),
                401,
                {"WWW-Authenticate": 'Basic realm="StreapRous", charset="UTF-8"'},
            )
        token = authentication.create_session(username)
        cookie = (
            "session_id={}; Path=/; HttpOnly; SameSite=Lax; Max-Age={}"
            .format(token, authentication.SESSION_LIFETIME)
        )
        return (
            json.dumps({"message": "Logged in", "username": username}),
            200,
            {"Set-Cookie": cookie},
        )

    return handle_login(headers, body)


@app.route("/logout", methods=["POST"])
@app.route("/logout/", methods=["POST"])
def logout(headers: dict, body: object, cookies=None):
    """Invalidate the current HTTP session cookie."""
    token = (cookies or {}).get("session_id")
    authentication.delete_session(token)
    revoke_session(token)
    return (
        json.dumps({"message": "Logged out"}),
        200,
        {"Set-Cookie": "session_id=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"},
    )


@app.route("/tracker/register", methods=["POST"])
@app.route("/submit-info", methods=["POST"])
@app.route("/submit-info/", methods=["POST"])
def register_peer(headers: dict, body: object) -> Tuple[dict, int]:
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


@app.route("/add-list", methods=["POST"])
@app.route("/add-list/", methods=["POST"])
def add_peer_list(headers: dict, body: object) -> Tuple[dict, int]:
    """Register one peer or a batch of peers into the tracker list."""
    try:
        session_user = _session_user(headers)
        data = _payload(body)
        raw_items = data.get("peers") if isinstance(data.get("peers"), list) else [data]
        if not raw_items:
            raise TrackerError("peer list cannot be empty", 400)
        added = []
        for item in raw_items:
            if not isinstance(item, dict):
                raise TrackerError("peer entry must be a JSON object", 400)
            requested_user = item.get("user_id") or item.get("username")
            if REQUIRE_AUTH and session_user:
                if requested_user and str(requested_user).strip() != session_user:
                    raise TrackerError("user_id does not match authenticated session", 403)
                effective_user = session_user
            else:
                effective_user = requested_user or session_user
            peer = tracker.register_peer(
                item.get("peer_id"),
                effective_user,
                _request_ip(headers, item),
                item.get("listen_port", item.get("port")),
            )
            added.append(peer)
        peers = tracker.list_active_peers()
        return {"added": added, "peers": peers, "count": len(peers)}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/tracker/heartbeat", methods=["POST"])
def heartbeat(headers: dict, body: object) -> Tuple[dict, int]:
    try:
        _session_user(headers)
        data = _payload(body)
        peer = tracker.heartbeat(
            data.get("peer_id"),
            ip=_request_ip(headers, data) if (headers.get("x-remote-ip") or data.get("ip")) else None,
            listen_port=data.get("listen_port"),
        )
        return {"peer": peer}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/tracker/peers", methods=["POST"])
@app.route("/get-list", methods=["GET"])
@app.route("/get-list/", methods=["GET"])
def list_peers(headers: dict, body: object) -> Tuple[dict, int]:
    try:
        _session_user(headers)
        data = _payload(body)
        peers = tracker.list_active_peers(exclude_peer_id=data.get("peer_id"))
        return {"peers": peers}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/tracker/disconnect", methods=["POST"])
def disconnect_peer(headers: dict, body: object) -> Tuple[dict, int]:
    try:
        _session_user(headers)
        data = _payload(body)
        peer = tracker.disconnect_peer(data.get("peer_id"))
        return {"peer": peer}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/tracker/connect-peer", methods=["POST"])
@app.route("/connect-peer", methods=["POST"])
@app.route("/connect-peer/", methods=["POST"])
def connect_peer(headers: dict, body: object) -> Tuple[dict, int]:
    try:
        _session_user(headers)
        data = _payload(body)
        target = tracker.connect_peer(data.get("peer_id"), data.get("target_peer_id"))
        return {"target": target}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/channels/list", methods=["POST"])
def list_all_channels(headers: dict, body: object) -> Tuple[dict, int]:
    try:
        _session_user(headers)
        data = _payload(body)
        channels = tracker.list_all_channels(data.get("peer_id"))
        return {"channels": channels}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/channels/create", methods=["POST"])
def create_channel(headers: dict, body: object) -> Tuple[dict, int]:
    try:
        _session_user(headers)
        data = _payload(body)
        channel = tracker.create_channel(data.get("peer_id"), data.get("name"))
        return {"channel": channel}, 201
    except TrackerError as error:
        return _error_response(error)


@app.route("/channels/join", methods=["POST"])
def join_channel(headers: dict, body: object) -> Tuple[dict, int]:
    try:
        _session_user(headers)
        data = _payload(body)
        channel = tracker.join_channel(data.get("peer_id"), data.get("channel_id"))
        return {"channel": channel}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/channels/leave", methods=["POST"])
def leave_channel(headers: dict, body: object) -> Tuple[dict, int]:
    try:
        _session_user(headers)
        data = _payload(body)
        channel = tracker.leave_channel(data.get("peer_id"), data.get("channel_id"))
        return {"channel": channel}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/channels/mine", methods=["POST"])
def list_my_channels(headers: dict, body: object) -> Tuple[dict, int]:
    try:
        _session_user(headers)
        data = _payload(body)
        channels = tracker.list_channels_for_peer(data.get("peer_id"))
        return {"channels": channels}, 200
    except TrackerError as error:
        return _error_response(error)


@app.route("/channels/members", methods=["POST"])
def list_channel_members(headers: dict, body: object) -> Tuple[dict, int]:
    try:
        _session_user(headers)
        data = _payload(body)
        members = tracker.list_channel_members(data.get("channel_id"))
        return {"members": members}, 200
    except TrackerError as error:
        return _error_response(error)


def create_tracker_app(ip: str, port: int) -> None:
    """Start the tracker REST application at the supplied address."""
    app.prepare_address(ip, port)
    app.run()
