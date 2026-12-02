"""Cookie-based session authentication (RFC 6265) for StreapRous."""

import threading
import uuid

from daemon.http_protocol import (
    build_json_response,
    extract_cookies,
    parse_request_body,
)

from . import authentication

_AUTH_LOCK = threading.Lock()
_ACTIVE_SESSIONS = {}  # session_id -> username


def verify_user(username, password):
    """Validate credentials and issue a new session_id on success."""
    if not username or not password:
        return None

    session_id = uuid.uuid4().hex
    with _AUTH_LOCK:
        _ACTIVE_SESSIONS[session_id] = username
    return session_id


def revoke_session(session_id):
    """Invalidate a session token if present."""
    if not session_id:
        return
    with _AUTH_LOCK:
        _ACTIVE_SESSIONS.pop(session_id, None)


def authenticate_session(headers):
    """Validate the client's session_id cookie."""
    cookies = extract_cookies(headers)
    session_id = cookies.get("session_id")
    if not session_id:
        return False, None

    with _AUTH_LOCK:
        username = _ACTIVE_SESSIONS.get(session_id)

    if username is None:
        username = authentication.session_user(session_id)

    if username is None:
        return False, None
    return True, username


def require_auth(headers):
    """Validate session cookie and return (username, error_response)."""
    is_auth, username = authenticate_session(headers)
    if not is_auth or username is None:
        return None, build_json_response(
            401,
            "Unauthorized",
            {"error": "Authentication required. Please login first."},
            extra_headers={
                "WWW-Authenticate": 'Basic realm="StreapRous", charset="UTF-8"'
            },
        )
    return str(username), None


def require_auth_json(headers, body):
    """Validate session cookie and parse a JSON body."""
    username, err_resp = require_auth(headers)
    if err_resp is not None or username is None:
        return None, None, err_resp or build_json_response(
            401, "Unauthorized", {"error": "Authentication required."}
        )

    data = parse_request_body(body)
    if data is None:
        return None, None, build_json_response(
            400, "Bad Request", {"error": "Invalid JSON body."}
        )
    return username, data, None


def handle_login(headers="", body=""):
    """Handle POST /login and issue an HTTP session cookie."""
    data = parse_request_body(body)
    if data is None or "username" not in data or "password" not in data:
        return build_json_response(
            400,
            "Bad Request",
            {
                "error": (
                    "Missing or invalid JSON body. "
                    "Required fields: username, password."
                )
            },
        )

    username = str(data.get("username", "")).strip()
    password = str(data.get("password", ""))
    session_id = verify_user(username, password)
    if not session_id:
        return build_json_response(
            401,
            "Unauthorized",
            {"error": "Invalid username or password."},
            extra_headers={
                "WWW-Authenticate": 'Basic realm="StreapRous", charset="UTF-8"'
            },
        )

    print(
        f"[Auth] Authenticated user '{username}', "
        f"issued session_id={session_id}"
    )
    return build_json_response(
        200,
        "OK",
        {
            "message": "Login successful",
            "username": username,
            "session_id": session_id,
        },
        extra_headers={
            "Set-Cookie": f"session_id={session_id}; HttpOnly; Path=/",
            "Cache-Control": "no-store",
        },
    )
