"""HTTP Basic authentication and expiring session token storage."""

import base64
import binascii
import secrets
import threading
import time

from daemon.http_protocol import extract_cookies

# Demonstration account registry
USERS = {"user1": "password", "alice": "123", "bob": "123"}
SESSION_LIFETIME = 3600
_sessions = {}
_lock = threading.Lock()


def verify_credentials(username, password):
    """Validate credentials against the configured demonstration accounts."""
    if not isinstance(username, str) or not isinstance(password, str):
        return False
    expected = USERS.get(username)
    return expected is not None and secrets.compare_digest(
        password.encode("utf-8"), expected.encode("utf-8")
    )


def authenticate(header):
    """Verify an HTTP Basic Authorization header and return the username."""
    try:
        scheme, encoded = header.split(None, 1)
        if scheme.lower() != "basic":
            return None
        decoded = base64.b64decode(encoded, validate=True).decode("utf-8")
        username, password = decoded.split(":", 1)
    except (AttributeError, ValueError, UnicodeDecodeError, binascii.Error):
        return None
    if verify_credentials(username, password):
        return username
    return None


def create_session(username):
    """Create and store a time-limited session token for the user."""
    token = secrets.token_urlsafe(32)
    with _lock:
        now = time.monotonic()
        for key, (_, expiry) in list(_sessions.items()):
            if expiry <= now:
                del _sessions[key]
        _sessions[token] = (username, now + SESSION_LIFETIME)
    return token


def session_user(token):
    """Return the authenticated username for an active token, or None."""
    with _lock:
        session = _sessions.get(token)
        if session is None:
            return None
        username, expiry = session
        if expiry <= time.monotonic():
            del _sessions[token]
            return None
        return username


def authenticate_session(headers):
    """Return the username associated with the request's session cookie."""
    token = extract_cookies(headers).get("session_id")
    return session_user(token)


def delete_session(token):
    """Revoke an active session token if present."""
    with _lock:
        _sessions.pop(token, None)
