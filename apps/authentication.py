import base64
import binascii
import secrets
import threading
import time

# demonstate accout
USERS = {"user1": "password"}
SESSION_LIFETIME = 3600
_sessions = {}
_lock = threading.Lock()

def authenticate(header):
    try:
        scheme, encoded = header.split(None, 1)
        if scheme.lower() != "basic":
            return None
        decoded = base64.b64decode(encoded, validate=True).decode("utf-8")
        username, password = decoded.split(":", 1)
    except (AttributeError, ValueError, UnicodeDecodeError, binascii.Error):
        return None
    expected = USERS.get(username)
    if expected is not None and secrets.compare_digest(
            password.encode("utf-8"), expected.encode("utf-8")):
        return username
    return None

def create_session(username):
    token = secrets.token_urlsafe(32)
    with _lock:
        now = time.monotonic()
        for key, (_, expiry) in list(_sessions.items()):
            if expiry <= now:
                del _sessions[key]
        _sessions[token] = (username, now + SESSION_LIFETIME)
    return token

def session_user(token):
    with _lock:
        session = _sessions.get(token)
        if session is None:
            return None
        username, expiry = session
        if expiry <= time.monotonic():
            del _sessions[token]
            return None
        return username

def delete_session(token):
    with _lock:
        _sessions.pop(token, None)
