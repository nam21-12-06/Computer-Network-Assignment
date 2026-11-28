"""Chat channel management, immutable message storage, and Web UI loader."""

import os
import threading
import time
import uuid

from daemon.http_protocol import (
    build_html_response,
    build_json_response,
    extract_header_value,
    parse_request_body,
)

from .auth import require_auth, require_auth_json

WWW_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "www"
)

_CHANNEL_LOCK = threading.Lock()
_CHANNELS = {
    "general": {"name": "general", "creator": "system", "members": set()},
}
_CHANNEL_MESSAGES = {
    "general": [],
}


def channel_list(username):
    """Return channels and user membership status."""
    with _CHANNEL_LOCK:
        result = []
        for ch_name, ch_info in _CHANNELS.items():
            result.append({
                "name": ch_name,
                "creator": ch_info["creator"],
                "member_count": len(ch_info["members"]),
                "joined": username in ch_info["members"],
            })
        return result


def channel_create(channel_name, creator):
    """Create a new chat channel. Returns False if it already exists."""
    with _CHANNEL_LOCK:
        if channel_name in _CHANNELS:
            return False
        _CHANNELS[channel_name] = {
            "name": channel_name,
            "creator": creator,
            "members": {creator},
        }
        _CHANNEL_MESSAGES[channel_name] = []
        return True


def channel_join(channel_name, username):
    """Add a user to an existing channel. Returns False if missing."""
    with _CHANNEL_LOCK:
        if channel_name not in _CHANNELS:
            return False
        _CHANNELS[channel_name]["members"].add(username)
        return True


def channel_get_messages(channel_name):
    """Return immutable message history for a channel, or None."""
    with _CHANNEL_LOCK:
        if channel_name not in _CHANNEL_MESSAGES:
            return None
        return list(_CHANNEL_MESSAGES[channel_name])


def channel_send_message(channel_name, sender, content):
    """Append an immutable message to a channel."""
    with _CHANNEL_LOCK:
        if channel_name not in _CHANNEL_MESSAGES:
            return False, None
        _CHANNELS[channel_name]["members"].add(sender)
        msg_record = {
            "id": uuid.uuid4().hex[:12],
            "channel": channel_name,
            "sender": sender,
            "content": content,
            "timestamp": time.time(),
        }
        _CHANNEL_MESSAGES[channel_name].append(msg_record)
        return True, msg_record


def load_ui_html(filename):
    """Load a static HTML file from ``www/`` safely."""
    safe_name = os.path.basename(filename)
    file_path = os.path.join(WWW_DIR, safe_name)
    if not os.path.isfile(file_path):
        return None
    with open(file_path, "r", encoding="utf-8") as fh:
        return fh.read()


def handle_list_channels(headers="", body=""):
    """Handle GET /channels."""
    username, err_resp = require_auth(headers)
    if err_resp is not None or username is None:
        return err_resp or build_json_response(
            401, "Unauthorized", {"error": "Authentication required."}
        )
    return build_json_response(
        200, "OK", {"channels": channel_list(username)}
    )


def handle_create_channel(headers="", body=""):
    """Handle POST /channels/create."""
    username, data, err_resp = require_auth_json(headers, body)
    if err_resp is not None or username is None or data is None:
        return err_resp or build_json_response(
            400, "Bad Request", {"error": "Invalid request."}
        )

    channel_name = str(data.get("channel_name", "")).strip()
    if not channel_name:
        return build_json_response(
            400,
            "Bad Request",
            {"error": "Missing required field: channel_name."},
        )

    if not channel_create(channel_name, username):
        return build_json_response(
            409,
            "Conflict",
            {"error": f"Channel '{channel_name}' already exists."},
        )

    print(f"[SampleApp] User '{username}' created channel '{channel_name}'")
    return build_json_response(
        201, "Created", {"message": "Channel created", "channel": channel_name}
    )


def handle_join_channel(headers="", body=""):
    """Handle POST /channels/join."""
    username, data, err_resp = require_auth_json(headers, body)
    if err_resp is not None or username is None or data is None:
        return err_resp or build_json_response(
            400, "Bad Request", {"error": "Invalid request."}
        )

    channel_name = str(data.get("channel_name", "")).strip()
    if not channel_name:
        return build_json_response(
            400,
            "Bad Request",
            {"error": "Missing required field: channel_name."},
        )

    if not channel_join(channel_name, username):
        return build_json_response(
            404,
            "Not Found",
            {"error": f"Channel '{channel_name}' does not exist."},
        )

    print(f"[SampleApp] User '{username}' joined channel '{channel_name}'")
    return build_json_response(
        200,
        "OK",
        {
            "message": f"Joined channel '{channel_name}'",
            "channel": channel_name,
        },
    )


def handle_get_channel_messages(headers="", body=""):
    """Handle GET /channels/messages."""
    _, err_resp = require_auth(headers)
    if err_resp is not None:
        return err_resp

    data = parse_request_body(body) or {}
    header_channel = extract_header_value(headers, "X-Channel-Name")
    channel_name = str(
        data.get("channel_name") or header_channel or "general"
    ).strip()

    messages = channel_get_messages(channel_name)
    if messages is None:
        return build_json_response(
            404,
            "Not Found",
            {"error": f"Channel '{channel_name}' does not exist."},
        )

    return build_json_response(
        200,
        "OK",
        {
            "channel": channel_name,
            "messages": messages,
            "count": len(messages),
        },
    )


def handle_send_channel_message(headers="", body=""):
    """Handle POST /channels/send."""
    username, data, err_resp = require_auth_json(headers, body)
    if err_resp is not None or username is None or data is None:
        return err_resp or build_json_response(
            400, "Bad Request", {"error": "Invalid request."}
        )

    channel_name = str(data.get("channel_name", "")).strip()
    content = data.get("content")
    if not channel_name or content is None or not str(content).strip():
        return build_json_response(
            400,
            "Bad Request",
            {"error": "Missing required fields: channel_name, content."},
        )

    ok, msg_record = channel_send_message(
        channel_name, username, str(content)
    )
    if not ok:
        return build_json_response(
            404,
            "Not Found",
            {"error": f"Channel '{channel_name}' does not exist."},
        )

    print(
        f"[SampleApp] User '{username}' sent message "
        f"to channel '{channel_name}'"
    )
    return build_json_response(
        200, "OK", {"message": "Message sent to channel", "data": msg_record}
    )


def handle_chat_ui(headers="", body=""):
    """Handle GET /chat."""
    html = load_ui_html("chat.html")
    if html is None:
        return build_html_response(
            404, "Not Found", "<h1>404 Not Found - chat.html missing</h1>"
        )
    return build_html_response(200, "OK", html)
