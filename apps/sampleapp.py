#
# Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM.
# All rights reserved.
# This file is part of the CO3093/CO3094 course,
# and is released under the "MIT License Agreement". Please see the LICENSE
# file that should have been included as part of this package.
#
# StreapRous release
#
# The authors hereby grant to Licensee personal permission to use
# and modify the Licensed Source Code for the sole purpose of studying
# while attending the course
#


"""Sample RESTful web application built on the StreapRous framework."""

import json

from apps import authentication
from apps.auth import handle_login, revoke_session
from apps.channels import (
    handle_chat_ui,
    handle_create_channel,
    handle_get_channel_messages,
    handle_join_channel,
    handle_list_channels,
    handle_send_channel_message,
)
from apps.p2p import (
    handle_broadcast_peer,
    handle_connect_peer,
    handle_send_peer,
)
from apps.tracker import handle_add_list, handle_get_list, handle_submit_info
from daemon import StreapRous

app = StreapRous()


@app.route("/login", methods=["POST"])
@app.route("/login/", methods=["POST"])
def login(headers="guest", body="anonymous", cookies=None):
    """Handle user login via POST request (Basic Auth or JSON/form payload)."""
    token = (cookies or {}).get("session_id")
    if authentication.session_user(token) is not None:
        return json.dumps({"message": "Already logged in"}), 200, {}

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
        return json.dumps({"message": "Logged in"}), 200, {"Set-Cookie": cookie}

    return handle_login(headers, body)


@app.route("/logout", methods=["POST"])
@app.route("/logout/", methods=["POST"])
def logout(headers, body, cookies=None):
    """Handle user logout via POST request."""
    token = (cookies or {}).get("session_id")
    authentication.delete_session(token)
    revoke_session(token)
    return (
        json.dumps({"message": "Logged out"}),
        200,
        {"Set-Cookie": "session_id=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"},
    )

@app.route("/echo", methods=["POST"])
def echo(headers="guest", body="anonymous"):
    """Echo back a parsed JSON payload."""
    print("[SampleApp] received body {}".format(body))

    try:
        message = json.loads(body)
        data = {"received": message}
        json_str = json.dumps(data)
        return json_str.encode("utf-8")
    except json.JSONDecodeError:
        data = {"error": "Invalid JSON"}
        json_str = json.dumps(data)
        return json_str.encode("utf-8")


@app.route("/hello", methods=["PUT"])
async def hello(headers, body):
    """Handle greeting via PUT request."""
    print(
        "[SampleApp] ['PUT'] **ASYNC** Hello in {} to {}".format(
            headers, body
        )
    )
    data = {"id": 1, "name": "Alice", "email": "alice@example.com"}
    json_str = json.dumps(data)
    return json_str.encode("utf-8")


@app.route("/submit-info", methods=["POST"])
@app.route("/submit-info/", methods=["POST"])
def submit_info(headers="", body=""):
    """Register an online peer with the central tracker."""
    return handle_submit_info(headers, body)


@app.route("/add-list", methods=["POST"])
@app.route("/add-list/", methods=["POST"])
def add_list(headers="", body=""):
    """Add one or more peers to the tracker registry."""
    return handle_add_list(headers, body)


@app.route("/get-list", methods=["GET"])
@app.route("/get-list/", methods=["GET"])
def get_list(headers="", body=""):
    """Retrieve the list of online peers."""
    return handle_get_list(headers, body)


@app.route("/connect-peer", methods=["POST"])
@app.route("/connect-peer/", methods=["POST"])
def connect_peer(headers="", body=""):
    """Establish a direct P2P connection to a peer."""
    return handle_connect_peer(headers, body)


@app.route("/send-peer", methods=["POST"])
@app.route("/send-peer/", methods=["POST"])
def send_peer(headers="", body=""):
    """Send a direct P2P message to one target peer."""
    return handle_send_peer(headers, body)


@app.route("/broadcast-peer", methods=["POST"])
@app.route("/broadcast-peer/", methods=["POST"])
def broadcast_peer(headers="", body=""):
    """Broadcast a message to all connected peers."""
    return handle_broadcast_peer(headers, body)


@app.route("/channels", methods=["GET"])
def list_channels(headers="", body=""):
    """List available chat channels and membership status."""
    return handle_list_channels(headers, body)


@app.route("/channels/create", methods=["POST"])
def create_channel(headers="", body=""):
    """Create a new chat channel."""
    return handle_create_channel(headers, body)


@app.route("/channels/join", methods=["POST"])
def join_channel(headers="", body=""):
    """Join an existing chat channel."""
    return handle_join_channel(headers, body)


@app.route("/channels/messages", methods=["GET"])
def get_channel_messages(headers="", body=""):
    """Fetch immutable message history for a channel."""
    return handle_get_channel_messages(headers, body)


@app.route("/channels/send", methods=["POST"])
def send_channel_message(headers="", body=""):
    """Post an immutable message to a chat channel."""
    return handle_send_channel_message(headers, body)


@app.route("/chat", methods=["GET"])
def chat_ui(headers="", body=""):
    """Serve the chat web interface."""
    return handle_chat_ui(headers, body)


def create_sampleapp(ip, port):
    """Prepare and launch the StreapRous RESTful application."""
    app.prepare_address(ip, port)
    app.run()
