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


"""
app.sampleapp
~~~~~~~~~~~~~~~~~

"""

import sys
import os
import importlib.util
import json

from   daemon import StreapRous
from apps import authentication

app = StreapRous()

@app.route('/login', methods=['POST'])
def login(headers="guest", body="anonymous", cookies=None):
    """
    Handle user login via POST request.

    :param headers (str): The request headers or user identifier.
    :param body (str): The request body or login payload.
    """
    token = (cookies or {}).get('session_id')
    if authentication.session_user(token) is not None:
        return json.dumps({"message": "Already logged in"}), 200, {}
    username = authentication.authenticate(headers.get('authorization', ''))
    if username is None:
        return (json.dumps({"error": "Invalid credentials"}), 401,
                {"WWW-Authenticate": 'Basic realm="StreapRous", charset="UTF-8"'})
    token = authentication.create_session(username)
    cookie = ("session_id={}; Path=/; HttpOnly; SameSite=Lax; Max-Age={}"
              .format(token, authentication.SESSION_LIFETIME))
    return json.dumps({"message": "Logged in"}), 200, {"Set-Cookie": cookie}


@app.route('/logout', methods=['POST'])
def logout(headers, body, cookies=None):
    token = (cookies or {}).get('session_id')
    authentication.delete_session(token)
    return (json.dumps({"message": "Logged out"}), 200,
            {"Set-Cookie": "session_id=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"})

@app.route("/echo", methods=["POST"])
def echo(headers="guest", body="anonymous"):
    print("[SampleApp] received body {}".format(body))

    try:
        message = json.loads(body)
        data = {"received": message }
        # Convert to JSON string
        json_str = json.dumps(data)
        return (json_str.encode("utf-8"))
    except json.JSONDecodeError:
        data = {"error": "Invalid JSON"}
        # Convert to JSON string
        json_str = json.dumps(data)
        return (json_str.encode("utf-8"))


@app.route('/hello', methods=['PUT'])
async def hello(headers, body):
    """
    Handle greeting via PUT request.

    This route prints a greeting message to the console using the provided headers
    and body.

    :param headers (str): The request headers or user identifier.
    :param body (str): The request body or message payload.
    """
    print("[SampleApp] ['PUT'] **ASYNC** Hello in {} to {}".format(headers, body))
    data =  {"id": 1, "name": "Alice", "email": "alice@example.com"}

    # Convert to JSON string
    json_str = json.dumps(data)
    return (json_str.encode("utf-8"))

def create_sampleapp(ip, port):
    # Prepare and launch the RESTful application
    app.prepare_address(ip, port)
    app.run()

