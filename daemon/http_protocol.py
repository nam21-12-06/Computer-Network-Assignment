"""HTTP/1.1 protocol helpers for the WebServer (daemon) layer."""

from collections.abc import Mapping
import json
from urllib.parse import parse_qs


def build_json_response(status_code, reason, payload, extra_headers=None):
    """Build a complete HTTP/1.1 JSON response encoded as UTF-8 bytes."""
    body_str = json.dumps(payload, ensure_ascii=False)
    body_bytes = body_str.encode("utf-8")

    header_lines = [
        f"HTTP/1.1 {status_code} {reason}",
        "Content-Type: application/json; charset=utf-8",
        f"Content-Length: {len(body_bytes)}",
        "Connection: close",
    ]
    if extra_headers:
        for key, value in extra_headers.items():
            header_lines.append(f"{key}: {value}")

    header_str = "\r\n".join(header_lines) + "\r\n\r\n"
    return header_str.encode("utf-8") + body_bytes


def build_html_response(status_code, reason, html_content):
    """Build a complete HTTP/1.1 HTML response encoded as UTF-8 bytes."""
    body_bytes = (
        html_content.encode("utf-8")
        if isinstance(html_content, str)
        else html_content
    )
    header_lines = [
        f"HTTP/1.1 {status_code} {reason}",
        "Content-Type: text/html; charset=utf-8",
        f"Content-Length: {len(body_bytes)}",
        "Connection: close",
    ]
    header_str = "\r\n".join(header_lines) + "\r\n\r\n"
    return header_str.encode("utf-8") + body_bytes


def format_hook_response(result):
    """Normalize a WebApp handler return value into HTTP/1.1 bytes."""
    if isinstance(result, tuple):
        if len(result) == 3:
            return build_json_response(result[0], result[1], result[2])
        if len(result) == 4:
            return build_json_response(
                result[0], result[1], result[2], extra_headers=result[3]
            )

    if isinstance(result, dict):
        return build_json_response(200, "OK", result)

    if isinstance(result, bytes):
        if result.startswith(b"HTTP/"):
            return result
        header = (
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: application/json; charset=utf-8\r\n"
            f"Content-Length: {len(result)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("utf-8")
        return header + result

    if isinstance(result, str):
        if result.startswith("HTTP/"):
            return result.encode("utf-8")
        body_bytes = result.encode("utf-8")
        header = (
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: text/plain; charset=utf-8\r\n"
            f"Content-Length: {len(body_bytes)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("utf-8")
        return header + body_bytes

    return build_json_response(200, "OK", {"result": result})


def extract_header_value(headers, target_name):
    """Retrieve a specific HTTP header value case-insensitively."""
    target_lower = target_name.lower()

    if isinstance(headers, Mapping):
        for key, value in headers.items():
            if str(key).lower() == target_lower:
                return str(value)
        return None

    if isinstance(headers, str):
        for line in headers.splitlines():
            if ":" in line:
                name, value = line.split(":", 1)
                if name.strip().lower() == target_lower:
                    return value.strip()

    return None


def extract_cookies(headers):
    """Extract cookie pairs from an HTTP Cookie header."""
    cookie_header = extract_header_value(headers, "Cookie")
    if not cookie_header:
        return {}

    cookies = {}
    for pair in cookie_header.split(";"):
        pair = pair.strip()
        if "=" in pair:
            key, val = pair.split("=", 1)
            key, val = key.strip(), val.strip()
            if not key:
                continue
            if len(val) >= 2 and val.startswith('"') and val.endswith('"'):
                val = val[1:-1]
            cookies[key] = val
    return cookies


def parse_request_body(body):
    """Parse an HTTP request body from JSON or form-urlencoded format."""
    if isinstance(body, dict):
        return body

    if body is None:
        return {}

    raw_text = (
        body.decode("utf-8", errors="replace").strip()
        if isinstance(body, bytes)
        else str(body).strip()
    )

    if not raw_text:
        return {}

    try:
        parsed = json.loads(raw_text)
        if isinstance(parsed, dict):
            return parsed
        return None
    except json.JSONDecodeError:
        if "=" in raw_text:
            qs = parse_qs(raw_text, keep_blank_values=True)
            return {k: v[0] if len(v) == 1 else v for k, v in qs.items()}
        return None
