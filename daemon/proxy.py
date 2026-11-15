"""Reverse HTTP proxy for the StreapRous assignment.

The launcher (start_proxy.py) parses config/proxy.conf and passes routes in
this format:
    {
        "app.local": ("192.168.56.114:9000", "round-robin"),
        "pool.local": (["192.168.56.114:9001", "192.168.56.114:9002"],
                       "round-robin"),
    }

This module deliberately keeps that interface so it can replace the starter
file without requiring changes to start_proxy.py.
"""

from __future__ import annotations

import socket
import threading
from typing import Dict, Iterable, List, Optional, Tuple, Union


RouteValue = Tuple[Union[str, List[str]], str]
Routes = Dict[str, RouteValue]

# Each virtual host has its own round-robin counter. The lock prevents two
# client-handler threads from selecting the same counter value concurrently.
_round_robin_counters: Dict[str, int] = {}
_round_robin_lock = threading.Lock()

DEFAULT_BACKEND_TIMEOUT = 15.0
MAX_HEADER_SIZE = 64 * 1024
MAX_REQUEST_BODY_SIZE = 32 * 1024 * 1024  # 32 MiB; adjust if the assignment needs more.


def _error_response(status: int, reason: str, message: str) -> bytes:
    """Build a small HTTP error response and close the connection."""
    body = message.encode("utf-8")
    headers = (
        f"HTTP/1.1 {status} {reason}\r\n"
        "Content-Type: text/plain; charset=utf-8\r\n"
        f"Content-Length: {len(body)}\r\n"
        "Connection: close\r\n"
        "\r\n"
    ).encode("ascii")
    return headers + body


def _read_http_request(conn: socket.socket) -> bytes:
    """Read one HTTP request, including its Content-Length body if present.

    The starter adapter and assignment examples use ordinary HTTP requests.
    This helper reads the complete header section and then the declared body,
    instead of assuming the entire request arrives in one recv(1024) call.
    """
    data = bytearray()
    header_end = -1

    while header_end < 0:
        chunk = conn.recv(4096)
        if not chunk:
            return bytes(data)
        data.extend(chunk)
        if len(data) > MAX_HEADER_SIZE:
            raise ValueError("HTTP headers are too large")
        header_end = data.find(b"\r\n\r\n")

    header_bytes = bytes(data[:header_end])
    try:
        header_text = header_bytes.decode("iso-8859-1")
    except UnicodeDecodeError as exc:
        raise ValueError("Invalid HTTP headers") from exc

    content_length = 0
    transfer_encoding = ""
    for line in header_text.split("\r\n")[1:]:
        name, separator, value = line.partition(":")
        if not separator:
            continue
        name = name.strip().lower()
        value = value.strip()
        if name == "content-length":
            try:
                content_length = int(value)
            except ValueError as exc:
                raise ValueError("Invalid Content-Length") from exc
        elif name == "transfer-encoding":
            transfer_encoding = value.lower()

    if content_length < 0 or content_length > MAX_REQUEST_BODY_SIZE:
        raise ValueError("Request body is too large or has an invalid Content-Length")

    # This small educational proxy supports Content-Length request bodies.
    # Chunked request bodies are deliberately rejected rather than silently
    # forwarding an incomplete body.
    if "chunked" in transfer_encoding:
        raise NotImplementedError("Chunked request bodies are not supported")

    expected_length = header_end + 4 + content_length
    while len(data) < expected_length:
        chunk = conn.recv(min(4096, expected_length - len(data)))
        if not chunk:
            raise ValueError("Client closed before sending the complete request body")
        data.extend(chunk)

    return bytes(data[:expected_length])


def _extract_hostname(request: bytes) -> Optional[str]:
    """Extract the HTTP Host header from the request bytes."""
    header_end = request.find(b"\r\n\r\n")
    header_bytes = request if header_end < 0 else request[:header_end]
    try:
        header_text = header_bytes.decode("iso-8859-1")
    except UnicodeDecodeError:
        return None

    for line in header_text.split("\r\n")[1:]:
        name, separator, value = line.partition(":")
        if separator and name.strip().lower() == "host":
            hostname = value.strip().lower()
            return hostname or None
    return None


def _hostname_candidates(hostname: str) -> List[str]:
    """Return exact Host value first, then a hostname without its port."""
    hostname = hostname.strip().lower()
    candidates = [hostname]

    # Handle bracketed IPv6 Host values, e.g. [::1]:8080.
    if hostname.startswith("[") and "]" in hostname:
        close_bracket = hostname.find("]")
        candidates.append(hostname[1:close_bracket])
    # A single colon is an IPv4/hostname port separator. Do not split raw IPv6.
    elif hostname.count(":") == 1:
        candidates.append(hostname.rsplit(":", 1)[0])

    return list(dict.fromkeys(candidates))


def _parse_backend_address(address: str) -> Tuple[str, int]:
    """Parse a proxy_pass target such as '192.168.56.114:9000'."""
    target = address.strip()
    if target.startswith("http://"):
        target = target[len("http://"):]

    if target.startswith("[") and "]" in target:
        closing = target.find("]")
        host = target[1:closing]
        remainder = target[closing + 1:]
        if not remainder.startswith(":"):
            raise ValueError(f"Backend port is missing: {address}")
        port_text = remainder[1:]
    else:
        host, separator, port_text = target.rpartition(":")
        if not separator:
            raise ValueError(f"Backend address must include a port: {address}")

    if not host:
        raise ValueError(f"Backend host is empty: {address}")
    port = int(port_text)
    if not 1 <= port <= 65535:
        raise ValueError(f"Backend port is out of range: {port}")
    return host, port


def resolve_routing_policy(hostname: str, routes: Routes) -> Tuple[Optional[str], Optional[str]]:
    """Resolve a virtual host and select a backend according to its policy.

    Returns (backend_host, backend_port_as_string). An unknown host returns
    (None, None), allowing handle_client() to return HTTP 404.
    """
    route = None
    matched_hostname = None
    for candidate in _hostname_candidates(hostname):
        for configured_host, configured_route in routes.items():
            if configured_host.strip().lower() == candidate:
                route = configured_route
                matched_hostname = configured_host.strip().lower()
                break
        if route is not None:
            break

    if route is None:
        return None, None

    if not isinstance(route, (tuple, list)) or len(route) < 2:
        raise ValueError(f"Invalid route entry for host '{hostname}'")

    proxy_map, policy = route[0], str(route[1]).strip().lower().replace("_", "-")
    if isinstance(proxy_map, str):
        backend_targets = [proxy_map]
    elif isinstance(proxy_map, (tuple, list)):
        backend_targets = list(proxy_map)
    else:
        raise ValueError(f"Invalid proxy_pass target for host '{hostname}'")

    if not backend_targets:
        return None, None

    # start_proxy.py currently uses the regex `\w+`, which truncates the
    # configured value `round-robin` to `round`. Accept both forms so this
    # module remains compatible with the supplied launcher.
    if policy in {"round-robin", "round"} and len(backend_targets) > 1:
        counter_key = matched_hostname or hostname.lower()
        with _round_robin_lock:
            current_index = _round_robin_counters.get(counter_key, 0)
            selected_target = backend_targets[current_index % len(backend_targets)]
            _round_robin_counters[counter_key] = current_index + 1
    else:
        # A single backend needs no balancing. For unsupported policies, use
        # the first configured backend rather than silently inventing a policy.
        selected_target = backend_targets[0]

    backend_host, backend_port = _parse_backend_address(selected_target)
    return backend_host, str(backend_port)


def forward_request(host: str, port: int, request: Union[str, bytes]) -> bytes:
    """Forward raw HTTP request bytes to one backend and collect its response.

    Request bodies are kept as bytes so binary payloads are not corrupted by
    UTF-8 decode/encode conversions.
    """
    request_bytes = request if isinstance(request, bytes) else request.encode("iso-8859-1")

    with socket.create_connection((host, port), timeout=DEFAULT_BACKEND_TIMEOUT) as backend:
        backend.settimeout(DEFAULT_BACKEND_TIMEOUT)
        backend.sendall(request_bytes)
        response = bytearray()
        while True:
            chunk = backend.recv(4096)
            if not chunk:
                break
            response.extend(chunk)
        return bytes(response)


def handle_client(ip, port, conn, addr, routes) -> None:
    """Process one client request in a worker thread."""
    try:
        conn.settimeout(DEFAULT_BACKEND_TIMEOUT)
        request = _read_http_request(conn)
        if not request:
            return

        hostname = _extract_hostname(request)
        if hostname is None:
            conn.sendall(_error_response(400, "Bad Request", "Missing or invalid Host header"))
            return

        try:
            backend_host, backend_port = resolve_routing_policy(hostname, routes)
        except (ValueError, TypeError) as exc:
            print(f"[Proxy] Invalid route for Host '{hostname}': {exc}")
            conn.sendall(_error_response(500, "Internal Server Error", "Invalid proxy route configuration"))
            return

        if backend_host is None or backend_port is None:
            print(f"[Proxy] No route configured for Host '{hostname}'")
            conn.sendall(_error_response(404, "Not Found", "No virtual host matches this request"))
            return

        print(
            f"[Proxy] {addr} Host={hostname} -> "
            f"{backend_host}:{backend_port}"
        )
        response = forward_request(backend_host, int(backend_port), request)
        if response:
            conn.sendall(response)
        else:
            conn.sendall(_error_response(502, "Bad Gateway", "Backend returned an empty response"))

    except NotImplementedError as exc:
        try:
            conn.sendall(_error_response(501, "Not Implemented", str(exc)))
        except OSError:
            pass
    except ValueError as exc:
        print(f"[Proxy] Invalid client request from {addr}: {exc}")
        try:
            conn.sendall(_error_response(400, "Bad Request", str(exc)))
        except OSError:
            pass
    except socket.timeout:
        print(f"[Proxy] Request timed out from {addr}")
        try:
            conn.sendall(_error_response(504, "Gateway Timeout", "Request or backend timed out"))
        except OSError:
            pass
    except OSError as exc:
        print(f"[Proxy] Socket error for client {addr}: {exc}")
        try:
            conn.sendall(_error_response(502, "Bad Gateway", "Could not contact backend"))
        except OSError:
            pass
    except Exception as exc:  # Keep one worker failure from killing the listener.
        print(f"[Proxy] Unexpected error for client {addr}: {exc}")
        try:
            conn.sendall(_error_response(500, "Internal Server Error", "Proxy internal error"))
        except OSError:
            pass
    finally:
        try:
            conn.close()
        except OSError:
            pass


def run_proxy(ip: str, port: int, routes: Routes) -> None:
    """Start the proxy listener and dispatch each client in a daemon thread."""
    proxy = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    proxy.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        proxy.bind((ip, port))
        proxy.listen(50)
        print(f"[Proxy] Listening on IP {ip} port {port}")

        while True:
            conn, addr = proxy.accept()
            worker = threading.Thread(
                target=handle_client,
                args=(ip, port, conn, addr, routes),
                daemon=True,
            )
            worker.start()

    except KeyboardInterrupt:
        print("\n[Proxy] Shutting down...")
    except OSError as exc:
        print(f"[Proxy] Listener socket error: {exc}")
    finally:
        proxy.close()


def create_proxy(ip: str, port: int, routes: Routes) -> None:
    """Public entry point used by start_proxy.py."""
    run_proxy(ip, port, routes)
