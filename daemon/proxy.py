#
# Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM.
# All rights reserved.
# This file is part of the CO3093/CO3094 course.
#
# StreapRous release
#
# The authors hereby grant to Licensee personal permission to use
# and modify the Licensed Source Code for the sole purpose of studying
# while attending the course
#

"""
daemon.proxy
~~~~~~~~~~~~~~~~~

This module implements a simple proxy server using Python's socket and threading libraries.
It routes incoming HTTP requests to backend services based on hostname mappings and returns
the corresponding responses to clients.

Requirement:
-----------------
- socket: provides socket networking interface.
- threading: enables concurrent client handling via threads.
- response: customized :class: `Response <Response>` utilities.
- httpadapter: the class for handling HTTP requests.
- dictionary: `CaseInsensitiveDict` for managing headers and cookies.

"""
import socket
import threading
from .response import *
from .httpadapter import HttpAdapter
from .dictionary import CaseInsensitiveDict

#: A dictionary mapping hostnames to backend IP and port tuples.
#: Used to determine routing targets for incoming requests.
PROXY_PASS = {
    "192.168.56.103:8080": ('192.168.56.103', 9000),
    "app1.local": ('192.168.56.103', 9001),
    "app2.local": ('192.168.56.103', 9002),
}

# Store the number of requests sent to each virtual host.
# This is used by the round-robin policy.
round_robin_index = {}
round_robin_lock = threading.Lock()


def forward_request(host, port, request):
    """
    Forwards an HTTP request to a backend server and retrieves the response.

    :params host (str): IP address of the backend server.
    :params port (int): port number of the backend server.
    :params request (bytes): incoming HTTP request.

    :rtype bytes: Raw HTTP response from the backend server.
    """

    backend = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    try:
        backend.settimeout(5)
        backend.connect((host, port))
        if isinstance(request, str):
            request = request.encode('utf-8')
        backend.sendall(request)

        response = b""
        while True:
            data = backend.recv(4096)
            if not data:
                break
            response += data

        return response

    except socket.error as e:
        print("[Proxy] Backend connection error: {}".format(e))
        return (
            "HTTP/1.1 502 Bad Gateway\r\n"
            "Content-Type: text/plain\r\n"
            "Content-Length: 11\r\n"
            "Connection: close\r\n"
            "\r\n"
            "Bad Gateway"
        ).encode('utf-8')

    finally:
        backend.close()


def resolve_routing_policy(hostname, routes):
    """
    Finds the backend for a hostname.
    If there are multiple backends, round-robin chooses one of them.

    :params hostname (str): hostname from the HTTP Host header.
    :params routes (dict): routes read from proxy.conf.
    :return: backend IP and port.
    """

    print(hostname)

    # Find the host without depending on upper/lower case.
    route = None
    for host in routes:
        if host.lower() == hostname.lower():
            route = routes[host]
            break

    if route is None:
        return None, None

    proxy_map, policy = route

    # One proxy_pass entry: use that backend directly.
    if isinstance(proxy_map, list):
        if len(proxy_map) == 0:
            return None, None
        elif len(proxy_map) == 1:
            selected_backend = proxy_map[0]
        else:
            # start_proxy.py currently reads "round-robin" as "round".
            # Accept both values so this file works with the supplied parser.
            if policy in ('round-robin', 'round', 'round_robin'):
                with round_robin_lock:
                    index = round_robin_index.get(hostname, 0)
                    selected_backend = proxy_map[index % len(proxy_map)]
                    round_robin_index[hostname] = index + 1
            else:
                selected_backend = proxy_map[0]
    else:
        selected_backend = proxy_map

    # proxy_pass has the form "IP:PORT".
    try:
        proxy_host, proxy_port = selected_backend.rsplit(':', 1)
        return proxy_host, int(proxy_port)
    except (ValueError, AttributeError):
        print("[Proxy] Invalid backend address: {}".format(selected_backend))
        return None, None


def handle_client(ip, port, conn, addr, routes):
    """
    Handles an individual client connection.
    It reads the HTTP request, finds the Host header, and forwards the request.

    :params ip (str): IP address of the proxy server.
    :params port (int): port number of the proxy server.
    :params conn (socket.socket): client connection socket.
    :params addr (tuple): client address (IP, port).
    :params routes (dict): dictionary mapping hostnames and location.
    """

    try:
        # Read the request from the client.
        request = conn.recv(4096)
        if not request:
            return

        # Decode only to read the HTTP headers. The original bytes are forwarded.
        request_text = request.decode('iso-8859-1')

        # Extract hostname from the Host header.
        hostname = None
        for line in request_text.splitlines():
            if line.lower().startswith('host:'):
                hostname = line.split(':', 1)[1].strip()
                break

        if not hostname:
            response = (
                "HTTP/1.1 400 Bad Request\r\n"
                "Content-Type: text/plain\r\n"
                "Content-Length: 11\r\n"
                "Connection: close\r\n"
                "\r\n"
                "Bad Request"
            ).encode('utf-8')
            conn.sendall(response)
            return

        print("[Proxy] {} at Host: {}".format(addr, hostname))

        # Find the backend address.
        resolved_host, resolved_port = resolve_routing_policy(hostname, routes)

        if resolved_host is None:
            response = (
                "HTTP/1.1 404 Not Found\r\n"
                "Content-Type: text/plain\r\n"
                "Content-Length: 13\r\n"
                "Connection: close\r\n"
                "\r\n"
                "404 Not Found"
            ).encode('utf-8')
        else:
            print("[Proxy] Host {} is forwarded to {}:{}".format(
                hostname, resolved_host, resolved_port
            ))
            response = forward_request(resolved_host, resolved_port, request)

        conn.sendall(response)

    except socket.error as e:
        print("[Proxy] Client connection error: {}".format(e))

    finally:
        conn.close()


def run_proxy(ip, port, routes):
    """
    Starts the proxy server and listens for incoming connections.

    The proxy accepts client connections and creates one thread for each client.

    :params ip (str): IP address to bind the proxy server.
    :params port (int): port number to listen on.
    :params routes (dict): dictionary mapping hostnames and location.
    """

    proxy = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    try:
        proxy.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        proxy.bind((ip, port))
        proxy.listen(50)
        print("[Proxy] Listening on IP {} port {}".format(ip, port))

        while True:
            conn, addr = proxy.accept()

            # Handle each client in a separate thread.
            client_thread = threading.Thread(
                target=handle_client,
                args=(ip, port, conn, addr, routes)
            )
            client_thread.start()

    except socket.error as e:
        print("Socket error: {}".format(e))

    finally:
        proxy.close()


def create_proxy(ip, port, routes):
    """
    Entry point for launching the proxy server.

    :params ip (str): IP address to bind the server.
    :params port (int): port number to listen on.
    :params routes (dict): dictionary mapping hostnames and location.
    """

    run_proxy(ip, port, routes)
