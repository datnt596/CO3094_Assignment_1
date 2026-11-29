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
daemon.httpadapter
~~~~~~~~~~~~~~~~~

This module provides a http adapter object to manage and persist 
http settings (headers, bodies). The adapter supports both
raw URL paths and RESTful route definitions, and integrates with
Request and Response objects to handle client-server communication.
"""

from .request import Request
from .response import Response
from .dictionary import CaseInsensitiveDict

import asyncio
import base64
import hashlib
import inspect
import time

# Import streaprous raw connection functions
from streaprous_socket.streaprous_raw_connection import (
    run_conn_recv,
    run_conn_send,
    close_connection
)

try:
    from cryptography.fernet import Fernet as _Fernet
except ImportError:
    _Fernet = None

_KEY = hashlib.sha256(b"streaprous-co3094-key").digest()
_FERNET = _Fernet(base64.urlsafe_b64encode(_KEY)) if _Fernet else None
_REASONS = {200: "OK", 201: "Created", 400: "Bad Request", 401: "Unauthorized", 403: "Forbidden", 404: "Not Found", 500: "Internal Server Error"}


def encrypt_data(data: bytes) -> bytes:
    """Encrypt bytes using cryptography.fernet.Fernet (passthrough if unavailable)."""
    raw = data if isinstance(data, bytes) else str(data).encode("utf-8")
    if _FERNET is not None:
        return _FERNET.encrypt(raw)
    return raw


def decrypt_data(token: bytes) -> bytes:
    """Decrypt bytes created by encrypt_data()."""
    raw_tok = token if isinstance(token, bytes) else str(token).encode("utf-8")
    if _FERNET is not None:
        return _FERNET.decrypt(raw_tok)
    return raw_tok


def _read_full_request(recv_fn) -> bytes:
    """Read HTTP headers and full Content-Length body using recv_fn()."""
    buf = b""
    while b"\r\n\r\n" not in buf and b"\n\n" not in buf:
        chunk = recv_fn()
        if not chunk:
            break
        buf += chunk
        if len(buf) > 65536:
            break
    sep = b"\r\n\r\n" if b"\r\n\r\n" in buf else (b"\n\n" if b"\n\n" in buf else None)
    if sep is None:
        return buf
    hdr, body = buf.split(sep, 1)
    cl = 0
    for line in hdr.decode("latin-1", errors="replace").splitlines()[1:]:
        if line.lower().startswith("content-length:"):
            try:
                cl = max(0, min(20 * 1024 * 1024, int(line.split(":", 1)[1].strip())))
            except ValueError:
                cl = 0
            break
    while len(body) < cl:
        chunk = recv_fn()
        if not chunk:
            break
        body += chunk
    return hdr + sep + body

class HttpAdapter:
    """
    A mutable :class:`HTTP adapter <HTTP adapter>` for managing client connections
    and routing requests.

    The `HttpAdapter` class encapsulates the logic for receiving HTTP requests,
    dispatching them to appropriate route handlers, and constructing responses.
    It supports RESTful routing via hooks and integrates with :class:`Request <Request>` 
    and :class:`Response <Response>` objects for full request lifecycle management.

    Attributes:
        ip (str): IP address of the client.
        port (int): Port number of the client.
        conn (socket): Active socket connection.
        connaddr (tuple): Address of the connected client.
        routes (dict): Mapping of route paths to handler functions.
        request (Request): Request object for parsing incoming data.
        response (Response): Response object for building and sending replies.
        conn_info (conn_struct): streaprous connection info for raw socket.
        raw_socket (socket): Raw socket for streaprous communication.
    """

    __attrs__ = [
        "ip",
        "port",
        "conn",
        "connaddr",
        "routes",
        "request",
        "response",
        "conn_info",
        "raw_socket",
    ]

    def __init__(self, ip, port, conn, connaddr, routes):
        """
        Initialize a new HttpAdapter instance.

        :param ip (str): IP address of the client.
        :param port (int): Port number of the client.
        :param conn (socket): Active socket connection.
        :param connaddr (tuple): Address of the connected client.
        :param routes (dict): Mapping of route paths to handler functions.
        """

        #: IP address.
        self.ip = ip
        #: Port.
        self.port = port
        #: Connection
        self.conn = conn
        #: Conndection address
        self.connaddr = connaddr
        #: Routes
        self.routes = routes
        #: Request
        self.request = Request()
        #: Response
        self.response = Response()
        #: streaprous connection info
        self.conn_info = None
        #: raw socket for streaprous communication
        self.raw_socket = None

    def _handle_request(self, raw_data, routes):
        """Parse request, invoke route handler or serve static file."""
        req = self.request
        resp = self.response
        req.prepare(raw_data.decode("utf-8", errors="replace"), routes)
        if not req.method:
            return resp.build_dynamic({"error": "Bad Request"}, 400, "Bad Request")

        if self.connaddr:
            req.headers["x-client-ip"] = str(self.connaddr[0])
            req.headers["x-client-port"] = str(self.connaddr[1])

        try:
            if req.hook:
                res = asyncio.run(req.hook(req.headers, req.body)) if inspect.iscoroutinefunction(req.hook) else req.hook(req.headers, req.body)
                if isinstance(res, bytes) and res.startswith(b"HTTP/1."):
                    response = res
                elif isinstance(res, tuple) and len(res) == 3:
                    st, payload, extra = res
                    ct = "application/json"
                    for k, v in (extra or {}).items():
                        if k.lower() == "content-type":
                            ct = v
                            break
                    response = resp.build_dynamic(payload, st, _REASONS.get(st, "OK"), ct, extra)
                elif isinstance(res, tuple) and len(res) == 2:
                    st, payload = res
                    response = resp.build_dynamic(payload, st, _REASONS.get(st, "OK"))
                else:
                    response = resp.build_dynamic(res)
            else:
                response = resp.build_response(req)
        except Exception as e:
            print("[HttpAdapter] Error building response: {}".format(e))
            response = b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n"

        return response

    def handle_client(self, conn, addr, routes):
        """
        Handle an incoming client connection.

        This method reads the request from the socket, prepares the request object,
        invokes the appropriate route handler if available, builds the response,
        and sends it back to the client.

        :param conn (socket): The client socket connection.
        :param addr (tuple): The client's address.
        :param routes (dict): The route mapping for dispatching requests.
        """
        self.conn = conn
        self.connaddr = addr
        print("[HttpAdapter] Invoke handle_client connection {}".format(addr))

        raw_data = _read_full_request(lambda: conn.recv(4096))
        if raw_data:
            response = self._handle_request(raw_data, routes)
            conn.sendall(response)
        conn.close()

    def handle_client_raw(self, raw_socket, conn_info, routes):
        """
        Handle an incoming client connection using streaprous raw connection.

        This method reads the request from the raw socket, prepares the request object,
        invokes the appropriate route handler if available, builds the response,
        and sends it back to the client using raw sockets.

        :param raw_socket (socket): The raw socket for communication.
        :param conn_info (conn_struct): The connection info for the client.
        :param routes (dict): The route mapping for dispatching requests.
        """
        self.raw_socket = raw_socket
        self.conn_info = conn_info
        self.connaddr = (conn_info.client_ip, conn_info.client_port)
        print("[HttpAdapter] Invoke handle_client_raw for {}:{}".format(conn_info.client_ip, conn_info.client_port))

        data = _read_full_request(lambda: run_conn_recv(raw_socket, conn_info, timeout=15.0))
        if not data:
            print("[HttpAdapter] No data received or connection closed")
            close_connection(raw_socket, conn_info)
            return

        response = self._handle_request(data, routes)
        print(f"[HttpAdapter] HTTP Response ({len(response)} bytes): {response[:200]}")
        run_conn_send(raw_socket, conn_info, response)
        time.sleep(0.05)
        close_connection(raw_socket, conn_info)

    async def handle_client_coroutine(self, reader, writer):
        """
        Handle an incoming client connection using stream reader writer asynchronously.

        This method reads the request from the socket, prepares the request object,
        invokes the appropriate route handler if available, builds the response,
        and sends it back to the client.
        """
        addr = writer.get_extra_info("peername")
        self.connaddr = addr
        print("[HttpAdapter] Invoke handle_client_coroutine connection {})".format(addr))

        msg = await reader.read(65536)
        if not msg:
            writer.close()
            return
        response = self._handle_request(msg, self.routes or {})

        # Send all the response asynchronously
        writer.write(response)
        await writer.drain()
        writer.close()

    @property
    def extract_cookies(self, req, resp):
        """
        Build cookies from the :class:`Request <Request>` headers.

        :param req:(Request) The :class:`Request <Request>` object.
        :param resp: (Response) The res:class:`Response <Response>` object.
        :rtype: cookies - A dictionary of cookie key-value pairs.
        """
        cookies = {}
        for header in headers:
            if header.startswith("Cookie:"):
                cookie_str = header.split(":", 1)[1].strip()
                for pair in cookie_str.split(";"):
                    key, value = pair.strip().split("=")
                    cookies[key] = value
        return cookies

    def build_response(self, req, resp):
        """Builds a :class:`Response <Response>` object 

        :param req: The :class:`Request <Request>` used to generate the response.
        :param resp: The  response object.
        :rtype: Response
        """
        response = Response()

        # Set encoding.
        response.encoding = get_encoding_from_headers(response.headers)
        response.raw = resp
        response.reason = response.raw.reason

        if isinstance(req.url, bytes):
            response.url = req.url.decode("utf-8")
        else:
            response.url = req.url

        # Add new cookies from the server.
        response.cookies = extract_cookies(req)

        # Give the Response some context.
        response.request = req
        response.connection = self

        return response

    def build_json_response(self, req, resp):
        """Builds a :class:`Response <Response>` object from JSON data

        :param req: The :class:`Request <Request>` used to generate the response.
        :param resp: The  response object.
        :rtype: Response
        """
        response = Response(req)

        # Set encoding.
        response.raw = resp

        if isinstance(req.url, bytes):
            response.url = req.url.decode("utf-8")
        else:
            response.url = req.url

        # Give the Response some context.
        response.request = req
        response.connection = self

        return response


    # def get_connection(self, url, proxies=None):
        # """Returns a url connection for the given URL. 

        # :param url: The URL to connect to.
        # :param proxies: (optional) A Requests-style dictionary of proxies used on this request.
        # :rtype: int
        # """

        # proxy = select_proxy(url, proxies)

        # if proxy:
            # proxy = prepend_scheme_if_needed(proxy, "http")
            # proxy_url = parse_url(proxy)
            # if not proxy_url.host:
                # raise InvalidProxyURL(
                    # "Please check proxy URL. It is malformed "
                    # "and could be missing the host."
                # )
            # proxy_manager = self.proxy_manager_for(proxy)
            # conn = proxy_manager.connection_from_url(url)
        # else:
            # # Only scheme should be lower case
            # parsed = urlparse(url)
            # url = parsed.geturl()
            # conn = self.poolmanager.connection_from_url(url)

        # return conn


    def add_headers(self, request):
        """
        Add headers to the request.

        This method is intended to be overridden by subclasses to inject
        custom headers. It does nothing by default.

        
        :param request: :class:`Request <Request>` to add headers to.
        """
        pass

    def build_proxy_headers(self, proxy):
        """Returns a dictionary of the headers to add to any request sent
        through a proxy. 

        :class:`HttpAdapter <HttpAdapter>`.

        :param proxy: The url of the proxy being used for this request.
        :rtype: dict
        """
        headers = {}
        #
        # TODO: build your authentication here
        #       username, password =...
        # we provide dummy auth here
        #
        username, password = ("user1", "password")

        if username:
            headers["Proxy-Authorization"] = (username, password)

        return headers
