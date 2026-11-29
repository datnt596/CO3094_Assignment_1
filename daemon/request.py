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
daemon.request
~~~~~~~~~~~~~~~~~

This module provides a Request object to manage and persist 
request settings (cookies, auth, proxies).
"""
import base64
from urllib.parse import unquote
from .dictionary import CaseInsensitiveDict

class Request():
    """The fully mutable "class" `Request <Request>` object,
    containing the exact bytes that will be sent to the server.

    Instances are generated from a "class" `Request <Request>` object, and
    should not be instantiated manually; doing so may produce undesirable
    effects.

    Usage::

      >>> import deamon.request
      >>> req = request.Request()
      ## Incoming message obtain aka. incoming_msg
      >>> r = req.prepare(incoming_msg)
      >>> r
      <Request>
    """
    __attrs__ = [
        "method",
        "url",
        "headers",
        "body",
        "_raw_headers",
        "_raw_body",
        "reason",
        "cookies",
        "body",
        "routes",
        "hook",
    ]

    def __init__(self):
        #: HTTP verb to send to the server.
        self.method = None
        #: HTTP URL to send the request to.
        self.url = None
        #: HTTP version.
        self.version = "HTTP/1.1"
        #: dictionary of HTTP headers.
        self.headers = CaseInsensitiveDict()
        #: HTTP path
        self.path = None
        #: Query string
        self.query = ""
        # The cookies set used to create Cookie header
        self.cookies = {}
        #: Basic auth tuple (username, password)
        self.auth = None
        #: request body to send to the server.
        self.body = ""
        # The raw header
        self._raw_headers = ""
        #: The raw body
        self._raw_body = ""
        #: Routes
        self.routes = {}
        #: Hook point for routed mapped-path
        self.hook = None

    def extract_request_line(self, request):
        try:
            lines = request.splitlines()
            first_line = lines[0]
            method, path, version = first_line.split()
            if '?' in path:
                path, self.query = path.split('?', 1)
            else:
                self.query = ""
            path = unquote(path)

            if path == '/':
                path = '/index.html'
        except Exception:
            return None, None, None

        return method.upper(), path, version
             
    def prepare_headers(self, request):
        """Prepares the given HTTP headers."""
        headers = CaseInsensitiveDict()
        if not request:
            return headers
        lines = request.splitlines()
        for line in lines[1:]:
            if ':' in line:
                key, val = line.split(':', 1)
                headers[key.strip()] = val.strip()
        return headers

    def fetch_headers_body(self, request):
        """Prepares the given HTTP headers."""
        # Split request into header section and body section
        if "\r\n\r\n" in request:
            parts = request.split("\r\n\r\n", 1)
        elif "\n\n" in request:
            parts = request.split("\n\n", 1)
        else:
            parts = [request, ""]

        _headers = parts[0]
        _body = parts[1] if len(parts) > 1 else ""
        return _headers, _body

    def prepare(self, request, routes=None):
        """Prepares the entire request with the given parameters."""

        # Prepare the request line from the request header
        self.method, self.path, self.version = self.extract_request_line(request)
        if not self.method:
            return
        print("[Request] {} path {} version {}".format(self.method, self.path, self.version))

        self._raw_headers, self._raw_body = self.fetch_headers_body(request)
        self.headers = self.prepare_headers(self._raw_headers)
        self.body = self._raw_body
        if self.query:
            self.headers['x-query'] = self.query
        print("[Request] Parsed headers: {}".format(dict(self.headers)))

        if routes:
            self.routes = routes
            print("[Request] Routing METHOD {} path {}".format(self.method, self.path))
            self.hook = routes.get((self.method, self.path))

        cookies = self.headers.get('cookie', '')
        self.cookies = {}
        for pair in cookies.split(';'):
            if '=' in pair:
                k, v = pair.strip().split('=', 1)
                self.cookies[k.strip()] = v.strip()

        self.prepare_auth(self.headers.get('authorization', ''))
        return

    def prepare_body(self, data, files=None, json=None):
        self.body = data if data is not None else ""
        self.prepare_content_length(self.body)
        return

    def prepare_content_length(self, body):
        self.headers["Content-Length"] = str(len(body) if body else 0)
        return

    def prepare_auth(self, auth, url=""):
        self.auth = None
        if isinstance(auth, str) and auth.lower().startswith('basic '):
            try:
                decoded = base64.b64decode(auth.split(' ', 1)[1].strip()).decode('utf-8')
                if ':' in decoded:
                    self.auth = tuple(decoded.split(':', 1))
            except Exception:
                pass
        return self.auth

    def prepare_cookies(self, cookies):
            self.headers["Cookie"] = cookies
