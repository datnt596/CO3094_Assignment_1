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

import base64
import json
import os
import secrets
import threading
import time
from urllib.parse import parse_qs

from daemon import StreapRous
from daemon.httpadapter import encrypt_data, decrypt_data

app = StreapRous()

PEER_TIMEOUT = 120
DEFAULT_USERS = {"admin": "1234", "alice": "1234", "bob": "1234"}

state_lock = threading.Lock()
users = dict(DEFAULT_USERS)
sessions = {}
messages = []
upload_chunks = {}
completed_files = {}
next_msg_id = 1


def _parse_body(body):
    if not body:
        return {}
    text = body.decode("utf-8", errors="replace") if isinstance(body, bytes) else str(body)
    text = text.strip()
    if not text:
        return {}
    try:
        data = json.loads(text)
        if isinstance(data, dict):
            return data
    except Exception:
        pass
    if "=" in text:
        return {k: v[-1] for k, v in parse_qs(text, keep_blank_values=True).items()}
    return {}


def _get_session_id(headers):
    for pair in (headers.get("cookie", "") if headers else "").split(";"):
        if "=" in pair:
            k, v = pair.strip().split("=", 1)
            if k.strip() == "session_id":
                return v.strip()
    return None


def _current_user(headers):
    sid = _get_session_id(headers)
    now = time.time()

    with state_lock:
        expired = [s for s, info in sessions.items() if now - info["last_seen"] > PEER_TIMEOUT]
        for s in expired:
            del sessions[s]
        if sid and sid in sessions:
            sessions[sid]["last_seen"] = now
            return sessions[sid]["username"], sid

        auth = headers.get("authorization", "") if headers else ""
        if auth.lower().startswith("basic "):
            try:
                u, p = base64.b64decode(auth.split(" ", 1)[1].strip()).decode("utf-8").split(":", 1)
                if users.get(u) == p:
                    return u, None
            except Exception:
                pass
    return None, None


def _unauth():
    return (401, {"error": "Unauthorized"}, {"WWW-Authenticate": 'Basic realm="StreapRous"'})


def _add_message(sender, to, text, kind="broadcast", file_id=None, filename=None):
    global next_msg_id
    enc = encrypt_data(text.encode("utf-8"))
    with state_lock:
        mid = next_msg_id
        next_msg_id += 1
        messages.append({
            "id": mid, "sender": sender, "to": to, "enc": enc,
            "kind": kind, "file_id": file_id, "filename": filename,
            "ts": round(time.time(), 2),
        })
    return mid


@app.route('/login', methods=['POST'])
def login(headers="guest", body="anonymous"):
    """Handle user login via JSON, form, or Basic Auth and issue session cookie."""
    data = _parse_body(body)
    username = (data.get("username") or "").strip()
    password = data.get("password") or ""
    if not username and isinstance(headers, dict):
        auth = headers.get("authorization", "")
        if auth.lower().startswith("basic "):
            try:
                username, password = base64.b64decode(auth.split(" ", 1)[1].strip()).decode("utf-8").split(":", 1)
            except Exception:
                pass
    if not username or not password:
        return (400, {"error": "Username and password required"})

    ip = headers.get("x-client-ip", "127.0.0.1") if isinstance(headers, dict) else "127.0.0.1"
    port = headers.get("x-client-port", "0") if isinstance(headers, dict) else "0"
    p2p_port = data.get("p2p_port", 0)

    with state_lock:
        if users.get(username) != password:
            return (401, {"error": "Invalid credentials"}, {"WWW-Authenticate": 'Basic realm="StreapRous"'})

        sid = secrets.token_hex(16)
        sessions[sid] = {
            "username": username,
            "ip": data.get("ip", ip),
            "port": int(port) if str(port).isdigit() else 0,
            "p2p_port": int(p2p_port) if str(p2p_port).isdigit() else 0,
            "last_seen": time.time(),
        }

    return (
        200,
        {"message": "Welcome to the RESTful TCP WebApp", "username": username, "session_id": sid},
        {"Set-Cookie": f"session_id={sid}; Path=/; HttpOnly"},
    )


@app.route('/logout', methods=['POST'])
def logout(headers="", body=""):
    sid = _get_session_id(headers)
    with state_lock:
        sessions.pop(sid, None)
    return (200, {"message": "Logged out"}, {"Set-Cookie": "session_id=; Path=/; Max-Age=0; HttpOnly"})


@app.route('/submit-info', methods=['POST'])
def submit_info(headers="", body=""):
    user, sid = _current_user(headers)
    if not user:
        return _unauth()
    data = _parse_body(body)
    ip = data.get("ip") or headers.get("x-client-ip", "127.0.0.1")
    p2p_port = int(data.get("p2p_port", 0) or 0)
    with state_lock:
        if sid and sid in sessions:
            sessions[sid]["ip"] = ip
            if p2p_port:
                sessions[sid]["p2p_port"] = p2p_port
            sessions[sid]["last_seen"] = time.time()
    return (200, {"status": "ok", "username": user})


@app.route('/get-list', methods=['GET'])
def get_list(headers="", body=""):
    user, _ = _current_user(headers)
    if not user:
        return _unauth()
    with state_lock:
        by_user = {}
        latest_ts = {}
        for info in sessions.values():
            u = info["username"]
            if u not in by_user or info["last_seen"] > latest_ts[u]:
                latest_ts[u] = info["last_seen"]
                by_user[u] = {"username": u, "ip": info["ip"], "port": info["p2p_port"] or info["port"]}
    return (200, {"user": user, "peers": sorted(by_user.values(), key=lambda x: x["username"])})


@app.route('/connect-peer', methods=['POST'])
def connect_peer(headers="", body=""):
    user, _ = _current_user(headers)
    if not user:
        return _unauth()
    target = (_parse_body(body).get("username") or "").strip()
    peer = None
    with state_lock:
        for s in sessions.values():
            if s["username"] == target:
                peer = dict(s)
                break
    if not peer:
        return (404, {"error": "Peer offline"})
    return (200, {"status": "connected", "peer": target, "ip": peer["ip"], "port": peer["p2p_port"] or peer["port"]})


@app.route('/broadcast-peer', methods=['POST'])
def broadcast_peer(headers="", body=""):
    user, _ = _current_user(headers)
    if not user:
        return _unauth()
    text = (_parse_body(body).get("text") or "").strip()
    if not text:
        return (400, {"error": "Empty message"})
    mid = _add_message(user, "ALL", text, kind="broadcast")
    return (200, {"status": "sent", "id": mid, "to": "ALL"})


@app.route('/send-peer', methods=['POST'])
def send_peer(headers="", body=""):
    user, _ = _current_user(headers)
    if not user:
        return _unauth()
    data = _parse_body(body)
    target = (data.get("to") or "").strip()
    text = (data.get("text") or "").strip()
    if not target or not text:
        return (400, {"error": "Recipient and text required"})
    mid = _add_message(user, target, text, kind="private")
    return (200, {"status": "sent", "id": mid, "to": target})


@app.route('/messages', methods=['GET'])
def get_messages(headers="", body=""):
    user, _ = _current_user(headers)
    if not user:
        return _unauth()
    qs = parse_qs(headers.get("x-query", ""), keep_blank_values=True)
    try:
        since = int(qs.get("since", ["0"])[-1])
    except ValueError:
        since = 0

    with state_lock:
        snap = [m for m in messages if m["id"] > since and (m["to"] == "ALL" or m["sender"] == user or m["to"] == user)]

    out = []
    for m in snap:
        out.append({
            "id": m["id"], "sender": m["sender"], "to": m["to"],
            "text": decrypt_data(m["enc"]).decode("utf-8"),
            "kind": m["kind"], "file_id": m["file_id"],
            "filename": m["filename"], "ts": m["ts"],
        })
    return (200, {"messages": out})


@app.route('/upload-chunk', methods=['POST'])
def upload_chunk(headers="", body=""):
    user, _ = _current_user(headers)
    if not user:
        return _unauth()
    data = _parse_body(body)
    fid = os.path.basename(str(data.get("file_id", "")).strip())
    fname = os.path.basename(str(data.get("filename", "")).strip())
    to = (data.get("to") or "ALL").strip()
    try:
        idx = int(data.get("chunk_index", -1))
        total = int(data.get("total_chunks", 0))
        raw_chunk = base64.b64decode(data.get("data_b64", "").encode("ascii"))
    except Exception:
        return (400, {"error": "Invalid chunk payload"})

    if not fid or not fname or total < 1 or not (0 <= idx < total):
        return (400, {"error": "Invalid chunk metadata"})

    enc_chunk = encrypt_data(raw_chunk)
    with state_lock:
        entry = upload_chunks.setdefault(fid, {"filename": fname, "to": to, "total": total, "chunks": {}})
        entry["chunks"][idx] = enc_chunk
        if len(entry["chunks"]) < total:
            return (200, {"status": "chunk_received", "chunk_index": idx, "received": len(entry["chunks"]), "total_chunks": total})

        raw_file = b"".join(decrypt_data(entry["chunks"][i]) for i in range(total))
        completed_files[fid] = {
            "filename": fname, "sender": user, "to": entry["to"],
            "enc_data": encrypt_data(raw_file),
        }
        del upload_chunks[fid]

    _add_message(user, to, f"Shared file: {fname} ({len(raw_file)} bytes)", kind="file", file_id=fid, filename=fname)
    return (200, {"status": "complete", "file_id": fid, "filename": fname, "size": len(raw_file)})


@app.route('/download-file', methods=['GET'])
def download_file(headers="", body=""):
    user, _ = _current_user(headers)
    if not user:
        return _unauth()
    qs = parse_qs(headers.get("x-query", ""), keep_blank_values=True)
    fid = qs.get("file_id", [""])[-1].strip()
    with state_lock:
        meta = completed_files.get(fid)
    if not meta:
        return (404, {"error": "File not found"})
    if meta["to"] != "ALL" and meta["sender"] != user and meta["to"] != user:
        return (403, {"error": "Forbidden"})
    raw = decrypt_data(meta["enc_data"])
    return (200, raw, {
        "Content-Type": "application/octet-stream",
        "Content-Disposition": f'attachment; filename="{meta["filename"]}"',
    })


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

def create_sampleapp(ip, port, interface=None):
    # Prepare and launch the RESTful application
    app.prepare_address(ip, port, interface)
    app.run()

