# StreApRous - Stream-based Webapp Routing

Client-server collaboration app for CO3093/CO3094 Computer Networks (HCMUT), Assignment 1.

It is written in Python using low-level sockets (`SOCK_RAW` and `SOCK_STREAM`) and the standard library. It does not use Flask, Django or WebSocket libraries.

The system has four layers:

1. **Browser client** (`www/index.html`): plain HTML and vanilla JavaScript using `fetch()`.
2. **Reverse proxy** (`start_proxy.py`, `daemon/proxy.py`): listens on port 8080 and forwards requests by `Host`, with round-robin load balancing.
3. **HTTP engine and chat app** (`daemon/`, `apps/sampleapp.py`): the HTTP server on port 9000 and the collaboration app on port 2026.
4. **Raw TCP transport** (`streaprous_socket/`): builds its own IPv4 and TCP headers on a Linux raw socket. On `127.0.0.1` the server uses a normal `SOCK_STREAM` socket instead, so it runs on Windows without `sudo`.

## Requirements

- Python 3 (tested with 3.12)
- Optional: `pip3 install cryptography netifaces`
  - Without `cryptography`, chat messages and files are stored unencrypted.
  - Without `netifaces`, the network interface is chosen from platform defaults.
- Raw socket mode only: Linux or WSL2, `sudo` and `iptables`

## Running

### 1. Chat app on localhost

```bash
python3 start_sampleapp.py --server-ip 127.0.0.1 --server-port 2026
```

Open `http://127.0.0.1:2026/` in two or more browser tabs. Sign in using the form on the page with one of these accounts:

- `alice` / `1234`
- `bob` / `1234`
- `admin` / `1234`

If the browser shows a login popup, cancel it and use the form. The popup sends Basic Auth but does not create a session cookie.

### 2. Reverse proxy with round-robin

Run each command in its own terminal:

```bash
python3 start_backend.py --server-ip 127.0.0.1 --server-port 9001
python3 start_backend.py --server-ip 127.0.0.1 --server-port 9002
python3 start_proxy.py --server-ip 127.0.0.1 --server-port 8080
curl -H "Host: app2.local" http://127.0.0.1:8080/
```

Repeated requests alternate between ports 9001 and 9002. The host rules are in `config/proxy.conf`:

| Host             | Forwarded to                                 |
| ---------------- | -------------------------------------------- |
| `127.0.0.1:8080` | `127.0.0.1:2026` (chat app)                  |
| `app1.local`     | `127.0.0.1:9000`                             |
| `app2.local`     | `127.0.0.1:9001` and `127.0.0.1:9002` (round-robin) |

An unknown host gets `404 Not Found`. A backend that is down gives `502 Bad Gateway`.

### 3. Raw socket mode (Linux / WSL2)

```bash
sudo apt install -y python3 python3-pip net-tools iptables curl
hostname -I    # find <LINUX_IP>
sudo python3 start_backend.py --server-ip <LINUX_IP> --server-port 9000
sudo python3 start_sampleapp.py --server-ip <LINUX_IP> --server-port 2026
curl -v http://<LINUX_IP>:9000/
```

No kernel socket listens on the port, so the kernel would answer each client SYN with a RST and reset the connection. To stop this, the start scripts add the rule below, unless it is already there. On macOS they use `pfctl` instead.

```bash
iptables -A OUTPUT -p tcp --sport <PORT> --tcp-flags RST RST -j DROP
```

If the rule has no effect on WSL2, switch to `iptables-legacy`:

```bash
sudo update-alternatives --set iptables /usr/sbin/iptables-legacy
```

## Project layout

```
__init__.py
start_backend.py      HTTP server (default port 9000), adds the RST-drop rule
start_proxy.py        Reverse proxy (default port 8080)
start_sampleapp.py    Chat app (default port 2026)
apps/
  sampleapp.py        Login, peer list, chat and file transfer routes
config/
  proxy.conf          Virtual hosts and backend pools
daemon/
  backend.py          Server loop, one thread per client; raw or standard socket
  httpadapter.py      Reads full requests, calls routes, encrypts stored data
  request.py          Parses request line, query, headers, cookies, Basic Auth
  response.py         Builds static and dynamic responses, MIME types
  proxy.py            Forwards requests, round-robin per host
  streaprous.py       @app.route decorator
  dictionary.py       Case-insensitive header dict
  utils.py            URL auth helper
streaprous_socket/
  streaprous_raw_connection.py     IPv4/TCP headers, handshake, retransmission, rwnd, cwnd
  streaprous_packet_dispatcher.py  Reads the raw socket and routes packets to each connection's queue
www/                  index.html (chat UI), form.html, login.html
static/               styles.css and images
cert/, db/            Reserved, empty
```

## Raw TCP transport

`create_raw_socket()` opens `AF_INET, SOCK_RAW, IPPROTO_TCP` with `IP_HDRINCL`. The server then writes both headers itself, in network byte order:

- **IPv4 header:** 20 bytes, packed as `!BBHHHBBH4s4s`
- **TCP header:** 20 bytes, packed as `!HHLLBBHHH`

The TCP checksum covers a 12-byte pseudo-header, the TCP header and the payload.

The handshake works like this:

1. `accept()` reads a SYN.
2. It replies with SYN-ACK. The server's sequence number starts at 2000.
3. It waits up to 10 s for the final ACK. When the ACK arrives, the connection is `ESTABLISHED`.

| Setting                | Value |
| ---------------------- | ----- |
| MSS                    | 1000 bytes, so each IP packet is at most 1040 bytes |
| Data segment flags     | PSH+ACK (`0x18`) |
| Initial RTO            | 1.0 s, doubles on each timeout, up to 8 s |
| Retries per segment    | 5, then `run_conn_send()` gives up and returns -1 |
| Initial cwnd           | 2 × MSS |
| Initial ssthresh       | 65535 |
| Advertised window      | Free space in the receive queue, at most 65535 |
| Idle connection reaper | 60 s |

How the server sends and receives data:

- **Retransmission:** each sent segment stays in an unacked list until a cumulative ACK covers it. On a timeout, the server sets `ssthresh = max(cwnd/2, 2·MSS)`, resets `cwnd` to one MSS, doubles the RTO and resends the oldest segment.
- **Congestion control:** during slow start, `cwnd` grows by one MSS per new ACK. Above `ssthresh`, it grows by `MSS²/cwnd` per ACK (AIMD).
- **Fast retransmit:** after 3 duplicate ACKs, the oldest segment is sent again right away.
- **Flow control:** the data in flight never exceeds `max(MSS, min(rwnd, cwnd))`.
- **Duplicates:** a packet with a sequence number below the expected one is answered with an ACK and dropped.

MSS was 1400 at first. On WSL2 this made `sendto()` fail with `[Errno 90] Message too long`, and the browser got an empty response. Lowering MSS to 1000 fixed it.

All connections share one raw socket. To keep threads from stealing each other's packets, one dispatcher thread does every `recvfrom()` and puts each packet in that connection's queue. Separate locks protect:

- the dispatcher queues
- handshakes in progress
- the connection table
- the round-robin counter
- the chat app state

## Chat app API

All routes are in `apps/sampleapp.py`. Login uses an `HttpOnly` `session_id` cookie.

The page polls `/get-list` and `/messages` every 2 s, and sends `/submit-info` every 15 s as a heartbeat. A session with no activity for 120 s expires.

| Route                 | Login    | Input | Result |
| --------------------- | -------- | ----- | ------ |
| `POST /login`         | No       | `{username, password}` or Basic Auth | `200` and `Set-Cookie`, or `401` |
| `POST /logout`        | Optional | cookie | Removes the session and clears the cookie |
| `POST /submit-info`   | Yes      | `{ip, p2p_port}` | Heartbeat; updates the peer's address |
| `GET /get-list`       | Yes      | - | Online peers, sorted by username |
| `POST /connect-peer`  | Yes      | `{username}` | That peer's IP and port, or `404` |
| `POST /broadcast-peer`| Yes      | `{text}` | Message to everyone |
| `POST /send-peer`     | Yes      | `{to, text}` | Private message for the sender and the recipient |
| `GET /messages`       | Yes      | `?since=<id>` | Messages newer than `id` that this user may see |
| `POST /upload-chunk`  | Yes      | `{file_id, filename, to, chunk_index, total_chunks, data_b64}` | Stores one chunk. After the last chunk, rebuilds the file in `chunk_index` order and posts a download link in the chat |
| `GET /download-file`  | Yes      | `?file_id=<id>` | Sends the file if this user may download it |
| `POST /echo`, `PUT /hello` | No  | JSON | Sample routes from the starter code (`/hello` is `async def`) |

The browser splits each file into 32 KB (32768-byte) chunks and uploads them one by one, with a progress bar.

Messages, chunks and finished files are kept in memory. They are encrypted with `cryptography.fernet.Fernet` using `encrypt_data()` and `decrypt_data()` in `daemon/httpadapter.py`. Request bodies are capped at 20 MB.

## Testing

These checks were run on Windows (loopback) and on WSL2 in raw socket mode:

| Test | Result |
| ---- | ------ |
| Raw TCP send through a fake socket (`GET /`) | 12 packets, each at most 1040 B, valid checksums, the full 8007 B response, then FIN |
| Handshake, duplicate packets, a dropped packet, 3 duplicate ACKs | Duplicate packets are dropped; the lost segment is resent by RTO; fast retransmit fires |
| HTTP parser and static files | Query, cookies and Basic Auth are parsed; `/` and `/static/css/styles.css` return `200` |
| Proxy round-robin | `Host: app2.local` requests go to backends 1, 2, 1, 2 |
| Login and chat on loopback | `401` for a wrong user; cookie login works; 15 clients at once; private messages stay private |
| 100,000-byte file upload and download | The downloaded file is identical to the original |
| Truncated HTTP request | `400 Bad Request`; the server keeps running |
| Live WSL2 raw socket on port 9000 and 2026 | Handshake, HTTP and browser chat work from Windows `curl.exe` and Edge |

## License

See [LICENSE](LICENSE). For educational use in CO3093/CO3094 only.
