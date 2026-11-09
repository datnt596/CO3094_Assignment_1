# LAB 4 SPRINT: WORK DIVISION & QUICKSTART GUIDE
## Focus: Raw TCP Features + Baseline HTTP Implementation
**Course**: Computer Networks (CO3093 / CO3094) — HCMUT  
**Sprint Duration**: Lead-up to Lab 4 Week (November 16 – 20, 2026, depending on lab session)  
**Team Size**: 6 Members (TV1 – TV6)  
**Base Codebase**: `CO3094_streaprous`  
**Reference Document**: `CO3094_assignment_streaprous.pdf`

---

## 1. Executive Summary & Strategy

> [!IMPORTANT]
> **Instructor Directive for Lab 4:**
> *"We check the implementation of TCP features only, and leave the remaining work application later if you have not completed it. Lab 4 the scoring of your TCP implementation must be the raw socket included HTTP over raw socket."*

* **The Goal for this week**: Pass the **Lab 4 in-person oral & live-code defense**.
* **What is in scope**: 
  1. The raw TCP stack in `streaprous_socket` (3-way handshake + Transport Theory: Reliability, Flow Control, Congestion Control).
  2. Baseline HTTP server in `daemon` (parsing `GET /` and returning `index.html` with headers).
* **What is frozen/deferred**: Multi-user chat, P2P channel routing, file transfer chunking, and complex web UI.

---

## 2. Team Work Allocation (100% Native Starter Files, 1 Person = 1 File)

To ensure **100% compliance with the instructor's starter codebase** (zero extra/foreign files created in the framework) while guaranteeing **strictly no more than 1 person edits any file** (zero Git merge conflicts), the 6 members exclusively own the 6 canonical files provided in the LMS zip:

```
CO3094_streaprous/
├── streaprous_socket/
│   └── streaprous_raw_connection.py  <-- TV1 ONLY (Raw TCP Handshake, Retransmission & Dynamic Window)
│
└── daemon/
    ├── backend.py                    <-- TV2 ONLY (Backend Concurrency, Multi-threading & Error Handling)
    ├── proxy.py                      <-- TV3 ONLY (Reverse Proxy Daemon & Virtual Host Routing)
    ├── request.py                    <-- TV4 ONLY (HTTP Request Line, Header Parsing & Cookies)
    ├── response.py                   <-- TV5 ONLY (HTTP Response Builder, MIME Types & File Loader)
    └── httpadapter.py                <-- TV6 ONLY (HTTP Adapter Raw Socket Bridge & Test Verification)
```

### Member Ownership & Lab 4 Deliverables (Option A)

| Member | 100% Exclusive Native File | Focus Area | Key Deliverables for Lab 4 |
| :---: | :--- | :--- | :--- |
| **TV1** | `streaprous_socket/streaprous_raw_connection.py` | **Raw TCP Transport Engine** | • Controls 3-way handshake (`accept()`).<br>• Implements unacked send queue & Retransmission Timeout (RTO).<br>• Replaces hardcoded `window = 5840` with dynamic advertised window & parses peer `rwnd`. |
| **TV2** | `daemon/backend.py` | **Backend Daemon & Concurrency** | • Manages multi-threaded client connection lifecycle (`handle_client`, `handle_client_callback`).<br>• Implements graceful connection error resilience (`clean_expired_connections`).<br>• Ensures worker threads don't block on raw socket streams. |
| **TV3** | `daemon/proxy.py` | **Reverse Proxy & Routing** | • Implements multi-threaded client listener in `run_proxy()`.<br>• Parses virtual hosts and proxy pass directives from `config/proxy.conf`.<br>• Implements `dist_policy round-robin` load balancing across backends. |
| **TV4** | `daemon/request.py` | **HTTP Request & State** | • Implements `fetch_headers_body(request)` (split on `\r\n\r\n`).<br>• Parses HTTP request line (`GET / HTTP/1.1`) and header key-values.<br>• Implements Cookie parsing (RFC 6265) and Basic Auth decoding. |
| **TV5** | `daemon/response.py` | **HTTP Response & File Loader** | • Implements `build_content(path, base_dir)` to load `www/index.html` from disk.<br>• Builds valid HTTP response headers (`HTTP/1.1 200 OK`, `Content-Length`, `Content-Type`).<br>• Resolves MIME types for HTML, CSS, and static assets. |
| **TV6** | `daemon/httpadapter.py`<br>*(+ `tests/test_backend.sh`)* | **HTTP Adapter Bridge & QA** | • Connects raw socket bytes from `run_conn_recv()` to `Request`, invokes route, and transmits via `run_conn_send()` in `handle_client_raw()`.<br>• Sets up WSL2/Linux environment with `sudo` permissions.<br>• Automates `curl` verification and captures Wireshark `.pcap` traces. |

---

---

## 3. Quickstart: How to Run the Code

> [!WARNING]
> Raw sockets (`SOCK_RAW`) require **Linux with root (`sudo`)** privileges. Standard Windows will block raw TCP packet injection. Use **WSL2 (Ubuntu)** or a Linux VM.

### Step 1: Install Dependencies
```bash
sudo apt update
sudo apt install python3 python3-pip net-tools tshark -y
pip3 install netifaces
```

### Step 2: Run the Backend HTTP Server
```bash
cd CO3094_streaprous/CO3094_streaprous
sudo python3 start_backend.py --server-ip 127.0.0.1 --server-port 9000
```

### Step 3: Test from Another Terminal / Browser
```bash
# In a second terminal:
curl -v http://127.0.0.1:9000/
# Or open in your browser:
# http://127.0.0.1:9000/
```

---

## 4. 7-Day Sprint Timeline

| Day | Focus | Target Milestone |
| :---: | :--- | :--- |
| **Day 1** | **Setup & Sanity Check** | All 6 members have WSL2/Linux running. `start_backend.py` boots up and logs `accept` loop. |
| **Day 2** | **Squad Parallel Coding** | • Squad A begins unacked packet queue & window tracking.<br>• Squad B fills `fetch_headers_body` and `build_content`. |
| **Day 3** | **Core Transport Complete** | • TV1/TV2/TV3 test retransmission timer on dropped mock packet.<br>• TV4/TV5 test HTTP request parsing on mock HTTP string. |
| **Day 4** | **Merge & End-to-End Test** | Merge Squad A and Squad B code. `curl http://127.0.0.1:9000/` successfully returns `index.html`. |
| **Day 5** | **Wireshark Capture** | TV6 captures `.pcap` files showing: (1) SYN/SYN-ACK/ACK, (2) HTTP Data segments, (3) Retransmission. |
| **Day 6** | **Edge Cases & Stability** | Test rapid refreshes, client disconnects (`clean_expired_connections`), and invalid HTTP requests. |
| **Day 7** | **Dry-Run Oral Defense** | 30-minute team rehearsal. Every member explains their assigned functions. |

---

## 5. Lab 4 Oral Defense Questions to Prepare For

1. **How does raw socket bypass the OS kernel TCP stack?**
   - *Answer:* Standard sockets use `SOCK_STREAM` where the kernel constructs TCP headers. `SOCK_RAW` with `IPPROTO_TCP` gives the application direct byte-level control to construct IP (`struct.pack('!BBHHHBBH4s4s', ...)`) and TCP (`struct.pack('!HHLLBBHHH', ...)`) headers.
2. **How does the 3-Way Handshake work in `streaprous_raw_connection.py`?**
   - *Answer:* `accept()` listens for incoming SYN (`flags & 0x02`), responds with SYN-ACK (`flags = 0x12`), advances `server_seq`, and waits for the client ACK (`flags & 0x10`).
3. **How is Flow Control enforced?**
   - *Answer:* The receiver advertises its available buffer space in the 16-bit `window` field. The sender cannot have more in-flight (unacked) bytes than `rwnd`.
4. **How does Congestion Control differ from Flow Control?**
   - *Answer:* Flow control protects the *receiving host* from buffer overflow (`rwnd`). Congestion control protects the *network* from packet loss/bottlenecks (`cwnd`). Effective window is $\min(\text{rwnd}, \text{cwnd})$.
