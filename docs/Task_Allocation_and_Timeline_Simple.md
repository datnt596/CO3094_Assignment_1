# MASTER TASK ALLOCATION & TIMELINE (STREAPROUS EDITION)
## Distributed Stream-based HTTP Server & Hybrid P2P Chat Application
**Course**: Computer Networks (CO3093 / CO3094) — HCMUT  
**Base Framework**: `CO3094_streaprous` (StreamAppRoutes Architecture)  
**Team Size**: 6 Members (TV1 – TV6)  
**Target Deadlines**: 
* **Milestone 1 (Lab 4 Checkpoint)**: In-Person Raw TCP + Baseline HTTP Validation (Week of Nov 16 – 20, 2026, during assigned lab session)
* **Milestone 2 (Final Submission)**: Full StreApRous Hybrid P2P Chat & Technical Report (**TBD / Not Yet Confirmed**, expected after Lab 4 week; Nov 17 was a tentative placeholder)

---

## 1. System Architecture & Canonical Repository Structure

Following the official specification in `CO3094_assignment_streaprous.pdf`, all components are organized into a modular, multi-process architecture:

```
CO3094_Assignment1/               <-- Root of Private Git Repository
├── streaprous_socket/             # [SQUAD A: Transport Layer]
│   ├── streaprous_raw_connection.py  # (TV1 EXCLUSIVE) Raw TCP 3-way handshake, RTO Retransmission & Dynamic Window
│   └── streaprous_packet_dispatcher.py # Threaded raw packet sniffer & per-connection queues
│
├── daemon/                        # [SQUAD B: HTTP Engine & Proxy]
│   ├── backend.py                 # (TV2 EXCLUSIVE) Multi-threaded worker pool, concurrency & connection reaper
│   ├── proxy.py                   # (TV3 EXCLUSIVE) Reverse proxy daemon, proxy_pass & round-robin load balancer
│   ├── request.py                 # (TV4 EXCLUSIVE) HTTP request parser, RFC 2617 Basic Auth & RFC 6265 Cookies
│   ├── response.py                # (TV5 EXCLUSIVE) HTTP response formatter, MIME types & index.html file loader
│   ├── httpadapter.py             # (TV6 EXCLUSIVE) HTTP adapter raw socket bridge, test harness & PCAP QA
│   ├── dictionary.py              # CaseInsensitiveDict for HTTP headers
│   └── streaprous.py              # Micro-framework router for REST routes
│
├── apps/                          # [SQUAD B: Application Layer]
│   └── sampleapp.py               # (TV5 - Phase 2) StreApRous REST endpoints (P2P discovery & messaging)
│
├── config/
│   └── proxy.conf                 # (TV3 - Phase 2) Virtual host & backend pool routing rules
│
├── www/ & static/                 # [Web Interface]
│   ├── www/index.html             # (TV5 - Phase 2) Vanilla JavaScript client UI (AJAX fetch)
│   └── static/css, images, js     # Static web assets
│
├── tests/                         # [SQUAD B: Testing & Simulation]
│   └── test_system.py             # (TV6) Automated test suite & PCAP verification
│
├── docs/                          # [Documentation]
│   ├── CO3094_assignment_streaprous.pdf
│   ├── Lab4_Work_Division_and_Quickstart.md
│   └── Technical_Report.pdf       # (TV6 - Phase 2) Final 10-page technical explanation report
│
├── start_backend.py               # Main launcher: Backend server process
├── start_proxy.py                 # Main launcher: Reverse proxy process
├── start_sampleapp.py             # Main launcher: StreApRous webapp process
├── requirements.txt               # Dependencies (netifaces, cryptography)
└── README.md                      # (TV6) Setup & deployment instructions
```

---

## 2. Master Work Allocation Matrix (100% Native Starter Files, 1 Person = 1 File)

| Member | Assigned Role | Exclusive Phase 1 File (Lab 4) | Exclusive Phase 2 File (Final) | Assigned 10-Point Milestones | Score |
| :---: | :--- | :--- | :--- | :--- | :---: |
| **TV1** | **Transport Reliability Lead** | `streaprous_raw_connection.py` | `streaprous_raw_connection.py` | **Step 2** (Handshake) & **Step 6** (Reliable Transfer) | 2.0 pts |
| **TV2** | **Backend Concurrency Lead** | `daemon/backend.py` | `daemon/backend.py` | **Step 4** (Concurrency) & **Step 7** (Resilience & Error Handling) | 2.0 pts |
| **TV3** | **Reverse Proxy & Routing Lead** | `daemon/proxy.py` | `daemon/proxy.py` & `proxy.conf` | **Step 5** (Streaming & Reverse Proxy Load Balancing) | 1.5 pts |
| **TV4** | **HTTP Parser & State Lead** | `daemon/request.py` | `daemon/request.py` | **Step 1** (Protocol Design) & **Step 3** (Auth & Cookies) | 2.0 pts |
| **TV5** | **HTTP Response & REST Web UI Lead**| `daemon/response.py` | `apps/sampleapp.py` & `www/` | **Step 5** (P2P Chat Routing) & **Step 9** (Client JS Web UI) | 1.5 pts |
| **TV6** | **HTTP Adapter, QA & Report Lead** | `daemon/httpadapter.py` | `tests/` & `Technical_Report.pdf` | **Step 8** (Payload Security) & **Step 10** (Testing & Code Quality) | 1.0 pt |
| **TOTAL** | **Fair & Balanced Workload** | **6 Native Framework Files** | **6 Native Framework Files** | **All 10 Milestones Addressed Across 2 Phases** | **10.0 pts** |

---

## 3. Individual Member Detailed Work Breakdown

### 3.1 TV1 — Transport Reliability & Retransmission Lead
* **Primary Codebase**: `streaprous_socket/streaprous_raw_connection.py`
* **Phase 1 Tasks (Lab 4 Sprint — Next 7 Days)**:
  1. Inspect `send_tcp_data_segment()` and `run_conn_send()`.
  2. Implement an in-memory **unacknowledged packet send queue** tracking `(seq_num, payload, timestamp)`.
  3. Implement **Retransmission Timeout (RTO)** timer (initial $RTO = 1.0\,\text{s}$).
  4. On timeout without ACK: retransmit the unacknowledged TCP segment.
  5. On ACK received: remove acknowledged segments from the send queue and advance sequence tracking.
* **Phase 2 Tasks (Post-Lab 4 $\rightarrow$ Final Submission)**:
  1. Implement reliable data chunking and reassembly over the raw stream (Step 6).
  2. Implement graceful TCP connection termination: sending `FIN`, receiving `ACK`, and returning `FIN-ACK`.
* **Rubric Deliverables**: Step 2 (1.0 pt), Step 6 (1.0 pt).

---

### 3.2 TV2 — Backend Concurrency & State Lead
* **100% Exclusive Native File**: `daemon/backend.py`
* **Phase 1 Tasks (Lab 4 Sprint — Next 7 Days)**:
  1. Manage client connection handling in `handle_client()` and `handle_client_callback()`.
  2. Implement multi-threaded daemon concurrency so incoming client connections are handled on background threads without blocking.
  3. Implement graceful error resilience: catch broken pipes, connection resets, and connection timeouts in `clean_expired_connections()` (Step 7).
* **Phase 2 Tasks (Post-Lab 4 $\rightarrow$ Final Submission)**:
  1. Optimize the backend worker process pool to scale across multiple local ports (e.g. 9000, 9001) for load balancing (Step 4).
  2. Maintain backend process heartbeat and status reporting to the proxy.
* **Rubric Deliverables**: Step 4 (1.0 pt), Step 7 (1.0 pt).

---

### 3.3 TV3 — Reverse Proxy & Routing Lead
* **100% Exclusive Native File**: `daemon/proxy.py` (+ `config/proxy.conf`)
* **Phase 1 Tasks (Lab 4 Sprint — Next 7 Days)**:
  1. Implement the multi-threaded listener loop in `run_proxy(ip, port, routes)` (Line 196: `proxy.accept()` + `threading.Thread`).
  2. Parse virtual host declarations and `proxy_pass` destinations from `config/proxy.conf`.
  3. Implement the `dist_policy round-robin` distribution strategy across multiple backend endpoints.
* **Phase 2 Tasks (Post-Lab 4 $\rightarrow$ Final Submission)**:
  1. Add error handling for unmapped hosts and non-responsive backend instances (Step 5).
  2. Forward custom proxy headers (`proxy_set_header Host $host`) and proxy basic authorization headers.
* **Rubric Deliverables**: Step 5 (part, 1.5 pts).

---

### 3.4 TV4 — HTTP Engine & State Authentication Lead
* **100% Exclusive Native File**: `daemon/request.py`
* **Phase 1 Tasks (Lab 4 Sprint — Next 7 Days)**:
  1. Implement `fetch_headers_body(request)` in `request.py`: split incoming stream on `\r\n\r\n` into header and body sections.
  2. Implement `prepare_headers()`: extract request line (`METHOD /path HTTP/1.1`) and parse header key-value pairs into `CaseInsensitiveDict`.
* **Phase 2 Tasks (Post-Lab 4 $\rightarrow$ Final Submission)**:
  1. Implement **RFC 2617 / RFC 7235 HTTP Authentication**:
     - Check incoming `Authorization` header (`Basic <base64>`).
     - If unauthorized, return HTTP 401 with `WWW-Authenticate: Basic realm="StreapRous"`.
  2. Implement **RFC 6265 Cookie State Management**:
     - Parse incoming `Cookie` header into key-value session parameters.
     - Attach `Set-Cookie: session_id=...; HttpOnly` to successful login responses (Step 3).
* **Rubric Deliverables**: Step 1 (1.0 pt), Step 3 (1.0 pt).

---

### 3.5 TV5 — HTTP Response & REST Web UI Lead
* **100% Exclusive Native File**: `daemon/response.py` (Phase 1) & `apps/sampleapp.py` + `www/` (Phase 2)
* **Phase 1 Tasks (Lab 4 Sprint — Next 7 Days)**:
  1. Implement `build_content(path, base_dir)` in `response.py`: read `www/index.html` and static files from disk.
  2. Implement `build_response_header()`: generate standard HTTP response headers (`HTTP/1.1 200 OK`, `Content-Type`, `Content-Length`).
  3. Ensure valid byte responses for HTML, CSS, and images.
* **Phase 2 Tasks (Post-Lab 4 $\rightarrow$ Final Submission)**:
  1. Implement the required REST API endpoints in `apps/sampleapp.py`:
     - `POST /login/`: User authentication.
     - `POST /submit-info/` & `GET /get-list/`: Central tracker peer registration and discovery.
     - `POST /connect-peer/`, `POST /send-peer/`, `POST /broadcast-peer/`: Direct P2P messaging.
  2. Design `www/index.html`:
     - Clean, responsive HTML5/CSS UI with active peer roster, channel list, and chat window.
     - Client-side vanilla JavaScript calling StreApRous REST endpoints via asynchronous `fetch()` (Step 9).
* **Rubric Deliverables**: Step 5 (part, 0.5 pt), Step 9 (1.0 pt).

---

### 3.6 TV6 — HTTP Adapter, Test QA & Report Lead
* **100% Exclusive Native File**: `daemon/httpadapter.py` (+ `tests/` & `README.md`)
* **Phase 1 Tasks (Lab 4 Sprint — Next 7 Days)**:
  1. In `daemon/httpadapter.py`: complete `handle_client_raw()` to wire raw socket packets from `run_conn_recv()` to `Request`, invoke routes, and transmit responses via `run_conn_send()`.
  2. Provide WSL2/Linux setup scripts with `sudo` permissions for all team members.
  3. Implement automated `curl` test scripts against `start_backend.py`.
  4. Capture Wireshark `.pcap` files showing the 3-way handshake (`SYN`, `SYN-ACK`, `ACK`), HTTP request/response, and retransmission.
  5. Lead mock oral defense sessions so all members can explain their code.
* **Phase 2 Tasks (Post-Lab 4 $\rightarrow$ Final Submission)**:
  1. Integrate payload security / encryption (Step 8).
  2. Build automated multi-process simulation script launching Proxy (8080) + 2 Backends (9000, 9001) + 2 WebApp peers simultaneously.
  3. Enforce PEP 8 style guidelines and PEP 257 docstring conventions across the codebase (Step 10).
  4. Write `README.md` and compile the final **Technical Explanation Report (PDF)** (Architecture diagrams, Sequence diagrams, Challenges & Solutions).
* **Rubric Deliverables**: Step 8 (1.0 pt), Step 10 (1.0 pt).
* **Phase 1 Tasks (Lab 4 Sprint — Next 7 Days)**:
  1. Provide WSL2/Linux setup scripts with `sudo` permissions for all team members.
  2. Implement automated `curl` test scripts against `start_backend.py`.
  3. Capture Wireshark `.pcap` files showing the 3-way handshake (`SYN`, `SYN-ACK`, `ACK`), HTTP request/response, and retransmission.
  4. Lead mock oral defense sessions so all members can explain their code.
* **Phase 2 Tasks (Post-Lab 4 $\rightarrow$ Final Submission)**:
  1. Integrate payload security / encryption (Step 8).
  2. Build automated multi-process simulation script launching Proxy (8080) + 2 Backends (9000, 9001) + 2 WebApp peers simultaneously.
  3. Enforce PEP 8 style guidelines and PEP 257 docstring conventions across the codebase (Step 10).
  4. Write `README.md` and compile the final **Technical Explanation Report (PDF)** (Architecture diagrams, Sequence diagrams, Challenges & Solutions).
* **Rubric Deliverables**: Step 8 (1.0 pt), Step 10 (1.0 pt).

---

## 4. Master Timeline: Roadmap to Final Submission

```
┌─────────────────────────────────────────────────────────────────────────────┐
│ PHASE 1: LAB 4 SPRINT — RAW TCP & BASELINE HTTP (NOV 8 – NOV 16)           │
├─────────────────────────────────────────────────────────────────────────────┤
│ • Day 1 – 2: Linux/WSL2 setup (TV6), base start_backend.py execution.       │
│ • Day 3 – 4: Squad A (TV1-3) adds RTO, rwnd, cwnd in streaprous_socket.     │
│              Squad B (TV4-5) completes request.py & response.py for HTML.   │
│ • Day 5 – 6: Merged system verification with curl & Wireshark captures.    │
│ • Day 7:     Team rehearsal & in-person Lab 4 Defense audit.                │
├─────────────────────────────────────────────────────────────────────────────┤
│ 🎯 LAB 4 CHECKPOINT: Lab 4 Week (Nov 16 – 20, 2026, per lab session slot)   │
│    (Grading TCP Features & Raw HTTP Baseline)                               │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│ PHASE 2: ADVANCED STREAPROUS & HYBRID P2P CHAT (POST-LAB 4 SPRINT)          │
├─────────────────────────────────────────────────────────────────────────────┤
│ • TV3: Completes daemon/proxy.py round-robin load balancer.                 │
│ • TV4: Implements WWW-Authenticate Basic Auth & Set-Cookie session state.   │
│ • TV5: Implements REST APIs (/get-list, /send-peer) & index.html chat UI.   │
│ • TV1: Implements reliable chunk streaming & FIN disconnect handshakes.     │
│ • TV2: Validates multi-threading concurrency & timeout cleanup.             │
│ • TV6: Builds multi-daemon test suite, PEP 8 audit, and compiles final PDF. │
├─────────────────────────────────────────────────────────────────────────────┤
│ 🏆 FINAL SUBMISSION FREEZE: TBD / Not Yet Confirmed (Awaiting LMS update)    │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 5. Lab 4 & Final Defense Q&A Master Sheet

* **Q1: Why do we need raw sockets (`SOCK_RAW`) instead of standard `socket.SOCK_STREAM`?**  
  * **Answer**: Standard OS sockets delegate all packet framing, sequencing, retransmission, and flow control to the OS kernel. By using `SOCK_RAW` with `IPPROTO_TCP`, our application directly constructs the IPv4 (`struct.pack('!BBHHHBBH4s4s', ...)`) and TCP (`struct.pack('!HHLLBBHHH', ...)') headers. This enables user-space transport protocol control and streaming, mirroring modern network stacks like HTTP/3 over QUIC.

* **Q2: How does `accept()` serialize the TCP 3-Way Handshake?**  
  * **Answer**: `accept()` listens for incoming SYN packets (`flags & 0x02`), generates an Initial Sequence Number (`server_seq = 2000`), replies with a SYN-ACK packet (`flags = 0x12`, `ack_seq = client_seq + 1`), and waits on the connection queue for the final client ACK (`flags & 0x10`). Handshakes are protected with `handshake_lock` to serialize concurrent incoming handshakes cleanly.

* **Q3: How do Flow Control and Congestion Control interact in your implementation?**  
  * **Answer**: Flow control protects the receiving host from buffer exhaustion by reading the advertised receiver window (`rwnd` from header field `tcph[6]`). Congestion control protects the intermediate network routers by dynamically scaling `cwnd` using Slow Start and AIMD. The actual transmission window is strictly bounded by $\min(\text{rwnd}, \text{cwnd})$.

* **Q4: How does the Proxy route requests to the Backend Pool?**  
  * **Answer**: The proxy process (`daemon/proxy.py`) reads virtual host blocks in `config/proxy.conf`. When incoming HTTP requests match a host directive, the proxy parses the `proxy_pass` destinations and uses the specified `dist_policy` (such as `round-robin`) to balance client requests across available backend server processes.

* **Q5: How does the Hybrid Chat model operate without external web frameworks?**  
  * **Answer**: The backend implements the lightweight `StreApRous` micro-framework on raw TCP, mapping URL endpoints (`@app.route('/send-peer', methods=['POST'])`) via `HttpAdapter`. The client interface in `www/index.html` uses standard vanilla JavaScript `fetch()` to call these REST APIs asynchronously. In the live chatting phase, peers communicate directly over P2P streaming sockets without routing chat payloads through the central server.
