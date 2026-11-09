# Network Application Design Specification (Simple & High-Integrity Edition)
## Distributed Client-Server Collaboration Application (Chat & File Transfer)

**Target Language**: Python 3.10+ (Standard Library: `socket`, `threading`, `struct`, `hashlib`, `binascii`, `json` + `cryptography`)  
**Course**: Network Application Development (MMT) — Assignment 1  
**Design Philosophy**: Straightforward, robust, and easy to debug. Focuses on core networking fundamentals (raw sockets, packet framing, Go-Back-N sliding window reliability, payload encryption, and graceful error handling) without enterprise over-engineering.

---

## 1. High-Level Architecture

Our application uses a **Central Server Relay** model with two distinct socket channels:

```
+-------------------------------------------------------------------------------+
|                               CLIENT APPLICATION                              |
|   [ Browser Web UI ] <--(HTTP fetch)--> [ Local Python HTTP Loopback Server ]  |
|                                                       |                       |
|                             +-------------------------+                       |
|                             | Client Core Networking Engine                   |
|                             +-------------------------+                       |
+------------------------------|--------------------------------|---------------+
                               |                                |
                               | [TCP Socket: Port 9000]        | [UDP Socket: Port 9001]
                               | - User Login & Auth            | - Real-time Chat
                               | - Active User Roster Updates   | - File Chunks & ACKs
                               | - File Transfer Signaling      |
                               v                                v
+-------------------------------------------------------------------------------+
|                            CENTRAL SERVER RELAY                               |
|   +---------------------------------------+-------------------------------+   |
|   | TCP Listener (Port 9000)              | UDP Router (Port 9001)        |   |
|   | - Client Authentication               | - Session Endpoint Lookup     |   |
|   | - Thread-safe Client Registry         | - Chat & File Datagram Relay  |   |
|   | - Disconnect Detection (Instant FIN)  | - Forwarding to Recipient     |   |
|   +---------------------------------------+-------------------------------+   |
+-------------------------------------------------------------------------------+
```

### 1.1 Why Two Sockets?
1. **TCP (Port 9000) for Control**: Handshake, login credentials, user lists, and file transfer confirmation (`FILE_START`/`FILE_ACCEPT`) require guaranteed delivery and strict ordering. The OS kernel handles this automatically. If a client crashes, TCP notifies the server immediately via a socket error (`ConnectionResetError`).
2. **UDP (Port 9001) for Data & Chat**: File chunks and live chat messages are streamed over UDP so that large file transfers never block urgent signaling or control messages (preventing Head-of-Line blocking).

### 1.2 Endpoint & Session Mapping
When a client authenticates over TCP, it informs the server of its listening UDP port (e.g. `5001`). The server stores this mapping in a thread-safe dictionary:
```python
# Server-side registry:
clients[username] = {
    "tcp_conn": conn,
    "ip": addr[0],
    "udp_port": client_udp_port
}
udp_lookup[(addr[0], client_udp_port)] = username
```
When a UDP datagram arrives from `(ip, port)`, the server immediately identifies the sender via `udp_lookup`. For file transfers, the server matches active transfers established during `FILE_START` over TCP and relays chunks to the destination's registered UDP endpoint.

---

## 2. Packet Framing & Wire Protocol

All packets sent over UDP share a compact, fixed **16-byte binary header** packed using Python's `struct` module in **Big-Endian (`!`)** network byte order.

### 2.1 The 16-Byte Header Layout

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|          MAGIC (0x4D54)       |   MSG_TYPE    |     FLAGS     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                            SEQ_NUM                            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                            ACK_NUM                            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|          PAYLOAD_LEN          |          CHECKSUM16           |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                 PAYLOAD DATA (0 to 1200 Bytes)                |
+- - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - -+
```

### 2.2 Python `struct` Code
```python
import struct
import binascii

HEADER_FORMAT = "!HBBIIHH"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # Exactly 16 bytes
MAGIC_NUMBER = 0x4D54  # ASCII "MT"

def pack_packet(msg_type: int, flags: int, seq: int, ack: int, payload: bytes) -> bytes:
    payload_len = len(payload)
    # CRC16-CCITT checksum over the payload
    chk = binascii.crc_hqx(payload, 0) if payload_len > 0 else 0
    hdr = struct.pack(HEADER_FORMAT, MAGIC_NUMBER, msg_type, flags, seq, ack, payload_len, chk)
    return hdr + payload

def unpack_header(raw_16b: bytes):
    magic, msg_type, flags, seq, ack, payload_len, chk = struct.unpack(HEADER_FORMAT, raw_16b)
    if magic != MAGIC_NUMBER:
        raise ValueError(f"Invalid magic: {hex(magic)}")
    return msg_type, flags, seq, ack, payload_len, chk
```

### 2.3 The 10 Message Types

| Opcode | Hex | Name | Transport | Purpose |
| :---: | :---: | :--- | :---: | :--- |
| **1** | `0x01` | `AUTH_REQ` | TCP | Client sends username and password to log in. |
| **2** | `0x02` | `AUTH_RESP` | TCP | Server confirms login (`status: OK/FAIL`, room encryption key). |
| **3** | `0x03` | `USER_LIST` | TCP | Server broadcasts active online users (JSON string of active usernames). |
| **4** | `0x04` | `CHAT_MSG` | UDP | Text message carrying destination user and text payload. |
| **5** | `0x05` | `CHAT_ACK` | UDP | Confirmation echoing received chat message sequence number. |
| **6** | `0x06` | `FILE_START` | TCP | Metadata offer: filename, total byte size, chunk count, SHA-256. |
| **7** | `0x07` | `FILE_ACCEPT`| TCP | Recipient confirms readiness to receive the offered file. |
| **8** | `0x08` | `FILE_CHUNK` | UDP | Sliced binary file segment (up to 1200 bytes). |
| **9** | `0x09` | `FILE_ACK` | UDP | Receiver acknowledges receipt of chunk sequence number. |
| **10**| `0x0A` | `FILE_DONE` | TCP | Notification that reassembly completed and SHA-256 verified. |

---

## 3. Transmission Sizes & MTU Budget

To guarantee zero IP fragmentation over local networks, Wi-Fi, and VPN tunnels:
* **Standard Ethernet MTU**: 1500 bytes
* **IPv4 Header**: 20 bytes
* **UDP Header**: 8 bytes
* **Application Header**: 16 bytes
* **Maximum Safe Wire Size**: $1500 - 44 = 1456\text{ bytes}$
* **Chosen Chunk Size**: **1200 bytes**  
  *(Leaves over 250 bytes of safety margin for encryption overhead and Wi-Fi/VPN encapsulation).*

---

## 4. Reliability & Flow Control: Adaptive Go-Back-N (GBN)

Instead of complex SACK bitmasks, we use standard **Go-Back-N (Kurose & Ross Chapter 3.4)** with a small dynamic **AIMD congestion window** clamped between 1 and 16 chunks.

```
Sender Dynamic Window (min(cwnd, 16) in flight):
[ ACKED ] [ ACKED ] [ Sent 10 ] [ Sent 11 ] [ Sent 12 ] [ Sent 13 ] [ Can Send 14..17 ]
                    ▲ oldest unacked (Timer running)
```

### 4.1 Sender Behavior
1. **Window Limit**: Alice can transmit up to `cwnd` unacknowledged chunks ($cwnd \le 16$, maximum $19.2\text{ KB}$ in-flight).
2. **Single Timer**: Alice starts a socket timer (`sock.settimeout(0.3)`) for the oldest unacknowledged chunk (`base`).
3. **Sliding**: When Bob's `FILE_ACK(seq)` arrives:
   * Alice slides her window forward: `base = ack_num + 1`.
   * Alice restarts the timer if unacknowledged packets remain in flight.
4. **Timeout Recovery**: If the 300 ms timer expires before the ACK arrives:
   * Alice assumes packet loss.
   * She retransmits all unacknowledged packets currently in the window (`base` through `next_seq - 1`).

### 4.2 Congestion Control: Simple AIMD
To adapt to network traffic without complex math, Alice adjusts her window dynamically:
* **Initial State**: Starts conservatively with `cwnd = 2`.
* **Additive Increase (No Loss)**: For each full window of chunks acknowledged successfully, Alice increments the window:
  ```python
  cwnd = min(cwnd + 1, 16)  # Probe for available bandwidth up to 16 chunks
  ```
* **Multiplicative Decrease (On Timeout)**: When a 300 ms timeout occurs, packet loss indicates intermediate router queue overflow:
  ```python
  cwnd = max(1, cwnd // 2)  # Cut window in half to relieve network pressure
  ```

### 4.3 Receiver Behavior (Cumulative ACKs)
* Bob expects chunks in strict sequential order: $0, 1, 2, 3\dots$
* When Bob receives Chunk $N$:
  * **If $N == \text{expected\_seq}$**: Bob writes the chunk to his staging file, increments `expected_seq += 1`, and sends `FILE_ACK(N)`.
  * **If $N \ne \text{expected\_seq}$ (Out of order)**: A packet was dropped! Bob discards the out-of-order chunk and re-sends `FILE_ACK(expected_seq - 1)`.
* This matches standard textbook GBN: simple, robust, and eliminates out-of-order buffer reordering complexity.

---

## 5. Security Layer: Payload Encryption

We implement payload encryption using Python's standard `cryptography.fernet.Fernet` module:
* **Algorithm**: AES-128 in CBC mode with PKCS7 padding and HMAC-SHA256 authentication.
* **Key Derivation & Distribution**: The server generates or derives a 32-byte Fernet key and sends it to authenticated clients over the secure TCP connection during `AUTH_RESP`. Alternatively, all peers derive it from a shared room password:

```python
import base64
import hashlib
from cryptography.fernet import Fernet

def derive_fernet_key(passphrase: str = "mmt-secret-key-2026") -> Fernet:
    digest = hashlib.sha256(passphrase.encode('utf-8')).digest()
    return Fernet(base64.urlsafe_b64encode(digest))

CIPHER = derive_fernet_key()

# Sender:
encrypted_payload = CIPHER.encrypt(raw_file_bytes_or_json)

# Receiver:
decrypted_payload = CIPHER.decrypt(encrypted_payload)
```
* **Why this satisfies Step 8**: The rubric requires standard payload encryption before sending and decryption upon receipt. Fernet handles encryption, IV generation, and HMAC integrity verification in a single, battle-tested standard call without fragile manual padding math.

---

## 6. Finite State Machines (FSM)

### 6.1 Client Session Lifecycle FSM

```mermaid
stateDiagram-v2
    [*] --> DISCONNECTED
    DISCONNECTED --> AUTHENTICATING : "Connect TCP (Port 9000) & Send AUTH_REQ"
    AUTHENTICATING --> CONNECTED_IDLE : "Recv AUTH_RESP (OK) & Bind UDP (Port 9001)"
    AUTHENTICATING --> DISCONNECTED : "Recv AUTH_RESP (FAIL) / Socket Error"

    state CONNECTED_IDLE {
        [*] --> READY
        READY --> SENDING_CHAT : "User sends chat message"
        SENDING_CHAT --> READY : "Recv CHAT_ACK (UDP)"
        
        READY --> AWAITING_ACCEPT : "Send FILE_START (TCP)"
        AWAITING_ACCEPT --> SENDING_FILE : "Recv FILE_ACCEPT (TCP)"
        AWAITING_ACCEPT --> READY : "Recv FILE_REJECT / Timeout"
        SENDING_FILE --> READY : "Recv FILE_DONE (TCP)"
        
        READY --> PROMPT_FILE : "Recv FILE_START from peer (TCP)"
        PROMPT_FILE --> RECEIVING_FILE : "User clicks Accept & Send FILE_ACCEPT"
        PROMPT_FILE --> READY : "User clicks Decline & Send FILE_REJECT"
        RECEIVING_FILE --> READY : "Last chunk received & Send FILE_DONE"
    }

    CONNECTED_IDLE --> DISCONNECTED : "User Quit / ConnectionResetError"
    DISCONNECTED --> [*]
```

### 6.2 Go-Back-N Sender FSM (File Streaming)

```mermaid
stateDiagram-v2
    [*] --> SENDER_READY : "Init base = 0, next_seq = 0, cwnd = 2"

    state SENDER_READY {
        [*] --> IDLE
        IDLE --> TRANSMITTING : "File accepted by peer"
        
        TRANSMITTING --> TRANSMITTING : "next_seq in window: Send chunk, start timer, next_seq++"
        TRANSMITTING --> WAITING_ACK : "Window full: Wait for ACK"
        
        WAITING_ACK --> TRANSMITTING : "Recv ACK >= base: Slide window, cwnd = min(cwnd + 1, 16)"
        WAITING_ACK --> RETRANSMIT : "Timeout 300ms: cwnd = max(1, cwnd // 2)"
        
        RETRANSMIT --> WAITING_ACK : "Resend window chunks & Restart Timer"
    }

    SENDER_READY --> [*] : "All chunks ACKed (base == total_chunks)"
```

### 6.3 Go-Back-N Receiver FSM (File Assembly)

```mermaid
stateDiagram-v2
    [*] --> RECEIVER_READY : "Init expected_seq = 0"

    state RECEIVER_READY {
        [*] --> LISTENING
        
        LISTENING --> LISTENING : "Recv expected chunk: Decrypt, write, send ACK(seq), expected++"
        LISTENING --> LISTENING : "Recv out-of-order chunk: Drop chunk, resend ACK(expected - 1)"
    }

    RECEIVER_READY --> [*] : "Recv EOF chunk & SHA-256 match"
```

---

## 7. Step-by-Step Sequence: How a File Transfer Works

```mermaid
sequenceDiagram
    autonumber
    actor Alice as Sender (Alice)
    participant Server as Central Server Relay
    actor Bob as Receiver (Bob)

    Note over Alice, Bob: Phase 1: TCP Negotiation & User Consent
    Alice->>Server: [TCP] FILE_START (Name="doc.pdf", Size=24KB, Chunks=20, SHA256)
    Server->>Bob: [TCP] Forward FILE_START
    Note over Bob: Web UI shows prompt: "Accept doc.pdf from Alice?" -> User clicks Yes
    Bob-->>Server: [TCP] FILE_ACCEPT
    Server-->>Alice: [TCP] Forward FILE_ACCEPT

    Note over Alice, Bob: Phase 2: UDP Streaming with Go-Back-N (Dynamic cwnd)
    loop Up to cwnd Chunks In Flight
        Alice->>Server: [UDP] FILE_CHUNK (Seq=0..cwnd-1, 1200 Bytes, Encrypted)
        Server->>Bob: [UDP] Relay FILE_CHUNK
    end
    Bob-->>Server: [UDP] FILE_ACK (Ack=7)
    Server-->>Alice: [UDP] Relay FILE_ACK

    Note over Alice, Bob: Phase 3: Completion & Hash Integrity Verification
    Bob->>Bob: Compute SHA-256 over assembled file and compare with FILE_START hash
    Bob->>Server: [TCP] FILE_DONE (Status=VERIFIED)
    Server->>Alice: [TCP] Forward FILE_DONE
```

---

## 8. Web UI & Multi-Client Support

### 8.1 Multi-Client Support
Clients accept CLI arguments so multiple instances run on one machine without port collision:
```bash
python run_client.py --username Alice --web-port 8080 --udp-port 5001
python run_client.py --username Bob   --web-port 8081 --udp-port 5002
```

### 8.2 Pure Raw TCP Web UI Server
To satisfy Step 9 while complying with the strict "No Flask / No Django / No WebSockets" rule, each client runs a lightweight raw TCP server on `127.0.0.1:<web-port>`:

```python
import socket, json

def run_loopback_web_server(client_engine, web_port: int = 8080):
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(('127.0.0.1', web_port))
    server.listen(5)

    while True:
        conn, _ = server.accept()
        raw_req = conn.recv(4096).decode('utf-8', errors='ignore')
        if not raw_req:
            conn.close()
            continue

        lines = raw_req.split("\r\n")
        method, path = lines[0].split()[:2]

        if method == "GET" and path == "/":
            body = open("ui/index.html", "rb").read()
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\n\r\n" + body)

        elif method == "GET" and path == "/api/state":
            # Returns active users, recent messages, file progress
            state_data = json.dumps(client_engine.get_state()).encode('utf-8')
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n" + state_data)

        elif method == "POST" and path == "/api/chat":
            body_json = json.loads(raw_req.split("\r\n\r\n")[1])
            client_engine.send_chat(body_json["to"], body_json["text"])
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"ok\":true}")

        elif method == "POST" and path == "/api/send_file":
            body_json = json.loads(raw_req.split("\r\n\r\n")[1])
            client_engine.start_file_transfer(body_json["to"], body_json["filepath"])
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"ok\":true}")

        elif method == "POST" and path == "/api/file_decision":
            body_json = json.loads(raw_req.split("\r\n\r\n")[1])
            client_engine.respond_file_offer(body_json["accept"])
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"ok\":true}")

        conn.close()
```

In `ui/index.html`, a standard `setInterval(pollState, 500)` fetches `/api/state` and updates the DOM dynamically.

---

## 9. Resilience & Error Handling

1. **TCP Disconnection Detection**:  
   If a client crashes or closes their window, the OS immediately sends a TCP FIN packet or resets the socket. The server catches `ConnectionResetError` or an empty byte string (`conn.recv(1024) == b""`), instantly deletes the client from `clients`, and broadcasts the updated user list to all remaining peers.
2. **File Checksum Verification**:  
   Upon receiving the last chunk (marked with `FLAGS = 0x01`), the receiver computes the SHA-256 of the assembled file and compares it with the hash sent in `FILE_START`. If mismatched, the file is safely deleted and an error is logged.
3. **Socket Timeout**:  
   All UDP loops configure `sock.settimeout(0.3)` or `1.0` to ensure that packet drops never hang sender or receiver threads.

---

## 10. Architectural Summary

* **16-byte fixed header**: Simple, aligned, and easy to pack/unpack with Python's `struct`.
* **Standard Go-Back-N (GBN)**: Pure textbook sliding window with AIMD dynamic sizing that guarantees in-order delivery without out-of-order buffer reassembly.
* **Payload Encryption**: Standard Fernet cipher (AES-128-CBC + HMAC) protecting all data payloads without custom crypto pitfalls.
* **Zero Framework HTTP UI**: 100% compliant with the course rule banning Flask, Django, and WebSockets.
