#
# Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM.
# All rights reserved.
# This file is part of the CO3093/CO3094 course,
# and is released under the LICENSE. Please see the LICENSE
# file that should have been included as part of this package.
#
# StreapRous release
#
# The authors hereby grant to Licensee personal permission to use
# and modify the Licensed Source Code for the sole purpose of studying
# while attending the course
#

"""
StreapRous Raw Connection Library
A library for handling TCP connections with raw sockets.
Based on raw_connection_server.py implementation.
Provides connection management, send/receive functionality using raw sockets.
"""

import socket
import struct
import sys
import threading
import time
import queue
from collections import namedtuple, deque
try:
    import netifaces
except ImportError:
    netifaces = None

# Import streaprout packet dispatcher functions
from .streaprous_packet_dispatcher import (
    start_packet_dispatcher,
    stop_packet_dispatcher,
    get_packet_queue,
    remove_packet_queue,
    _packet_dispatcher_lock,
    _SYN_KEY,
)


# Connection structure 
# This structure holds connection and its state information
conn_struct = namedtuple('conn_struct', [
    'client_ip',
    'client_port',
    'server_ip',
    'server_port',
    'state',
    'server_seq',
    'client_seq',
    'expected_final_ack',
    'last_activity',
    'rwnd'  # Dynamic Advertised Window from client
], defaults=[65535])


# Global table to manage multiple connection
# The mapping include {key: value} as { (client_ip, client_port): conn_struct }
connections = {}
connections_lock = threading.Lock()

# Management structure to serialize the 3-way handshake
# Each hand shake is manage by a unique ID client_key
# including client_ip client_port
handshake_lock = threading.Lock()
handshake_in_progress = {}

# Reliability, window & chunking settings
DEFAULT_ADVERTISED_WINDOW = 65535  # our receive window, put in every header we send
MSS = 1400                         # keep IP+TCP+data under 1500 MTU
RTO_TIMEOUT = 1.0                  # retransmission timeout (sec)
MAX_RETRIES = 5                    # after this many retransmits we give up on the connection
SEND_STALL_TIMEOUT = 10.0          # how long send can wait for the window to open again
SEQ_MOD = 1 << 32                  # seq/ack are 32 bit, they wrap around

# Congestion control (Tahoe/Reno like)
INIT_CWND = MSS                    # slow start from 1 MSS
INIT_SSTHRESH = 64 * 1024
DUP_ACK_THRESHOLD = 3              # 3 dup ACKs -> fast retransmit

# Unacked segments per connection, oldest first
# { client_key: [ {"seq": int, "end_seq": int, "packet": bytes, "timestamp": float, "retries": int} ] }
unacked_queues = {}
unacked_lock = threading.Lock()    # cong_state uses this lock too

# { client_key: {"cwnd": int, "ssthresh": int, "dup_acks": int} }
cong_state = {}

# while send is waiting for ACKs it reads the connection queue itself,
# packets that carry data/FIN/RST are parked here so run_conn_recv still gets them
pending_packets = {}
pending_lock = threading.Lock()


def seq_diff(a, b):
    """Signed distance a - b of two 32-bit seq numbers (works across wrap around)."""
    d = (a - b) % SEQ_MOD
    if d >= (1 << 31):
        d -= SEQ_MOD
    return d


def _get_cc(client_key):
    # need unacked_lock held when calling this
    st = cong_state.get(client_key)
    if st is None:
        st = {"cwnd": INIT_CWND, "ssthresh": INIT_SSTHRESH, "dup_acks": 0}
        cong_state[client_key] = st
    return st


def get_cwnd(client_key):
    with unacked_lock:
        return _get_cc(client_key)["cwnd"]


def free_conn_resources(client_key):
    """Free all per-connection stuff (unacked queue, cwnd, parked packets, packet queue).
    Does NOT touch connections{}, caller pops that one (often already holding connections_lock).
    """
    with unacked_lock:
        unacked_queues.pop(client_key, None)
        cong_state.pop(client_key, None)
    with pending_lock:
        pending_packets.pop(client_key, None)
    remove_packet_queue(client_key)


def _next_packet(client_key, packet_queue, timeout):
    """Next packet of a connection, packets parked by the sender come first.
    Raises queue.Empty like Queue.get()."""
    with pending_lock:
        parked = pending_packets.get(client_key)
        if parked:
            return parked.popleft()
    return packet_queue.get(timeout=timeout)


def enqueue_unacked_packet(client_key, seq, length, packet):
    """Track a sent TCP segment in the unacknowledged queue until acknowledged."""
    if length <= 0:
        return
    with unacked_lock:
        if client_key not in unacked_queues:
            unacked_queues[client_key] = []
        unacked_queues[client_key].append({
            "seq": seq,
            "end_seq": seq + length,
            "packet": packet,
            "timestamp": time.time(),
            "retries": 0
        })


def acknowledge_packets(client_key, ack_num, s=None, pure_ack=False):
    """Remove acknowledged packets from the unacked queue (cumulative ACK: seq + len <= ack_num).

    Also does the congestion control part:
      - new ACK -> grow cwnd (slow start or congestion avoidance)
      - 3 duplicate pure ACKs -> fast retransmit oldest segment, cwnd = ssthresh = flight/2
    Returns number of segments removed.
    """
    fast_rtx = None
    with unacked_lock:
        q = unacked_queues.get(client_key)
        if not q:
            return 0
        keep = [pkt for pkt in q if pkt["end_seq"] > ack_num]
        evicted = len(q) - len(keep)
        unacked_queues[client_key] = keep
        cc = _get_cc(client_key)

        if evicted > 0:
            cc["dup_acks"] = 0
            if cc["cwnd"] < cc["ssthresh"]:
                # slow start, +1 MSS for every acked segment (so it doubles each RTT)
                cc["cwnd"] += MSS * evicted
            else:
                # congestion avoidance, roughly +1 MSS each RTT
                cc["cwnd"] += max(1, MSS * MSS // cc["cwnd"])
            print(f"[Streap_raw] acknowledge_packets: Evicted {evicted} packet(s) up to ACK={ack_num} for {client_key} (cwnd={cc['cwnd']}, ssthresh={cc['ssthresh']})")
        elif pure_ack and keep and ack_num == keep[0]["seq"]:
            # peer is still asking for the same byte -> duplicate ACK
            cc["dup_acks"] += 1
            if cc["dup_acks"] == DUP_ACK_THRESHOLD:
                flight = sum(p["end_seq"] - p["seq"] for p in keep)
                cc["ssthresh"] = max(flight // 2, 2 * MSS)
                cc["cwnd"] = cc["ssthresh"]   # multiplicative decrease
                fast_rtx = keep[0]
                fast_rtx["timestamp"] = time.time()
                print(f"[Streap_raw] acknowledge_packets: {DUP_ACK_THRESHOLD} dup ACKs for {ack_num}, fast retransmit (cwnd={cc['cwnd']}, ssthresh={cc['ssthresh']})")

    if fast_rtx is not None and s is not None:
        try:
            s.sendto(fast_rtx["packet"], (client_key[0], 0))
        except Exception as e:
            print(f"[Streap_raw] Fast retransmit failed with error: {e}")
    return evicted


def get_in_flight_bytes(client_key):
    """Calculate the number of unacknowledged bytes currently in flight for a client."""
    with unacked_lock:
        if client_key not in unacked_queues:
            return 0
        return sum(pkt["end_seq"] - pkt["seq"] for pkt in unacked_queues[client_key])


def check_and_retransmit(s, client_key, dest_ip, rto=RTO_TIMEOUT):
    """Check the unacked queue and retransmit packets that have exceeded the RTO timer."""
    now = time.time()
    retransmitted = 0
    give_up = False
    with unacked_lock:
        q = unacked_queues.get(client_key)
        if not q:
            return 0
        for pkt in q:
            if now - pkt["timestamp"] < rto:
                continue
            if pkt["retries"] >= MAX_RETRIES:
                print(f"[Streap_raw] Max retries reached for seq={pkt['seq']} to {dest_ip}")
                give_up = True
                break
            pkt["retries"] += 1
            pkt["timestamp"] = now
            print(f"[Streap_raw] Retransmitting seq={pkt['seq']} to {dest_ip} (attempt #{pkt['retries']})")
            try:
                s.sendto(pkt["packet"], (dest_ip, 0))
                retransmitted += 1
            except Exception as e:
                print(f"[Streap_raw] Retransmit failed with error: {e}")

        if retransmitted:
            # timeout = packet loss, treat as congestion -> back to slow start
            cc = _get_cc(client_key)
            flight = sum(p["end_seq"] - p["seq"] for p in q)
            cc["ssthresh"] = max(flight // 2, 2 * MSS)
            cc["cwnd"] = INIT_CWND
            cc["dup_acks"] = 0
            print(f"[Streap_raw] Timeout -> cwnd={cc['cwnd']}, ssthresh={cc['ssthresh']}")

    # must be outside unacked_lock, abort takes connections_lock first
    if give_up:
        abort_connection(s, client_key)
    return retransmitted


def abort_connection(s, client_key):
    """Peer stopped answering (max retries) -> send RST and drop the connection."""
    with connections_lock:
        session = connections.pop(client_key, None)
    if session is not None:
        with unacked_lock:
            q = unacked_queues.get(client_key)
            rst_seq = q[0]["seq"] if q else session.server_seq
        try:
            rst = build_tcp_packet(session.server_ip, session.client_ip, session.server_port, session.client_port,
                                   seq=rst_seq, ack_seq=session.client_seq, ack=1, rst=1)
            ip_header = build_ip_header(session.server_ip, session.client_ip, socket.IPPROTO_TCP, len(rst))
            s.sendto(ip_header + rst, (session.client_ip, 0))
            print(f"[Streap_raw] abort_connection: Sent RST to {client_key[0]}:{client_key[1]}")
        except Exception as e:
            print(f"[Streap_raw] abort_connection: RST failed with error: {e}")
    free_conn_resources(client_key)
    print(f"[Streap_raw] abort_connection: Connection {client_key[0]}:{client_key[1]} aborted")


_rto_thread = None
_rto_thread_lock = threading.Lock()

def start_retransmission_thread(s):
    """Start background thread to periodically check and retransmit timed-out segments (RTO=1.0s)."""
    global _rto_thread
    with _rto_thread_lock:
        if _rto_thread is not None and _rto_thread.is_alive():
            return
        def _rto_worker():
            while True:
                time.sleep(0.2)
                with connections_lock:
                    keys = list(connections.keys())
                for client_key in keys:
                    dest_ip = client_key[0]
                    check_and_retransmit(s, client_key, dest_ip)
        _rto_thread = threading.Thread(target=_rto_worker, daemon=True, name="retransmit-worker")
        _rto_thread.start()


# Default raw port listener
DEFAULT_LISTEN_IP = "0.0.0.0"
DEFAULT_LISTEN_PORT = 22239
DEFAULT_INTERFACE_NAME = "lo0"

def register_keep_port_alive(listen_ip="0.0.0.0", listen_port=22239, retry_interval=10):
    """
    Periodically register and maintain TCP port.
    Retry registration whenever binding/listening fails.
    Never accept incoming connections.
    
    Args:
        listen_ip: IP address to bind to (default: "0.0.0.0")
        listen_port: Port to bind to (default: 22239)
        retry_interval: Seconds to wait before retrying after failure (default: 10)
    
    Returns:
        threading.Thread: The background thread running the port keep-alive
    """
    def _keep_alive():
        print(f"[Streap_raw]  Start port keep-alive thread for {listen_ip}:{listen_port}")
        attempt = 0
        while True:
            attempt += 1
            standard_sock = None

            try:
                print(f"[Streap_raw] register_keep_port_alive: Attempt #{attempt} - Create socket...")
                standard_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                standard_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

                print(f"[Streap_raw] register_keep_port_alive: Bind to {listen_ip}:{listen_port}...")
                standard_sock.bind((listen_ip, listen_port))
                
                print(f"[Streap_raw] register_keep_port_alive: Listen on port {listen_port}...")
                standard_sock.listen(0)  # No backlog, we won't accept connections
                print(f"[Streap_raw] register_keep_port_alive: Done port {listen_port} registration.")

                # Keep socket alive until an error occurs.
                while True:
                    time.sleep(3600)
            except Exception as e:
                print(f"[Streap_raw] register_keep_port_alive: Fail port registration with error {e}")
            finally:
                if standard_sock:
                    print(f"[Streap_raw] register_keep_port_alive: Close socket...")
                    standard_sock.close()

            print(f"[Streap_raw] register_keep_port_alive: Retry port registration in {retry_interval}s... (attempt #{attempt + 1})")
            time.sleep(retry_interval)
    
    print(f"[Streap_raw] register_keep_port_alive: Starting background thread for port {listen_port}")
    thread = threading.Thread(target=_keep_alive, daemon=True, name=f"port-keep-alive-{listen_port}")
    thread.start()
    print(f"[Streap_raw] register_keep_port_alive: Thread started (name={thread.name})")
    return thread


def checksum(msg):
    """Calculates a checksum and returns computed values.

    Args:
         msg message data
    """
    if len(msg) % 2 == 1:
        msg += b'\x00'
    s = 0
    for i in range(0, len(msg), 2):
        w = struct.unpack('!H', msg[i:i+2])[0]
        s += w
    s = (s >> 16) + (s & 0xffff)
    s += (s >> 16)
    return ~s & 0xffff


def build_tcp_packet(src_ip, dest_ip, src_port, dst_port, seq, ack_seq, syn=0, ack=0, fin=0, rst=0, window=DEFAULT_ADVERTISED_WINDOW):
    """Stitches a structurally flawless 20-byte TCP header.

    Args:
         src_ip    Source IP address
         dest_ip   Destination IP address
         src_port  Source port
         dst_port  Destination port
         seq       Sequence number
         ack_seq   ACK for sequence
         syn=0     SYN flag
         ack=0     ACK flag
         fin=0     FIN flag
         rst=0     RST flag
         window    our advertised window
    """
    flags = (ack << 4) + (rst << 2) + (syn << 1) + fin
    offset_res = (5 << 4) + 0  # 20 bytes data offset (5 * 4)
    urg_ptr = 0
    draft_checksum = 0

    # Build a draft (20 byte) header with no checksum
    tcp_header_temp = struct.pack('!HHLLBBHHH',
        src_port, dst_port, seq, ack_seq,
        offset_res, flags, window, draft_checksum, urg_ptr
    )
    
    # Build addressing-header
    address_header = struct.pack('!4s4sBBH',
        socket.inet_aton(src_ip), socket.inet_aton(dest_ip),
        0, socket.IPPROTO_TCP, len(tcp_header_temp)
    )
    
    # Calculate mathematical checksum integer
    tcp_checksum = checksum(address_header + tcp_header_temp)
    
    # Build the final TCP packet
    tcp_header = struct.pack('!HHLLBBHHH',
        src_port, dst_port, seq, ack_seq,
        offset_res, flags, window, tcp_checksum, urg_ptr
    )
    
    return tcp_header


def build_ip_header(src_ip, dest_ip, protocol, payload_len):
    """Builds a structurally flawless 20-byte IP header.

    Args:
         src_ip       Source IP address
         dest_ip      Destination IP address
         protocol     Protocol number
         payload_len  Payload length
    """
    version_ihl = (4 << 4) | 5  # Version 4, IHL 5 (20 bytes)
    tos = 0
    total_len = 20 + payload_len  # IP header + payload

    # TODO: We draft with no-fragment package
    #       Full implementation must include fragment
    #       handling function
    identification = 0x1234
    flags_fragment = 0x4000
    flags_offset = 0 
    ttl = 64
    draft_checksum = 0
    
    # Build draft header with no checksum
    ip_header_temp = struct.pack('!BBHHHBBH4s4s',
        version_ihl, tos, total_len, identification,
        flags_offset, ttl, protocol, draft_checksum,
        socket.inet_aton(src_ip), socket.inet_aton(dest_ip)
    )
    
    # Calculate the checksum
    ip_checksum = checksum(ip_header_temp)
    
    # Build the final IP header
    ip_header = struct.pack('!BBHHHBBH4s4s',
        version_ihl, tos, total_len, identification,
        flags_offset, ttl, protocol, ip_checksum,
        socket.inet_aton(src_ip), socket.inet_aton(dest_ip)
    )
    
    return ip_header


def _wait_for_ack(s, client_key, packet_queue, client_port, listen_port, timeout=0.2):
    """Used by the sender while the window is full. Reads one packet of the connection:
    the ACK part is processed right away (frees window, updates rwnd), and if the packet
    also has data/FIN/RST it gets parked in pending_packets for run_conn_recv.

    Returns True if the window moved (new data acked or rwnd got bigger).
    """
    try:
        packet, addr = packet_queue.get(timeout=timeout)
    except queue.Empty:
        return False

    ihl = (packet[0] & 0x0F) * 4
    tcp_packet = packet[ihl:]
    if len(tcp_packet) < 20:
        return False
    tcph = struct.unpack('!HHLLBBHHH', tcp_packet[:20])
    if tcph[0] != client_port or tcph[1] != listen_port:
        return False

    flags = tcph[5]
    has_data = len(tcp_packet) > ((tcp_packet[12] >> 4) & 0x0F) * 4
    other_flags = flags & 0x07   # FIN / SYN / RST
    moved = False

    if flags & 0x10:
        pure = not has_data and not other_flags
        moved = acknowledge_packets(client_key, tcph[3], s=s, pure_ack=pure) > 0
        with connections_lock:
            if client_key in connections:
                old = connections[client_key]
                if tcph[6] > old.rwnd:
                    moved = True   # window update from receiver
                connections[client_key] = old._replace(rwnd=tcph[6], last_activity=time.time())

    if has_data or other_flags:
        with pending_lock:
            pending_packets.setdefault(client_key, deque()).append((packet, addr))
    return moved


def send_tcp_data_segment(s, src_ip, dest_ip, src_port, dst_port, seq, ack_seq, payload):
    """
    Assembles and transmits TCP segment(s) of the payload.

    Payload is cut in MSS chunks and a chunk only goes out if
        in_flight + chunk <= min(rwnd, cwnd)
    rwnd = what the receiver advertised (flow control), cwnd = congestion window.
    If the window is full we read the ACKs ourself until there is room again,
    the RTO thread keeps retransmitting lost ones meanwhile.

    Returns number of payload bytes sent.
    """
    if isinstance(payload, str):
        payload = payload.encode("utf-8")

    client_key = (dest_ip, dst_port)
    packet_queue = get_packet_queue(client_key)
    start_retransmission_thread(s)

    bytes_sent_total = 0
    last_progress = time.time()

    while bytes_sent_total < len(payload):
        with connections_lock:
            session = connections.get(client_key)
            if session is None:
                raise ConnectionError(f"connection {dest_ip}:{dst_port} closed/aborted while sending")
            peer_rwnd = session.rwnd

        cwnd = get_cwnd(client_key)
        in_flight = get_in_flight_bytes(client_key)
        usable = min(peer_rwnd, cwnd) - in_flight

        if usable <= 0:
            # window full (or receiver said rwnd=0) -> wait for ACK / window update
            if time.time() - last_progress > SEND_STALL_TIMEOUT:
                raise TimeoutError(f"window stuck for {SEND_STALL_TIMEOUT}s (rwnd={peer_rwnd}, cwnd={cwnd}, in_flight={in_flight})")
            if _wait_for_ack(s, client_key, packet_queue, dst_port, src_port):
                last_progress = time.time()
            continue

        chunk_len = min(MSS, usable, len(payload) - bytes_sent_total)
        chunk = payload[bytes_sent_total:bytes_sent_total + chunk_len]
        chunk_seq = (seq + bytes_sent_total) % SEQ_MOD

        is_last_chunk = (bytes_sent_total + chunk_len == len(payload))
        # 0x18 = PSH+ACK on the final chunk; 0x10 = ACK on intermediate chunks
        current_flags = 0x18 if is_last_chunk else 0x10

        offset_res = (5 << 4) + 0
        window = DEFAULT_ADVERTISED_WINDOW
        urg_ptr = 0
        draft_checksum = 0

        # 2. Build draft TCP header with checksum = 0
        tcp_header_temp = struct.pack('!HHLLBBHHH',
            src_port, dst_port, chunk_seq, ack_seq,
            offset_res, current_flags, window, draft_checksum, urg_ptr
        )

        # 3. Build pseudo-header and calculate TCP checksum
        tcp_len = len(tcp_header_temp) + len(chunk)
        pseudo = struct.pack('!4s4sBBH',
            socket.inet_aton(src_ip), socket.inet_aton(dest_ip),
            0, socket.IPPROTO_TCP, tcp_len
        )
        tcp_checksum = checksum(pseudo + tcp_header_temp + chunk)

        # 4. Build final TCP header with calculated checksum
        tcp_header = struct.pack('!HHLLBBHHH',
            src_port, dst_port, chunk_seq, ack_seq,
            offset_res, current_flags, window, tcp_checksum, urg_ptr
        )

        # 5. Build IP header and assemble full packet (IP + TCP + Payload)
        ip_header = build_ip_header(src_ip, dest_ip, socket.IPPROTO_TCP, len(tcp_header) + len(chunk))
        full_packet = ip_header + tcp_header + chunk

        # 6. Transmit packet
        print(f"[Streap_raw] send_tcp_data_segment: seq={chunk_seq}, ack_seq={ack_seq}, chunk_len={chunk_len}, rwnd={peer_rwnd}, cwnd={cwnd}, in_flight={in_flight}, flags=0x{current_flags:02x}")
        s.sendto(full_packet, (dest_ip, 0))

        # 7. Keep it in the unacked queue until the peer ACKs it
        enqueue_unacked_packet(client_key, chunk_seq, chunk_len, full_packet)

        bytes_sent_total += chunk_len
        last_progress = time.time()

    return bytes_sent_total


def clean_expired_connections(timeout=60):
    """Background thread to clean up stale or timed-out connections.

    Args:
         timeout Time expiration for clean-up working
    """
    while True:
        time.sleep(10)
        now = time.time()
        with connections_lock:
            expired = [k for k, session in connections.items() if now - session.last_activity > timeout]
            for k in expired:
                print(f"[Streap_raw] clean_expired_connections: Session [{k[0]}:{k[1]}] Connection timed out ({timeout}s inactivity). Remove connection.")
                del connections[k]
                free_conn_resources(k)


def create_raw_socket() -> socket.socket:
    """
    Create a raw socket for TCP protocol. The raw socket requires root privileges.
    It is raw with listen all packet for incoming port.
    
    Returns:
        Raw socket object
    """
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_RAW, socket.IPPROTO_TCP)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_HDRINCL, 1)

        # TODO: port listener need to be post-procesed later
        #       raw_socket ignore the transport protocol deatails

        print(f"[Streap_raw] Create raw socket binding for 0.0.0.0 listening")
        return sock
    except PermissionError:
        print("Error: Root privileges required (sudo).")
        sys.exit(1)
    except OSError as e:
        print(f"Error creating raw socket: {e}")
        sys.exit(1)


def get_interface_ip(interface_name: str = None) -> str:
    """
    Get the IPv4 address of a network interface.
    
    Args:
        interface_name: Network interface name (e.g., 'enp0s8', 'eth0', 'en0')
                        If None, tries to find the default route interface.
    
    Returns:
        IPv4 address string
    """
    try:
        if interface_name:
            addrs = netifaces.ifaddresses(interface_name)
            if netifaces.AF_INET in addrs:
                return addrs[netifaces.AF_INET][0]['addr']
        else:
            # Try to get default route interface
            gateways = netifaces.gateways()
            default_gateway = gateways.get('default', {}).get(netifaces.AF_INET)
            if default_gateway:
                iface = default_gateway[1]
                addrs = netifaces.ifaddresses(iface)
                if netifaces.AF_INET in addrs:
                    return addrs[netifaces.AF_INET][0]['addr']
    except Exception:
        pass
    
    # Fallback: try to get any non-loopback IP
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def accept(s: socket.socket, listen_ip: str, listen_port: int, interface_name: str = None) -> conn_struct:
    """
    Accept a new connection by performing the 3-way handshake using raw sockets.
    Returns a conn_struct tuple for the established connection.
    Handshakes are serialized to ensure only one 3-way handshake is processed at a time.
    
    Args:
        s: Raw socket
        listen_ip: Server IP to listen on (e.g., '0.0.0.0')
        listen_port: Server port to listen on
        interface_name: Network interface name for sending packets (optional)
    
    Returns:
        conn_struct: Established connection information
    """
    # Start packet dispatcher for this port
    start_packet_dispatcher(s, listen_port)
    # Start background retransmission timer thread
    start_retransmission_thread(s)
    
    # Get actual source IP for sending packets
    if listen_ip == "0.0.0.0":
        send_ip = get_interface_ip(interface_name)
        print(f"[Streap_raw] accept: listen_ip=0.0.0.0, using send_ip={send_ip} for outgoing packets")
    else:
        send_ip = listen_ip
    
    server_seq = 2000
    client_ip = None
    client_port = None

    print(f"[Streap_raw] accept: Waiting for incoming connections on {listen_ip}:{listen_port} (send_ip={send_ip})...")
    try:
        while True:
            # Get packet from dispatcher queue (for SYN packets)
            syn_q = get_packet_queue(_SYN_KEY)
            try:
                packet, addr = syn_q.get(timeout=1.0)
                print(f"[Streap_raw] accept: Got packet from SYN queue")
            except queue.Empty:
                continue

            # Extract IP Header Length
            ihl = (packet[0] & 0x0F) * 4
            tcp_packet = packet[ihl:]
            
            if len(tcp_packet) < 20:
                continue

            # Unpack the received TCP header
            tcph = struct.unpack('!HHLLBBHHH', tcp_packet[:20])
            src_port, dest_port, pkt_seq, pkt_ack, flags = (
                tcph[0],
                tcph[1],
                tcph[2],
                tcph[3],
                tcph[5],
            )
            peer_rwnd = tcph[6]

            # Bypass non-listen port
            if dest_port != listen_port:
                continue

            syn_flag = (flags & 0x02) >> 1
            ack_flag = (flags & 0x10) >> 4

            # Build client_key from client IP and client port
            client_ip = socket.inet_ntoa(packet[12:16])
            client_port = src_port
            client_key = (client_ip, client_port)
            print(f"\n[Streap_raw] accept: Receiv packet from Client ({client_ip}:{client_port}) (Seq={pkt_seq}, SYN={syn_flag}, ACK={ack_flag}, rwnd={peer_rwnd})")

            # Create queue for each connection associated 
            # with tupple client_key=(client_ip, client_port)
            q = get_packet_queue(client_key)
            print(f"[Streap_raw] accept: Createet per-connection queue for {client_key}")
            with connections_lock:
                # Declare initialized session if not available
                if client_key not in connections:
                    connections[client_key] = conn_struct(
                        client_ip=client_ip,
                        client_port=client_port,
                        server_ip=send_ip,
                        server_port=listen_port,
                        state="LISTEN",
                        server_seq=2000,
                        client_seq=0,
                        expected_final_ack=0,
                        last_activity=time.time(),
                        rwnd=peer_rwnd
                    )
                session = connections[client_key]

                        
            # Perform 3 handshake step
            # STEP 1: Obtain client SYN 
            if syn_flag == 1 and ack_flag == 0:
                print(f"\nHandshake1: Received SYN from Client ({client_ip}:{client_port}) (Seq={pkt_seq}, rwnd={peer_rwnd})")

                # Quick duplicate handshake check (fast, no heavy operations)
                with handshake_lock:
                    if handshake_in_progress.get(client_key, False):
                        print(f"[Streap_raw] accept: Handshake already in progress for {client_ip}:{client_port}, dropping SYN")
                        continue
                    handshake_in_progress[client_key] = True

                # STEP 2: Reply SYN-ACK immediately
                # Build TCP packet for SYN-ACK
                next_ack = (pkt_seq + 1) % SEQ_MOD
                syn_ack_packet = build_tcp_packet(send_ip, client_ip, listen_port, client_port,
                                                  seq=server_seq, ack_seq=next_ack, syn=1, ack=1,
                                                  window=DEFAULT_ADVERTISED_WINDOW)
                ip_header = build_ip_header(send_ip, client_ip, socket.IPPROTO_TCP, len(syn_ack_packet))
                full_packet = ip_header + syn_ack_packet

                # Send SYN-ACK packet
                print(f"[Streap_raw] accept: Sending SYN-ACK to {client_ip}:{client_port} from {send_ip}:{listen_port}")
                print(f"[Streap_raw] accept: SYN-ACK packet size: {len(full_packet)} bytes (IP={len(ip_header)}, TCP={len(syn_ack_packet)})")
                bytes_sent = s.sendto(full_packet, (client_ip, 0))
                print(f"Handshake2: Sent SYN-ACK to Client (Seq={server_seq}, Ack={next_ack}, bytes_sent={bytes_sent})")

                # Register connection to the associated queue for each connection associated 
                # with tupple client_key=(client_ip, client_port)
                with connections_lock:
                    connections[client_key] = conn_struct(
                        client_ip=client_ip,
                        client_port=client_port,
                        server_ip=send_ip,  # Use actual sending IP
                        server_port=listen_port,
                        state="SYN_RCVD",
                        server_seq=server_seq,
                        client_seq=pkt_seq,
                        expected_final_ack=server_seq + 1,
                        last_activity=time.time(),
                        rwnd=peer_rwnd
                    )
                    session = connections[client_key]

                # STEP 3: Wait for client FIN-ACK
                # The final ACK will arrive on the per-connection queue, not the SYN queue
                deadline = time.time() + 10.0
                while time.time() < deadline:
                    try:
                        packet, addr = q.get(timeout=0.5)
                        print(f"[Streap_raw] accept: Got packet from per-connection queue for {client_ip}:{client_port}")
                    except queue.Empty:
                        print(f"[Streap_raw] accept: Per-connection queue empty for {client_ip}:{client_port}, waiting...")
                        continue

                    # Extract IP Header Length
                    ihl = (packet[0] & 0x0F) * 4
                    tcp_packet = packet[ihl:]
                    
                    if len(tcp_packet) < 20:
                        continue

                    # Unpack the received TCP header
                    tcph = struct.unpack('!HHLLBBHHH', tcp_packet[:20])
                    src_port, dest_port, pkt_seq, pkt_ack, flags = (
                        tcph[0],
                        tcph[1],
                        tcph[2],
                        tcph[3],
                        tcph[5],
                    )
                    peer_rwnd = tcph[6]

                    syn_flag = (flags & 0x02) >> 1
                    ack_flag = (flags & 0x10) >> 4
                    print(f"[Streap_raw] accept: Received packet in handshake wait - SYN={syn_flag}, ACK={ack_flag}, Seq={pkt_seq}, Ack={pkt_ack}, rwnd={peer_rwnd}")

                    # Check if this is the final ACK (ACK only, no SYN)
                    if syn_flag == 0 and ack_flag == 1:
                        print(f"[Streap_raw] accept: handshake3 Received FIN-ACK from Client (Seq={pkt_seq}, Ack={pkt_ack}, rwnd={peer_rwnd})")

                        with connections_lock:
                            if session.state != "SYN_RCVD":
                                print(f"[Streap_raw] accept: Non handshake state for {client_ip}:{client_port}")
                                break

                            # Update connection to ESTABLISHED
                            connections[client_key] = conn_struct(
                                client_ip=client_ip,
                                client_port=client_port,
                                server_ip=send_ip,
                                server_port=listen_port,
                                state="ESTABLISHED",
                                server_seq=pkt_ack,
                                client_seq=pkt_seq,
                                expected_final_ack=session.expected_final_ack,
                                last_activity=time.time(),
                                rwnd=peer_rwnd
                            )
                            session = connections[client_key]

                        # Clear handshake in progress flag
                        with handshake_lock:
                            handshake_in_progress[client_key] = False

                        print(f"[Streap_raw] Etablished handshak with connection: ({client_ip}:{client_port}) ESTABLISHED")
                        
                        # Return the established connection info
                        return session
                
                # Fallback of the handshake timeout
                print(f"[Streap_raw] Handshake timeout for {client_ip}:{client_port}")
                with handshake_lock:
                    handshake_in_progress[client_key] = False
                remove_packet_queue(client_key)
                with connections_lock:
                    connections.pop(client_key, None)
                continue

            # STEP 3 Exception handling: Capture FIN ACK on SYN queue ---
            if session.state == "SYN_RCVD" and syn_flag == 0 and ack_flag == 1:
                print(f"[Streap_raw] accept: handshake3 received Final ACK from Client on SYN queue (Seq={pkt_seq}, Ack={pkt_ack}, rwnd={peer_rwnd})")
                print(f"[Streap_raw] accept: Fallback - got final ACK on SYN queue for {client_ip}:{client_port}")

                with connections_lock:
                    if session.state != "SYN_RCVD":
                        print(f"[Streap_raw] accept: Non handshake state for {client_ip}:{client_port}")
                        continue

                    # Update connection to ESTABLISHED
                    connections[client_key] = conn_struct(
                        client_ip=client_ip,
                        client_port=client_port,
                        server_ip=send_ip,
                        server_port=listen_port,
                        state="ESTABLISHED",
                        server_seq=pkt_ack,
                        client_seq=pkt_seq,
                        expected_final_ack=session.expected_final_ack,
                        last_activity=time.time(),
                        rwnd=peer_rwnd
                    )
                    session = connections[client_key]

                # Clear handshake in progress flag
                with handshake_lock:
                    handshake_in_progress[client_key] = False

                print(f"[Streap_raw] Etablished handshak with connection: ({client_ip}:{client_port}) ESTABLISHED")
                
                # Return the established connection info
                return session

    except KeyboardInterrupt:
        print("\n[-] Server stopped.")
        # Clear handshake flags on interrupt
        with handshake_lock:
            handshake_in_progress.clear()
        raise


def run_conn_recv(s: socket.socket, conn_info: conn_struct) -> bytes:
    """
    Receive data on an established connection using raw sockets.
    This function handles incoming packets for a specific connection by reading
    from the packet dispatcher's per-connection queue.
    
    Args:
        s: raw socket
        conn_info: conn_struct tuple for the connection
    
    Returns:
        bytes: The received data payload, or empty bytes if connection closed
    """
    client_ip = conn_info.client_ip
    client_port = conn_info.client_port
    client_key = (client_ip, client_port)
    listen_ip = conn_info.server_ip
    listen_port = conn_info.server_port
    
    # Get the packet queue for this connection from the dispatcher
    packet_queue = get_packet_queue(client_key)
    
    print(f"[Streap_raw] run_conn_recv: Starting receive loop for {client_ip}:{client_port} (waiting for data...)")
    
    try:
        while True:
            # Check for packets needing retransmission
            check_and_retransmit(s, client_key, client_ip)

            # Get packet from the dispatcher queue instead of reading directly from socket
            try:
                packet, addr = _next_packet(client_key, packet_queue, 0.5)
            except queue.Empty:
                check_and_retransmit(s, client_key, client_ip)
                with connections_lock:
                    gone = client_key not in connections
                if gone:
                    # aborted (max retries) or cleaned up by timeout thread
                    print(f"[Streap_raw] run_conn_recv: Connection {client_ip}:{client_port} is gone, stop receiving")
                    return b""
                continue

            # Extract IP Header Length
            ihl = (packet[0] & 0x0F) * 4
            tcp_packet = packet[ihl:]
            
            if len(tcp_packet) < 20:
                continue

            # Unpack the received TCP header
            tcph = struct.unpack('!HHLLBBHHH', tcp_packet[:20])
            src_port, dest_port, pkt_seq, pkt_ack, flags = (
                tcph[0],
                tcph[1],
                tcph[2],
                tcph[3],
                tcph[5],
            )
            pkt_rwnd = tcph[6]

            # Bypass non-listen port
            if dest_port != listen_port:
                continue

            # Check if this packet is for our connection
            if src_port != client_port:
                continue
            
            syn_flag = (flags & 0x02) >> 1
            ack_flag = (flags & 0x10) >> 4
            psh_flag = (flags & 0x08) >> 3
            fin_flag = (flags & 0x01)
            rst_flag = (flags & 0x04) >> 2

            print(f"[Streap_raw] run_conn_recv: Received packet from {client_ip}:{client_port} (SYN={syn_flag}, ACK={ack_flag}, PSH={psh_flag}, FIN={fin_flag}, RST={rst_flag}, Seq={pkt_seq}, Ack={pkt_ack}, rwnd={pkt_rwnd})")

            tcp_header_len = ((tcp_packet[12] >> 4) & 0x0F) * 4
            has_data = len(tcp_packet) > tcp_header_len

            # Process cumulative ACK to remove acknowledged packets from unacked queue
            if ack_flag:
                pure = not has_data and not (syn_flag or fin_flag or rst_flag)
                acknowledge_packets(client_key, pkt_ack, s=s, pure_ack=pure)

            with connections_lock:
                if client_key not in connections:
                    return b""
                session = connections[client_key]._replace(rwnd=pkt_rwnd, last_activity=time.time())
                connections[client_key] = session

            # Handle FIN (Passive Close - 4-way termination handshake)
            if fin_flag:
                print(f"[Streap_raw] run_conn_recv: Received FIN from {client_ip}:{client_port} (Passive Close)")
                # 1. Send ACK for Client's FIN (State -> CLOSE_WAIT)
                client_fin_ack = (pkt_seq + 1) % SEQ_MOD
                ack_packet = build_tcp_packet(listen_ip, client_ip, listen_port, client_port,
                                              seq=session.server_seq, ack_seq=client_fin_ack, ack=1,
                                              window=DEFAULT_ADVERTISED_WINDOW)
                ip_header = build_ip_header(listen_ip, client_ip, socket.IPPROTO_TCP, len(ack_packet))
                s.sendto(ip_header + ack_packet, (client_ip, 0))
                print(f"[Streap_raw] run_conn_recv: Sent ACK for client FIN (Ack={client_fin_ack})")

                # 2. Send Server's own FIN+ACK (State -> LAST_ACK)
                server_fin_seq = session.server_seq
                fin_packet = build_tcp_packet(listen_ip, client_ip, listen_port, client_port,
                                              seq=server_fin_seq, ack_seq=client_fin_ack, ack=1, fin=1,
                                              window=DEFAULT_ADVERTISED_WINDOW)
                ip_header = build_ip_header(listen_ip, client_ip, socket.IPPROTO_TCP, len(fin_packet))
                full_fin_packet = ip_header + fin_packet
                s.sendto(full_fin_packet, (client_ip, 0))
                print(f"[Streap_raw] run_conn_recv: Sent Server FIN to {client_ip}:{client_port} (Seq={server_fin_seq}, Ack={client_fin_ack})")

                # Track FIN in unacked queue for RTO reliability
                enqueue_unacked_packet(client_key, server_fin_seq, 1, full_fin_packet)

                # 3. Wait for Client's final ACK acknowledging server's FIN
                deadline = time.time() + 2.0
                while time.time() < deadline:
                    check_and_retransmit(s, client_key, client_ip)
                    try:
                        pkt, _ = _next_packet(client_key, packet_queue, 0.3)
                        ihl = (pkt[0] & 0x0F) * 4
                        tcp_p = pkt[ihl:]
                        if len(tcp_p) >= 20:
                            th = struct.unpack('!HHLLBBHHH', tcp_p[:20])
                            if th[0] == client_port and th[1] == listen_port:
                                if (th[5] & 0x10) and th[3] >= server_fin_seq + 1:
                                    print(f"[Streap_raw] run_conn_recv: Received final ACK from {client_ip}:{client_port} (Ack={th[3]}), connection CLOSED")
                                    acknowledge_packets(client_key, th[3])
                                    break
                    except queue.Empty:
                        check_and_retransmit(s, client_key, client_ip)

                # 4. Graceful resource cleanup
                with connections_lock:
                    connections.pop(client_key, None)
                free_conn_resources(client_key)
                print(f"[Streap_raw] run_conn_recv: Connection {client_ip}:{client_port} cleanly terminated.")
                return b""

            # Handle RST (connection reset)
            if rst_flag:
                print(f"[Streap_raw] Received RST from {client_ip}:{client_port}")
                with connections_lock:
                    connections.pop(client_key, None)
                free_conn_resources(client_key)
                return b""

            # Update last activity
            with connections_lock:
                if client_key in connections:
                    connections[client_key] = session._replace(last_activity=time.time())

            # Handle data payload (PSH + ACK) or (ACK with data) - Fast path ACK
            # Some clients may not set PSH flag for small requests
            if (psh_flag and ack_flag) or (ack_flag and has_data and not syn_flag and not fin_flag and not rst_flag):
                # header length from data offset, so TCP options are skipped
                app_payload = tcp_packet[tcp_header_len:]

                if len(app_payload) > 0:
                    # check the segment is the one we expect (client_seq = next byte we want)
                    expected = session.client_seq
                    already_have = seq_diff(expected, pkt_seq)
                    if already_have < 0 or already_have >= len(app_payload):
                        # < 0  : segment from the future, something before it got lost
                        # >= len: old duplicate, client retransmitted because our ACK was lost/late
                        # dont give it to the app again, just ACK what we really have
                        print(f"[Streap_raw] Out of order / duplicate segment from {client_ip}:{client_port} (Seq={pkt_seq}, expected={expected}), re-ACK {expected}")
                        dup_ack = build_tcp_packet(session.server_ip, client_ip, listen_port, client_port,
                                                   seq=session.server_seq, ack_seq=expected, ack=1,
                                                   window=DEFAULT_ADVERTISED_WINDOW)
                        ip_header = build_ip_header(session.server_ip, client_ip, socket.IPPROTO_TCP, len(dup_ack))
                        s.sendto(ip_header + dup_ack, (client_ip, 0))
                        continue
                    if already_have > 0:
                        # overlaps with bytes we got before, only keep the new part
                        app_payload = app_payload[already_have:]

                    print(f"[Streap_raw] Received {len(app_payload)} bytes of data from {client_ip}:{client_port}")
                    print(f"[Streap_raw] Received payload: {app_payload[:100]}...")

                    # Send ACK for received data IMMEDIATELY (fast path)
                    next_ack = (expected + len(app_payload)) % SEQ_MOD

                    ack_packet = build_tcp_packet(session.server_ip, client_ip, listen_port, client_port,
                                                  seq=session.server_seq, ack_seq=next_ack, ack=1,
                                                  window=DEFAULT_ADVERTISED_WINDOW)
                    ip_header = build_ip_header(session.server_ip, client_ip, socket.IPPROTO_TCP, len(ack_packet))
                    s.sendto(ip_header + ack_packet, (client_ip, 0))
                    print(f"[Streap_raw] Sent ACK for data (Ack={next_ack})")
                    
                    # Update sequence numbers AFTER ACK sent
                    with connections_lock:
                        if client_key in connections:
                            connections[client_key] = session._replace(
                                server_seq=session.server_seq,
                                client_seq=next_ack,
                                last_activity=time.time()
                            )
                        
                    # Return the received payload
                    return app_payload

            # Handle pure ACK (no data)
            elif ack_flag and not syn_flag and not psh_flag and not has_data:
                print(f"[Streap_raw] Received ACK from {client_ip}:{client_port} (Ack={pkt_ack})")
                with connections_lock:
                    if client_key in connections:
                        connections[client_key] = session._replace(
                            server_seq=max(session.server_seq, pkt_ack),
                            rwnd=pkt_rwnd,
                            last_activity=time.time()
                        )

    except KeyboardInterrupt:
        print("\n[Streap_raw] Receive loop interrupted.")
        return b""
    except Exception as e:
        print(f"[Streap_raw] Error in run_conn_recv: {e}")
        return b""


def run_conn_send(s: socket.socket, conn_info: conn_struct, payload: bytes) -> int:
    """
    Send data on an established connection using raw sockets.
    
    Args:
        s: Raw socket
        conn_info: connection_struct tuple for the connection
        payload: Bytes payload to send
    
    Returns:
        int: Number of bytes sent, or -1 on error
    """
    client_ip = conn_info.client_ip
    client_port = conn_info.client_port
    client_key = (client_ip, client_port)
    listen_ip = conn_info.server_ip
    listen_port = conn_info.server_port
    
    with connections_lock:
        if client_key not in connections:
            print(f"[Streap_raw] run_conn_send Connection not found for {client_ip}:{client_port}")
            return -1
        session = connections[client_key]
    
    try:
        bytes_sent = send_tcp_data_segment(
            s, listen_ip, client_ip, listen_port, client_port,
            seq=session.server_seq, ack_seq=session.client_seq, payload=payload
        )
        
        print(f"[Streap_raw] run_conn_send Sent {bytes_sent} bytes to {client_ip}:{client_port}")
        
        # Update sequence numbers
        with connections_lock:
            if client_key in connections:
                curr = connections[client_key]
                connections[client_key] = curr._replace(
                    server_seq=max(curr.server_seq, session.server_seq + bytes_sent),
                    last_activity=time.time()
                )
        
        return bytes_sent
        
    except Exception as e:
        print(f"[Streap_raw] run_conn_send Error in run_conn_send: {e}")
        return -1


def close_connection(s: socket.socket, conn_info: conn_struct):
    """
    Perform a graceful 4-way TCP disconnection handshake (Active Close).
    1. Sends FIN-ACK to client (State: FIN_WAIT_1).
    2. Waits for client ACK acknowledging server FIN (State: FIN_WAIT_2).
    3. Waits for client FIN (or simultaneous FIN-ACK).
    4. Sends final ACK acknowledging client FIN (State: TIME_WAIT / CLOSED).
    Cleans up all connection state, queues, and resources.
    """
    client_ip = conn_info.client_ip
    client_port = conn_info.client_port
    client_key = (client_ip, client_port)
    listen_ip = conn_info.server_ip
    listen_port = conn_info.server_port

    with connections_lock:
        if client_key not in connections:
            print(f"[Streap_raw] close_connection: Connection already closed for {client_ip}:{client_port}")
            free_conn_resources(client_key)
            return
        session = connections[client_key]
        if session.state == "CLOSED":
            connections.pop(client_key, None)
            free_conn_resources(client_key)
            return

    packet_queue = get_packet_queue(client_key)

    # If client already sent FIN (State: CLOSE_WAIT), server sends FIN+ACK and waits for final ACK (LAST_ACK)
    if session.state == "CLOSE_WAIT":
        server_fin_seq = session.server_seq
        client_fin_ack = session.client_seq
        fin_packet = build_tcp_packet(listen_ip, client_ip, listen_port, client_port,
                                      seq=server_fin_seq, ack_seq=client_fin_ack, ack=1, fin=1,
                                      window=DEFAULT_ADVERTISED_WINDOW)
        ip_header = build_ip_header(listen_ip, client_ip, socket.IPPROTO_TCP, len(fin_packet))
        full_fin = ip_header + fin_packet
        s.sendto(full_fin, (client_ip, 0))
        print(f"[Streap_raw] close_connection: Sent Server FIN to {client_ip}:{client_port} (Seq={server_fin_seq}, Ack={client_fin_ack})")

        deadline = time.time() + 2.0
        while time.time() < deadline:
            try:
                pkt, _ = _next_packet(client_key, packet_queue, 0.3)
                ihl = (pkt[0] & 0x0F) * 4
                tcp_p = pkt[ihl:]
                if len(tcp_p) >= 20:
                    th = struct.unpack('!HHLLBBHHH', tcp_p[:20])
                    if th[0] == client_port and th[1] == listen_port:
                        if (th[5] & 0x10) and th[3] >= server_fin_seq + 1:
                            print(f"[Streap_raw] close_connection: Received final ACK from {client_ip}:{client_port} (Ack={th[3]})")
                            break
            except queue.Empty:
                pass

        with connections_lock:
            connections.pop(client_key, None)
        free_conn_resources(client_key)
        print(f"[Streap_raw] close_connection: Passive close completed cleanly for {client_ip}:{client_port}")
        return

    # Standard Active Close:
    # Step 1: Send Server FIN+ACK (State -> FIN_WAIT_1)
    fin_seq = session.server_seq
    fin_ack = session.client_seq
    fin_packet = build_tcp_packet(listen_ip, client_ip, listen_port, client_port,
                                  seq=fin_seq, ack_seq=fin_ack, ack=1, fin=1,
                                  window=DEFAULT_ADVERTISED_WINDOW)
    ip_header = build_ip_header(listen_ip, client_ip, socket.IPPROTO_TCP, len(fin_packet))
    full_fin_packet = ip_header + fin_packet

    s.sendto(full_fin_packet, (client_ip, 0))
    print(f"[Streap_raw] close_connection: Step 1 Sent FIN to {client_ip}:{client_port} (Seq={fin_seq}, Ack={fin_ack})")

    # Track FIN in unacked queue for RTO reliability (FIN occupies 1 seq)
    enqueue_unacked_packet(client_key, fin_seq, 1, full_fin_packet)

    with connections_lock:
        if client_key in connections:
            connections[client_key] = session._replace(
                state="FIN_WAIT_1",
                server_seq=fin_seq + 1,
                last_activity=time.time()
            )

    # Steps 2 & 3: Wait for Client's ACK (FIN_WAIT_2) and Client's FIN (TIME_WAIT/CLOSED)
    fin_acked = False
    peer_fin_received = False
    deadline = time.time() + 3.0

    while time.time() < deadline:
        # Check RTO for FIN segment
        check_and_retransmit(s, client_key, client_ip)

        try:
            packet, addr = _next_packet(client_key, packet_queue, 0.3)
        except queue.Empty:
            check_and_retransmit(s, client_key, client_ip)
            continue

        ihl = (packet[0] & 0x0F) * 4
        tcp_packet = packet[ihl:]
        if len(tcp_packet) < 20:
            continue

        tcph = struct.unpack('!HHLLBBHHH', tcp_packet[:20])
        src_p, dst_p, pkt_seq, pkt_ack, flags = tcph[0], tcph[1], tcph[2], tcph[3], tcph[5]
        if src_p != client_port or dst_p != listen_port:
            continue

        ack_flag = (flags & 0x10) >> 4
        fin_flag = (flags & 0x01)
        rst_flag = (flags & 0x04) >> 2

        if rst_flag:
            print(f"[Streap_raw] close_connection: Received RST from {client_ip}:{client_port}, resetting")
            break

        # Step 2: Client ACKs server's FIN
        if ack_flag and pkt_ack >= fin_seq + 1:
            fin_acked = True
            acknowledge_packets(client_key, pkt_ack)
            print(f"[Streap_raw] close_connection: Step 2 Received ACK for FIN from {client_ip}:{client_port} (Ack={pkt_ack})")

        # Step 3: Client sends FIN
        if fin_flag:
            peer_fin_received = True
            print(f"[Streap_raw] close_connection: Step 3 Received FIN from {client_ip}:{client_port} (Seq={pkt_seq})")
            # Step 4: Send final ACK for Client's FIN
            final_ack = pkt_seq + 1
            ack_pkt = build_tcp_packet(listen_ip, client_ip, listen_port, client_port,
                                        seq=fin_seq + 1, ack_seq=final_ack, ack=1,
                                        window=DEFAULT_ADVERTISED_WINDOW)
            ip_h = build_ip_header(listen_ip, client_ip, socket.IPPROTO_TCP, len(ack_pkt))
            s.sendto(ip_h + ack_pkt, (client_ip, 0))
            print(f"[Streap_raw] close_connection: Step 4 Sent final ACK to {client_ip}:{client_port} (Ack={final_ack})")

        if fin_acked and peer_fin_received:
            print(f"[Streap_raw] close_connection: 4-way termination handshake completed successfully for {client_ip}:{client_port}")
            break

    # Graceful resource cleanup
    with connections_lock:
        connections.pop(client_key, None)
    free_conn_resources(client_key)
    print(f"[Streap_raw] close_connection: Resources cleanly freed for {client_ip}:{client_port}")


def close_all_connections():
    """Close all connections and clean up."""
    with connections_lock:
        connections.clear()
    with unacked_lock:
        unacked_queues.clear()
        cong_state.clear()
    with pending_lock:
        pending_packets.clear()
