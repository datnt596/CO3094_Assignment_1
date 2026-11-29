# StreapRous - Stream-based Webapp Routing for Course CO3093/CO3094

Webapp Routing Framework with streaming-based raw TCP socket HTTP server for HCMUT Course CO3093/CO3094.

## Prerequisites (Linux / WSL2 for Raw Sockets)
```bash
sudo apt update
sudo apt install -y python3 python3-pip net-tools iptables curl
pip3 install netifaces cryptography
```

## 1. Run Backend HTTP Server (Raw Socket Mode on Linux)
```bash
sudo python3 start_backend.py --server-ip <LINUX_IP> --server-port 9000
curl -v http://<LINUX_IP>:9000/
```
*(Localhost `127.0.0.1` automatically runs in standard socket mode so Windows/local dev works without `sudo`.)*

## 2. Run StreapRous Collaboration WebApp & Connect Clients
```bash
# Localhost (browser test):
python3 start_sampleapp.py --server-ip 127.0.0.1 --server-port 2026

# Linux Raw Socket mode:
sudo python3 start_sampleapp.py --server-ip <LINUX_IP> --server-port 2026
```
Open `http://127.0.0.1:2026/` (or `http://<LINUX_IP>:2026/` in Raw Socket mode) in multiple browser tabs and log in using the built-in accounts: `alice / 1234`, `bob / 1234`, or `admin / 1234`.

## 3. Run Reverse Proxy (Round-Robin Load Balancing)
```bash
python3 start_backend.py --server-ip 127.0.0.1 --server-port 9001
python3 start_backend.py --server-ip 127.0.0.1 --server-port 9002
python3 start_proxy.py --server-ip 127.0.0.1 --server-port 8080
curl -H "Host: app2.local" http://127.0.0.1:8080/
```

## License

See [LICENSE](LICENSE) - educational use only for CO3093/CO3094.
