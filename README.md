# Distributed Streaming-Based Client-Server Collaboration Application

A hybrid client-server and peer-to-peer (P2P) collaboration application built in Python without external web frameworks. A central **Tracker Server** runs an HTTP/1.1 REST control plane over a custom raw-socket TCP transport stack (3-way handshake, sliding window, flow control, and CUBIC congestion control), while Peer Daemons exchange direct P2P chat/synchronization frames and expose a lightweight local browser UI.



## Prerequisites

- **Python**: Version **3.6 or higher**
- **Central Tracker Host**: A **Linux machine or Linux VM** (e.g., Ubuntu/Debian on VirtualBox or VMware) with `sudo` privileges and `iptables` installed. Root access is required to open `SOCK_RAW` sockets and suppress kernel TCP `RST` packets.
- **Peer Hosts**: macOS, Windows, or Linux (either multiple machines on the same LAN, or multiple terminal windows on a single host machine connected to the Linux VM).

---

## Step 1: Clone the Repository and Install Dependencies

Run the following steps on **both the Linux VM (Tracker)** and **each Peer machine**.

### 1.1 Clone the project

```bash
git clone https://github.com/nam21-12-06/Computer-Network-Assignment.git
cd Computer-Network-Assignment
```

### 1.2 Install Python dependencies

On **each Peer machine**, install `cryptography` (required for AES-256-GCM P2P payload encryption):

```bash
pip3 install cryptography
```

*(Note: The Tracker Server itself does not require `cryptography`. On older Python 3.6 peer environments, pin a compatible wheel such as `pip3 install cryptography==40.0.2` if needed.)*

On the **Linux VM (Tracker)**, ensure `iptables` is installed and optionally install `netifaces` for automatic network interface detection:

```bash
sudo apt update && sudo apt install -y python3-pip iptables
sudo pip3 install netifaces
```


---

## Step 2: Set Up and Run the Central Tracker Server (Linux VM)

### 2.1 Configure VM networking and find the VM IP

1. In VirtualBox / VMware, set the VM network adapter to:
   - **Bridged Adapter** — if peers run on **different physical machines** (e.g., macOS + Windows) on the same Wi-Fi/LAN.
   - **Host-Only Adapter** (or **Bridged**) — if all peer terminal windows run on the **host machine** that hosts the VM.
2. Inside the Linux VM, check the VM's non-loopback IPv4 address and interface name:

```bash
ifconfig
```

Note the IP address (for example `192.168.88.112`) 

> **Important:** The raw-socket backend does **not** accept loopback addresses (`127.0.0.1` / `localhost`). Always bind to the VM's real LAN or Host-Only IP address.

### 2.2 Start the Tracker Server

From the repository root inside the Linux VM, run:

```bash
sudo python3 start_tracker_app.py --server-ip <TRACKER_VM_IP> --server-port 2027 
```

Example:

```bash
sudo python3 start_tracker_app.py --server-ip 192.168.88.112 --server-port 2027
```

---

## Step 3: Start and Connect Peer Clients

### Demo Accounts

The tracker includes three built-in accounts defined in `apps/authentication.py`:

| Username | Password |
| :--- | :--- |
| `alice` | `123` |
| `bob` | `123` |
| `user1` | `password` |

Replace `<TRACKER_VM_IP>`, `<PEER_A_IP>`, `<PEER_B_IP>`, and `<HOST_IP>` with your actual IPv4 addresses (do **not** prefix `--advertised-ip` with `http://`).

---

### Option A: Multiple Physical Machines on the Same LAN (e.g., macOS + Windows)

1. Find each peer machine's LAN IPv4 address:
   - **macOS / Linux:** `ifconfig`
   - **Windows:** `ipconfig`
2. **On Machine A (Alice):**

```bash
python3 start_peer.py --peer-id peer-alice --user-id alice --tracker http://<TRACKER_VM_IP>:2027 --listen-ip 0.0.0.0 --listen-port 9101 --advertised-ip <PEER_A_IP> --ui-host 127.0.0.1 --ui-port 8101
```

3. **On Machine B (Bob):**

```bash
python3 start_peer.py --peer-id peer-bob --user-id bob --tracker http://<TRACKER_VM_IP>:2027 --listen-ip 0.0.0.0 --listen-port 9102 --advertised-ip <PEER_B_IP> --ui-host 127.0.0.1 --ui-port 8102
```


---

### Option B: Multiple Terminal Windows on One Host Machine (with Linux VM Tracker)

Use the host machine's LAN/Host-Only IP (`<HOST_IP>`) as `--advertised-ip`, and assign unique `--peer-id`, `--listen-port`, and `--ui-port` values to each terminal:

**Terminal 1 — Peer A (`alice`):**
```bash
python3 start_peer.py --peer-id peer-alice --user-id alice --tracker http://<TRACKER_VM_IP>:2027 --listen-ip 0.0.0.0 --listen-port 9101 --advertised-ip <HOST_IP> --ui-host 127.0.0.1 --ui-port 8101
```

**Terminal 2 — Peer B (`bob`):**
```bash
python3 start_peer.py --peer-id peer-bob --user-id bob --tracker http://<TRACKER_VM_IP>:2027 --listen-ip 0.0.0.0 --listen-port 9102 --advertised-ip <HOST_IP> --ui-host 127.0.0.1 --ui-port 8102
```

**Terminal 3 — Peer C (`user1`, optional for group/broadcast testing):**
```bash
python3 start_peer.py --peer-id peer-user1 --user-id user1 --tracker http://<TRACKER_VM_IP>:2027 --listen-ip 0.0.0.0 --listen-port 9103 --advertised-ip <HOST_IP> --ui-host 127.0.0.1 --ui-port 8103
```

---

### Step 3.4: Connect and Collaborate in the Web UI

1. Open the local Web UI for each peer in separate browser tabs/windows:
   - **Alice:** `http://127.0.0.1:8101/chat` → sign in with `alice` / `123`
   - **Bob:** `http://127.0.0.1:8102/chat` → sign in with `bob` / `123`
   - **User1 (optional):** `http://127.0.0.1:8103/chat` → sign in with `user1` / `password`
2. Under **Online Peers**, click **Refresh**, then click **Connect** next to the target peer to establish a direct encrypted P2P connection.
3. Use the workspace to:
   - Send **Broadcast** messages (`# broadcast`) to all connected peers.
   - Open a **DM** for direct 1-to-1 encrypted messaging.
   - **Create / Join / Leave** channels and exchange channel-scoped group messages.
   - Click **Sync** to fetch missed messages after reconnecting.

*(Tip: To persist chat history across restarts instead of using in-memory SQLite, pass `--db-path alice.db` to `start_peer.py`. To auto-login without using the browser form, pass `--password 123`.)*

---

## Step 4: Stopping & Troubleshooting

### Clean Shutdown

1. Click **Logout** in each peer's Web UI.
2. Press `Ctrl+C` in each peer terminal, then `Ctrl+C` in the Linux VM tracker terminal.
3. *(Optional)* Remove the `iptables` RST-drop rule on the Linux VM when finished:
   ```bash
   sudo iptables -D OUTPUT -p tcp --sport 2027 --tcp-flags RST RST -j DROP
   ```

### Common Issues

| Problem | Cause & Fix |
| :--- | :--- |
| `ValueError: Invalid localhost address` | The raw-socket tracker cannot bind to `127.0.0.1`. Pass the Linux VM's real LAN/Host-Only IP to `--server-ip`. |
| `PermissionError: Root privileges required` | Run `start_tracker_app.py` with `sudo` on Linux. |
| `ModuleNotFoundError: No module named 'cryptography'` | Run `pip3 install cryptography` (use `sudo pip3 install cryptography` on the Linux VM if running with `sudo`). |
| Peer fails to connect to another peer | Ensure `--advertised-ip` is a plain IPv4 address (e.g., `192.168.88.143`, **not** `http://192.168.88.143`) and OS firewalls allow the `--listen-port` (`9101`, `9102`, ...). |
| Tracker timeout from host/LAN | Check VM network mode (Bridged / Host-Only), verify `ping <TRACKER_VM_IP>`, and ensure the `--interface` matches `ip -4 addr`. |

---

## Project Structure

```text
.
├── start_tracker_app.py             # Entry point for the raw-socket Central Tracker Server
├── start_peer.py                    # Entry point for Peer Daemon (+ optional local Web UI)
├── start_backend.py                 # Interface detection and kernel RST-blocking helpers
├── apps/
│   ├── authentication.py            # HTTP Basic Auth (RFC 7235) & session cookies (RFC 6265)
│   ├── tracker.py                   # Thread-safe TrackerService facade
│   ├── tracker_app.py               # Tracker REST API routes (/login, /tracker/*, /channels/*)
│   ├── tracker_modules/             # Peer registry (TTL), channels, data models
│   ├── peer.py                      # PeerNode lifecycle & heartbeat manager
│   └── peer_modules/                # TrackerClient, encrypted framing, P2P connections, bridge, Web UI
├── daemon/                          # Custom HTTP/1.1 parser, router (StreapRous), HttpAdapter, raw backend
├── streaprous_socket/               # Raw-socket TCP 3-way handshake, packet dispatcher, send/recv
├── modules/
│   ├── transport_control/           # Flow control (rwnd), CUBIC congestion control, RTO/Karn reliability
│   └── p2p/                         # AES-256-GCM security module & messaging/SQLite/sync engine
├── www/
│   └── chat.html                    # Minimal single-page Web UI (plain HTML + JS)
└── LICENSE
```

---

## License

See [LICENSE](LICENSE) for educational-use terms (CO3093/CO3094).
