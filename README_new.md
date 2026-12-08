# StreapRous - Stream-based Webapp Routing for Course CO3093/CO3094

Webapp Routing Framework with streaming-based socket HTTP server for HCMC University of Technology Course CO3093/CO3094.

## Demo accounts

| Username | Password |
| --- | --- |
| `alice` | `123` |
| `bob` | `123` |
| `user1` | `password` |

## Run locally with the web UI

Run the following commands from the repository root. Use a separate terminal for the tracker and each peer.

### 1. Start the tracker

Open terminal 1 and run:

```bash
python start_tracker_app.py --server-ip 127.0.0.1 --server-port 2027
```

Keep this terminal open. Tracker and channel requests require an authenticated session.

### 2. Start Alice's peer

Open terminal 2 and run:

```bash
python start_peer.py --peer-id peer-a --user-id alice --tracker http://127.0.0.1:2027 --listen-ip 127.0.0.1 --listen-port 9100 --advertised-ip 127.0.0.1 --ui-host 127.0.0.1 --ui-port 8101
```

Keep the terminal open. Open **http://127.0.0.1:8101/chat** in a browser and log in with `alice` / `123`.

### 3. Start Bob's peer

Open terminal 3 and run:

```bash
python start_peer.py --peer-id peer-b --user-id bob --tracker http://127.0.0.1:2027 --listen-ip 127.0.0.1 --listen-port 9101 --advertised-ip 127.0.0.1 --ui-host 127.0.0.1 --ui-port 8102
```

Keep the terminal open. Open **http://127.0.0.1:8102/chat** in a separate browser tab and log in with `bob` / `123`.

### 4. Connect and chat

In either peer's web UI, refresh the online peer list and select **Connect** for the other peer. You can then send direct messages or create and join channels. To stop the application, log out and press `Ctrl+C` in each terminal.

## Run on separate machines

Replace `TRACKER_IP`, `ALICE_IP`, and `BOB_IP` below with the reachable IP address of each machine. Run the commands from the repository root on their respective machines.

On the tracker machine:

```bash
python start_tracker_app.py --server-ip 0.0.0.0 --server-port 2027
```

On Alice's machine:

```bash
python start_peer.py --peer-id peer-a --user-id alice --tracker http://TRACKER_IP:2027 --listen-ip 0.0.0.0 --listen-port 9100 --advertised-ip ALICE_IP --ui-host 127.0.0.1 --ui-port 8101
```

On Bob's machine:

```bash
python start_peer.py --peer-id peer-b --user-id bob --tracker http://TRACKER_IP:2027 --listen-ip 0.0.0.0 --listen-port 9101 --advertised-ip BOB_IP --ui-host 127.0.0.1 --ui-port 8102
```

Open `http://127.0.0.1:8101/chat` on Alice's machine and `http://127.0.0.1:8102/chat` on Bob's machine. Log in with the demo accounts above, then connect to the other peer from the online peer list. The tracker and peer listening ports must be reachable between the machines.

## Run a peer in terminal mode

Omit `--ui-port` to run the peer without the web UI:

```bash
python start_peer.py --peer-id peer-a --user-id alice --tracker http://127.0.0.1:2027 --listen-ip 127.0.0.1 --listen-port 9100 --advertised-ip 127.0.0.1
```

Enter the tracker password when prompted. The terminal peer displays received frames. To connect to an already running peer at startup, add `--connect peer-b`.

## Optional backend and reverse proxy

The default tracker example above does not require a reverse proxy. To start the proxy, run:

```bash
python start_proxy.py --server-ip 127.0.0.1 --server-port 8080
```

Before using the proxy, update `config/proxy.conf` with the host and backend addresses for your setup. The separate raw backend requires a non-loopback address and appropriate privileges. Its startup can change firewall rules to block kernel RST packets. The tracker can also use `--transport raw` on a suitable Linux environment with the required raw-socket privileges.

## Run the core tests

From the repository root, run:

```bash
python -c "import sys, types, unittest; p=types.ModuleType('tests'); p.__path__=['tests']; sys.modules['tests']=p; r=unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.discover('tests/core_suite')); sys.exit(not r.wasSuccessful())"
```

This command runs `tests/core_suite` and avoids conflicts with unrelated installed packages named `tests`. It does not run test files outside that directory.

## License

See [LICENSE](LICENSE) for the educational-use terms.
