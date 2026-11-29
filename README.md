# StreapRous - Stream-based Webapp Routing for Course CO3093/CO3094

Webapp Routing Framework with streaming-based socket HTTP server for HCMC University of Technology Course CO3093/CO3094.

## Run http server backend - must be sudo Linux due to the socket raw capture
```bash
python start_backend 192.168.56.x 9000
```

## Run http server proxy - must be sudo Linux due to the socket raw 

```bash
python start_proxy 192.168.56.x 9000 
```

## Run http webapp StreapRous
```python
#    Entry point for launching the server. This block parses command-line
#    arguments to determine the server's IP address and port.
#    :arg --server-ip (str): IP address to bind the server (default: 127.0.0.1).
#    :arg --server-port (int): Port number to bind the server (default: 9000).
    parser = argparse.ArgumentParser(prog='Proxy', description='', epilog='Proxy daemon')
    parser.add_argument('--server-ip', default='0.0.0.0')
    parser.add_argument('--server-port', type=int, default=PROXY_PORT)

    args = parser.parse_args()
    ip = args.server_ip
    port = args.server_port

# From start_proxy.py
from daemon import create_proxy

routes = parse_virtual_hosts("config/proxy.conf")
create_proxy(ip, port, routes)

# From start_backend.py
from daemon import create_backend

create_backend(ip, port)

# From start_sampleapp.py
from daemon.streaprous import StreapRous

# Prepare and launch the RESTful application
app.prepare_address(ip, port)
app.run()
```
## Tracker and peers (Python 3.6+)

The tracker uses StreapRous routes with an asynchronous standard-library TCP
HTTP listener. Run it on the IP reachable by the peer machines:

```bash
python3 start_tracker_app.py --server-ip 0.0.0.0 --server-port 2027
python3 start_peer.py --peer-id peer-a --user-id user-a --tracker http://TRACKER_IP:2027 --listen-port 9100 --advertised-ip PEER_A_IP
python3 start_peer.py --peer-id peer-b --user-id user-b --tracker http://TRACKER_IP:2027 --listen-port 9101 --advertised-ip PEER_B_IP --connect peer-a
python3 -m unittest discover -s tests -v
```

Replace the uppercase addresses with real machine addresses. `advertised_ip`
is the reachable listening endpoint, including when requests pass through a
proxy; it is not proof of identity. Channel membership belongs to `user_id`,
so multiple peers of the same account share joined channels. Registration also
accepts `username` and `port` as aliases for `user_id` and `listen_port`.
Peer IDs still need to be bound to authenticated sessions by the application.

The listener handles fragmented Content-Length requests and cleans expired
peers in the background. P2P traffic uses direct asyncio TCP connections, as
in the application branch. `--transport raw` selects the original raw backend
for transport integration; it requires Linux privileges and is not covered by
the TCP end-to-end tests. The TCP test suite covers separate tracker/peer
processes, simultaneous connects, invalid handshakes, timeout and cleanup.
Tracker and channel state is in memory and resets on restart.

## License

See [LICENSE](LICENSE) — educational use only for CO3093/CO3094.
