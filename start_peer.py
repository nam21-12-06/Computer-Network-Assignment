"""Launch a P2P peer node (with optional local Web UI); press Ctrl+C to exit.

The --connect flag can be repeated, e.g. --connect peer-b --connect peer-c.
The apps.peer module also provides a direct Python API for UI and messaging modules.
"""

import argparse
import asyncio
import logging

from apps.peer import PeerNode, TrackerClient


async def run_hybrid_ui(args):
    """Run the peer node alongside its local HTTP Web UI server."""
    from apps.peer_modules.messaging_bridge import HybridPeerApp
    from apps.peer_modules.web_ui import PeerWebUIServer

    app = HybridPeerApp(
        peer_id=args.peer_id,
        user_id=args.user_id,
        tracker_url=args.tracker,
        listen_ip=args.listen_ip,
        listen_port=args.listen_port,
        advertised_ip=args.advertised_ip,
        db_path=args.db_path,
    )
    ui_server = PeerWebUIServer(app, host=args.ui_host, port=args.ui_port)
    await ui_server.start()
    try:
        if args.password:
            await app.login(args.user_id, args.password, mode=args.auth_mode)
            for peer_id in args.connect:
                await app.connect_peer(peer_id)
                print(f"Connected to {peer_id}", flush=True)
        elif args.auto_start:
            await app.start()
            for peer_id in args.connect:
                await app.connect_peer(peer_id)
                print(f"Connected to {peer_id}", flush=True)
        print(
            f"Peer UI {args.peer_id} running at http://{args.ui_host}:{ui_server.port}/chat "
            f"(P2P port={app.listen_port}, tracker={args.tracker})",
            flush=True,
        )
        await asyncio.Future()
    finally:
        await ui_server.close()
        await app.stop()


async def run(args):
    """Run the peer node in either Web UI or headless CLI mode."""
    if args.ui_port is not None:
        await run_hybrid_ui(args)
        return
    node = PeerNode(args.peer_id, args.user_id, TrackerClient(args.tracker),
                    args.listen_ip, args.listen_port, advertised_ip=args.advertised_ip)
    await node.start()
    print(f"Peer {node.peer_id} listening on port {node.listen_port}", flush=True)
    try:
        for peer_id in args.connect:
            await node.connect_peer(peer_id)
            print(f"Connected to {peer_id}", flush=True)
        while True:
            peer_id, frame = await node.incoming.get()
            print(f"Received from {peer_id}: {frame}", flush=True)
    finally:
        await node.close()


def main():
    """Parse command-line options and launch the peer event loop."""
    parser = argparse.ArgumentParser(description="Peer discovery and direct P2P connection")
    parser.add_argument("--peer-id", required=True)
    parser.add_argument("--user-id", required=True)
    parser.add_argument(
        "--tracker", required=True, help="Tracker URL, e.g. http://192.168.56.10:2027"
    )
    parser.add_argument("--listen-ip", default="0.0.0.0")
    parser.add_argument("--listen-port", type=int, required=True)
    parser.add_argument("--advertised-ip", help="Reachable IP address advertised to other peers")
    parser.add_argument("--connect", action="append", default=[])
    parser.add_argument(
        "--ui-port",
        type=int,
        default=None,
        help="Launch local Web UI for this peer (e.g. 8101)",
    )
    parser.add_argument("--ui-host", default="0.0.0.0", help="Host IP to bind the local Web UI")
    parser.add_argument(
        "--db-path",
        default=":memory:",
        help="SQLite file path for message storage (default: :memory:)",
    )
    parser.add_argument(
        "--password", default=None, help="Auto-login to Tracker when starting the UI"
    )
    parser.add_argument("--auth-mode", choices=("json", "basic"), default="json")
    parser.add_argument(
        "--auto-start", action="store_true", help="Start PeerNode immediately without login"
    )
    logging.basicConfig(level=logging.INFO)
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(run(parser.parse_args()))
    except KeyboardInterrupt:
        pass
    finally:
        loop.close()


if __name__ == "__main__":
    main()
