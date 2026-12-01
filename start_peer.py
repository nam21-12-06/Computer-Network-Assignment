"""Chay thu peer P2P tren Linux; thoat bang Ctrl+C.

Chuoi --connect co the lap lai, vi du: --connect peer-b --connect peer-c.
Module apps.peer cung cap API de UI va messaging cua nhom goi truc tiep.
"""

import argparse
import asyncio
import logging

from apps.peer import PeerNode, TrackerClient


async def run_hybrid_ui(args):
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
                print(f"Da ket noi {peer_id}", flush=True)
        elif args.auto_start:
            await app.start()
            for peer_id in args.connect:
                await app.connect_peer(peer_id)
                print(f"Da ket noi {peer_id}", flush=True)
        print(
            f"Peer UI {args.peer_id} dang chay tai http://{args.ui_host}:{ui_server.port}/chat "
            f"(P2P port={app.listen_port}, tracker={args.tracker})",
            flush=True,
        )
        await asyncio.Future()
    finally:
        await ui_server.close()
        await app.stop()


async def run(args):
    if args.ui_port is not None:
        await run_hybrid_ui(args)
        return
    node = PeerNode(args.peer_id, args.user_id, TrackerClient(args.tracker),
                    args.listen_ip, args.listen_port, advertised_ip=args.advertised_ip)
    await node.start()
    print(f"Peer {node.peer_id} dang lang nghe cong {node.listen_port}", flush=True)
    try:
        for peer_id in args.connect:
            await node.connect_peer(peer_id)
            print(f"Da ket noi {peer_id}", flush=True)
        while True:
            peer_id, frame = await node.incoming.get()
            print(f"Nhan tu {peer_id}: {frame}", flush=True)
    finally:
        await node.close()


def main():
    parser = argparse.ArgumentParser(description="Peer discovery va P2P connection")
    parser.add_argument("--peer-id", required=True)
    parser.add_argument("--user-id", required=True)
    parser.add_argument("--tracker", required=True, help="Vi du http://192.168.56.10:2027")
    parser.add_argument("--listen-ip", default="0.0.0.0")
    parser.add_argument("--listen-port", type=int, required=True)
    parser.add_argument("--advertised-ip", help="IP lang nghe co the truy cap tu peer khac")
    parser.add_argument("--connect", action="append", default=[])
    parser.add_argument("--ui-port", type=int, default=None, help="Mo Web UI cuc bo cho peer (vd 8101)")
    parser.add_argument("--ui-host", default="0.0.0.0", help="IP bind cho Web UI cuc bo")
    parser.add_argument("--db-path", default=":memory:", help="File SQLite luu tin nhan (mac dinh :memory:)")
    parser.add_argument("--password", default=None, help="Tu dong dang nhap Tracker khi khoi dong UI")
    parser.add_argument("--auth-mode", choices=("json", "basic"), default="json")
    parser.add_argument("--auto-start", action="store_true", help="Khoi dong PeerNode ngay khong can login")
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
