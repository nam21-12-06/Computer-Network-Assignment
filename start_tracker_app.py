"""Start the tracker and channel-management REST application."""

import argparse
import asyncio

from apps.tracker_app import create_tracker_app


def main() -> None:
    parser = argparse.ArgumentParser(description="Start the P2P tracker application")
    parser.add_argument("--server-ip", default="0.0.0.0")
    parser.add_argument("--server-port", type=int, default=2027)
    parser.add_argument("--transport", choices=("tcp", "raw"), default="tcp")
    parser.add_argument(
        "--require-auth",
        action="store_true",
        help="Require authenticated session_id cookie on tracker and channel routes",
    )
    args = parser.parse_args()
    import apps.tracker_app as tracker_app_module

    tracker_app_module.REQUIRE_AUTH = bool(args.require_auth)
    if args.transport == "raw":
        create_tracker_app(args.server_ip, args.server_port)
        return
    from apps.tracker_modules.server import serve
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    task = asyncio.ensure_future(
        serve(tracker_app_module.app, tracker_app_module.tracker, args.server_ip, args.server_port)
    )
    try:
        loop.run_until_complete(task)
    except KeyboardInterrupt:
        task.cancel()
        loop.run_until_complete(asyncio.gather(task, return_exceptions=True))
    finally:
        loop.close()


if __name__ == "__main__":
    main()
