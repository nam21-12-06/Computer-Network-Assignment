"""Start the tracker and channel-management REST application over raw sockets."""

import argparse

from apps.tracker_app import create_tracker_app


def main() -> None:
    """Parse CLI arguments and launch the tracker service using raw sockets."""
    parser = argparse.ArgumentParser(description="Start the P2P tracker application")
    parser.add_argument("--server-ip", default="0.0.0.0")
    parser.add_argument("--server-port", type=int, default=2027)
    parser.add_argument(
        "--interface",
        default=None,
        help="Optional network interface name for the raw-socket backend",
    )
    parser.add_argument(
        "--require-auth",
        action="store_true",
        help="Require authentication (enabled by default)",
    )
    args = parser.parse_args()
    import apps.tracker_app as tracker_app_module

    tracker_app_module.REQUIRE_AUTH = True
    is_localhost = (
        args.server_ip in ("127.0.0.1", "::1", "localhost")
        or args.server_ip.startswith("127.")
    )
    if not is_localhost:
        from start_backend import setup_rst_block

        setup_rst_block(args.server_ip, args.server_port)
    create_tracker_app(args.server_ip, args.server_port, interface=args.interface)


if __name__ == "__main__":
    main()
