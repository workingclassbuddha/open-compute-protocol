#!/usr/bin/env python3
"""Start OCP with local defaults and open the unified app automatically."""

from __future__ import annotations

import argparse
import errno
import os
import sys
import time
import webbrowser
from pathlib import Path
from threading import Thread

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import ocp_startup
import server

DEFAULT_PORT = 8421


def slugify(value: str) -> str:
    return ocp_startup.slugify(value)


def default_node_id() -> str:
    return ocp_startup.default_node_id()


def display_host_for_browser(host: str) -> str:
    return ocp_startup.display_host_for_browser(host)


def is_wildcard_host(host: str) -> bool:
    return ocp_startup.is_wildcard_host(host)


def is_loopback_host(host: str) -> bool:
    return ocp_startup.is_loopback_host(host)


def discover_local_ipv4_addresses(*, bind_host: str = "") -> list[str]:
    return ocp_startup.discover_local_ipv4_addresses(bind_host=bind_host)


def share_urls_for_host(host: str, port: int) -> list[str]:
    return ocp_startup.share_urls_for_host(host, port, discover_ipv4=discover_local_ipv4_addresses)


def build_open_url(host: str, port: int, path: str = "/") -> str:
    return ocp_startup.build_open_url(host, port, path)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Start OCP and open the unified app automatically.")
    parser.add_argument("--host", default=os.environ.get("OCP_HOST", "127.0.0.1"))
    parser.add_argument(
        "--port", type=int, default=os.environ.get("OCP_PORT"),
        help="Fixed port. By default, use 8421 or a free local port if 8421 is busy.",
    )
    parser.add_argument("--db-path", default="")
    parser.add_argument("--workspace-root", default="")
    parser.add_argument("--identity-dir", default="")
    parser.add_argument("--node-id", default=os.environ.get("OCP_NODE_ID", default_node_id()))
    parser.add_argument("--display-name", default=os.environ.get("OCP_DISPLAY_NAME", "OCP Node"))
    parser.add_argument("--device-class", default=os.environ.get("OCP_DEVICE_CLASS", "full"))
    parser.add_argument("--form-factor", default=os.environ.get("OCP_FORM_FACTOR", "workstation"))
    parser.add_argument("--base-url", default=os.environ.get("OCP_BASE_URL", ""))
    parser.add_argument("--no-open-browser", action="store_true", help="Start OCP without opening the browser.")
    parser.add_argument("--open-path", default="/", help="Path to open after the server comes up.")
    parser.add_argument("--open-timeout", type=float, default=20.0, help="Seconds to wait before giving up on auto-open.")
    return parser


def _profile_from_args(args: argparse.Namespace, repo_root: Path) -> ocp_startup.StartupProfile:
    return ocp_startup.profile_from_values(
        repo_root,
        host=args.host,
        port=args.port,
        db_path=args.db_path,
        workspace_root=args.workspace_root,
        identity_dir=args.identity_dir,
        node_id=args.node_id,
        display_name=args.display_name,
        device_class=args.device_class,
        form_factor=args.form_factor,
        base_url=args.base_url,
        create_paths=True,
    )


def server_command(args: argparse.Namespace, repo_root: Path) -> list[str]:
    return ocp_startup.server_command(_profile_from_args(args, repo_root), repo_root)


def _bind_listener(args: argparse.Namespace):
    # Bind once and pass this exact socket to OCP. A check-then-launch gap
    # could otherwise send the browser (and an operator token) to another app.
    adaptive = args.port is None and args.host == "127.0.0.1" and not args.base_url
    if args.port is None:
        args.port = DEFAULT_PORT
    try:
        return server.build_http_server(None, host=args.host, port=args.port)
    except OSError as exc:
        if not adaptive or exc.errno != errno.EADDRINUSE:
            raise
    listener = server.build_http_server(None, host=args.host, port=0)
    args.port = listener.server_port
    print(f"Port {DEFAULT_PORT} is busy. Using local port {args.port} for this session.")
    return listener


def _announce(args: argparse.Namespace, profile: ocp_startup.StartupProfile) -> str:
    operator_token = (os.environ.get("OCP_OPERATOR_TOKEN") or os.environ.get("OCP_CONTROL_TOKEN") or "").strip()
    open_url = build_open_url(args.host, args.port, args.open_path)
    if operator_token and args.open_path.strip("/") in {"", "app"}:
        open_url = ocp_startup.operator_app_url(build_open_url(args.host, args.port, "/"), operator_token)

    print("Starting The Open Compute Protocol")
    print()
    print(f"  repo:         {REPO_ROOT}")
    print(f"  host:         {args.host}")
    print(f"  port:         {args.port}")
    print(f"  node id:      {args.node_id}")
    print(f"  display name: {args.display_name}")
    print(f"  db:           {profile.db_path}")
    print(f"  identity:     {profile.identity_dir}")
    print(f"  workspace:    {profile.workspace_root}")
    print()
    print("OCP app:")
    print(f"  {open_url}")
    print()
    print("Easy setup module:")
    print(f"  {ocp_startup.operator_app_url(build_open_url(args.host, args.port, '/'), operator_token, path='/easy') if operator_token else build_open_url(args.host, args.port, '/easy')}")
    print()
    print("Advanced control module:")
    print(f"  {ocp_startup.operator_app_url(build_open_url(args.host, args.port, '/'), operator_token, path='/control') if operator_token else build_open_url(args.host, args.port, '/control')}")
    share_urls = share_urls_for_host(args.host, args.port)
    if share_urls:
        print()
        print("LAN share URLs:")
        for url in share_urls:
            print(f"  {ocp_startup.operator_app_url(url, operator_token) if operator_token else url}")
    elif discover_local_ipv4_addresses(bind_host=args.host) and is_loopback_host(args.host):
        print()
        print("Detected local network IPs, but this node is local-only right now:")
        for address in discover_local_ipv4_addresses(bind_host=args.host):
            print(f"  {address}")
        print("To share OCP with your phone or another laptop:")
        print(f"  OCP_HOST=0.0.0.0 python3 {Path(__file__).name}")

    if ocp_startup.auto_worker_enabled(args.device_class, args.form_factor):
        worker_id = os.environ.get("OCP_AUTO_WORKER_ID") or ocp_startup.default_worker_id(args.node_id)
        print()
        print("Execution readiness:")
        print(f"  default worker: {worker_id}")
    sys.stdout.flush()
    return open_url


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    args.host = args.host or "127.0.0.1"  # Never treat a blank setting as a wildcard.
    if args.port is not None and not 1 <= args.port <= 65535:
        parser.error("--port or OCP_PORT must be between 1 and 65535")
    try:
        listener = _bind_listener(args)
    except OSError as exc:
        print(f"Cannot listen on {args.host}:{args.port}: {exc}. Choose a different --port or OCP_PORT.",
              file=sys.stderr)
        return 2

    with listener:
        profile = _profile_from_args(args, REPO_ROOT)
        deadline = time.monotonic() + max(args.open_timeout, 1.0)

        def ready() -> None:
            open_url = _announce(args, profile)
            if not args.no_open_browser and time.monotonic() < deadline:
                # A browser command may itself wait for the first HTTP response.
                Thread(target=webbrowser.open, args=(open_url,), daemon=True).start()

        return server.main(
            ocp_startup.server_command(profile, REPO_ROOT)[2:],
            listener=listener,
            on_ready=ready,
            register_by_default=ocp_startup.auto_worker_enabled(args.device_class, args.form_factor),
        )


if __name__ == "__main__":
    raise SystemExit(main())
