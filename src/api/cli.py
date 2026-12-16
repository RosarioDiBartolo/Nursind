"""Nursind backend entry point; no operational pipeline steps run at startup."""
import argparse
import logging
import os
from pathlib import Path

import uvicorn
from dotenv import load_dotenv

from api.security import SecuritySettings
from api.server import create_app
from core.drive.logging_utils import setup_logging

logger = logging.getLogger(__name__)


def main(argv=None):
    load_dotenv(Path.cwd() / ".env", override=False)
    parser = argparse.ArgumentParser(prog="nursind")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="Start the Nursind review API")
    serve.add_argument("--mode", choices=("local", "access", "proxy", "demo"),
                       help="Override authentication mode from the environment")
    serve.add_argument("--runs", default=os.getenv("NURSIND_RUNS", "runs"))
    serve.add_argument("--state-dir", default=os.getenv("NURSIND_STATE_DIR", ".nursind-server"))
    serve.add_argument("--host", default=os.getenv("NURSIND_HOST", "127.0.0.1"))
    serve.add_argument("--port", type=int, default=int(os.getenv("NURSIND_PORT", "8765")))
    serve.add_argument("--verbose", action="store_true")
    from core.workspace.cli import configure as configure_workspace, run as run_workspace
    configure_workspace(commands.add_parser('workspace',help='Manage Workspace lots and projections'))
    from core.workspace.delivery_cli import configure as configure_delivery, run as run_delivery
    configure_delivery(commands.add_parser('delivery',help='Generate and publish Workspace deliveries'))
    args = parser.parse_args(argv)
    if args.command=='workspace':
        try:
            return run_workspace(args)
        except (ValueError,OSError,KeyError) as exc:
            parser.exit(1,f'Workspace: {exc}\n')
    if args.command=='delivery':
        try:
            return run_delivery(args)
        except (ValueError,OSError,KeyError,RuntimeError) as exc:
            parser.exit(1,f'Delivery: {exc}\n')
    setup_logging(args.verbose)
    try:
        security = SecuritySettings.from_env(args.mode)
        security.validate_bind(args.host)
        root = None if security.demo else Path(args.runs).resolve(strict=True)
        if root is not None and not root.is_dir():
            raise ValueError("Runs root must be a directory")
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    app = create_app(root, args.state_dir, security)
    logger.info("server_started | host=%s | port=%d | auth=%s", args.host, args.port,
                "demo" if security.demo else "proxy" if security.proxy_token else
                "access" if security.remote else "local")
    # Access logs contain query parameters with document identities; never enable.
    uvicorn.run(app, host=args.host, port=args.port, access_log=False,
                proxy_headers=False, workers=1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
