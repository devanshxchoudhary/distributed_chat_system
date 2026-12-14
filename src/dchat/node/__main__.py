"""Run one node: ``python -m dchat.node --config config/node-a.toml``."""

from __future__ import annotations

import argparse
import asyncio
import sys

from dchat.monitoring.logger import configure_logging
from dchat.node.config import ConfigError, load_config, parse_config
from dchat.node.node_manager import NodeManager


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Start one distributed chat node.")
    parser.add_argument("--config", required=True, help="path to this node's TOML file")
    parser.add_argument("--log-level", default="INFO", help="DEBUG, INFO, WARNING or ERROR")
    parser.add_argument(
        "--no-broadcast",
        action="store_true",
        help="turn UDP discovery off (as on eduroam); the node then finds peers by seeds only",
    )
    parser.add_argument(
        "--seed",
        action="append",
        metavar="HOST:PORT",
        help="use this seed instead of the config's seeds (repeat for several)",
    )
    args = parser.parse_args(argv)
    try:
        config = load_config(args.config)
        changes: dict[str, object] = {}
        if args.no_broadcast:
            changes["udp_discovery"] = False
        if args.seed:
            changes["seeds"] = tuple(args.seed)
        if changes:
            config = parse_config({**config.model_dump(), **changes})
    except (OSError, ConfigError) as exc:
        print(f"cannot start: {exc}", file=sys.stderr)
        return 2
    configure_logging(config.node_id, config.log_dir, args.log_level)
    try:
        asyncio.run(NodeManager(config).run_forever())
    except KeyboardInterrupt:  # Windows: Ctrl+C arrives as an exception
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
