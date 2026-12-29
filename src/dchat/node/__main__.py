"""Run one node: ``python -m dchat.node --config config/node-a.toml``.

With ``--chat alice`` every line typed in the terminal is sent as a chat message
from user "alice". ``python scripts/demo.py`` shows the same in a browser.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import threading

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
    parser.add_argument(
        "--chat",
        metavar="USERNAME",
        help="send every line typed in this terminal as a chat message from USERNAME",
    )
    parser.add_argument(
        "--allow-fault-commands",
        action="store_true",
        help="demo and tests only: let POST /api/cut simulate a network split on this node",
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
        node = NodeManager(config, allow_fault_commands=args.allow_fault_commands)
        asyncio.run(_run(node, args.chat))
    except OSError as exc:  # for example a port that is already in use
        print(f"cannot start {config.node_id}: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:  # Windows: Ctrl+C arrives as an exception
        pass
    return 0


async def _run(node: NodeManager, chat_user: str | None) -> None:
    if chat_user:
        loop = asyncio.get_running_loop()

        def read_lines() -> None:
            # A plain thread, because reading the terminal would block the event loop.
            # Each line goes onto the node's event queue like any other event.
            for line in sys.stdin:
                if line.strip():
                    loop.call_soon_threadsafe(node.submit, chat_user, line.strip())

        threading.Thread(target=read_lines, name="chat-input", daemon=True).start()
    await node.run_forever()


if __name__ == "__main__":
    sys.exit(main())
