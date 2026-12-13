"""Start one node. Example: python scripts/start_node.py config/node-a.toml"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from dchat.node.__main__ import main  # noqa: E402

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("usage: python scripts/start_node.py config/node-a.toml [--log-level DEBUG]")
        sys.exit(2)
    sys.exit(main(["--config", sys.argv[1], *sys.argv[2:]]))
