"""Start several nodes on this machine, each in its own process. Ctrl+C stops them all.

Example: python scripts/start_cluster.py node-a node-b node-c
"""

from __future__ import annotations

import subprocess
import sys
import time
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def main(names: list[str]) -> int:
    names = names or ["node-a", "node-b", "node-c"]
    procs: list[subprocess.Popen[bytes]] = []
    for name in names:
        config = ROOT / "config" / f"{name}.toml"
        if not config.exists():
            print(f"no config file {config}")
            return 2
        cmd = [sys.executable, str(ROOT / "scripts" / "start_node.py"), str(config)]
        procs.append(subprocess.Popen(cmd, cwd=ROOT))
        port = tomllib.loads(config.read_text(encoding="utf-8")).get("api_port", 0)
        page = f", chat page http://127.0.0.1:{port}" if port else ""
        print(f"started {name} (pid {procs[-1].pid}){page}", flush=True)
    try:
        while all(p.poll() is None for p in procs):
            time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
