"""The live demo in a browser: three real nodes that you can kill, restart and cut off.

    python scripts/demo.py            # then open http://127.0.0.1:8000

This program does three things and no distributed work at all:

* it starts node-a, node-b and node-c as separate OS processes;
* it serves the crash lab, a React page (already built, in ``web/dist``);
* it passes the page's buttons on: kill -9, start, cut the network, send a message.

Everything the page shows comes from the nodes themselves: ``GET /status`` and
``GET /api/messages`` of each node, and the nodes' own log files. A new folder is
used every time (``data/demo/...``), so every demo starts with an empty history.

The chat page and the dashboard are not served here: every node serves them itself.
"Open chat" on a node's card goes to that node.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import threading
import time
import webbrowser
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Any, Literal

import uvicorn
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from local_cluster import ROOT, LocalCluster
from pydantic import BaseModel, Field

NAMES = ["node-a", "node-b", "node-c"]
DIST = ROOT / "web" / "dist"
HISTORY = 60  # how many of the last messages the page gets

# The log events the page shows; the full log is in the log files.
SHOWN_EVENTS = {
    "node_started",
    "election_started",
    "answer_received",
    "election_won",
    "leader_changed",
    "takeover_pending",
    "synced",
    "state_query",
    "state_report",
    "recovered",
    "sync_request",
    "sync_response",
    "no_majority",
    "majority_back",
    "simulated_split",
    "replaced",
    "conflict",
    "retransmit",
    "leader_health",
    "old_epoch_ignored",
}


class LogReader:
    """Follows the nodes' JSON log files and keeps the interesting lines in time order."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.lines: list[dict[str, Any]] = []
        self._offsets: dict[str, int] = {}

    def add(self, node: str, event: str, text: str) -> None:
        """A line from the demo itself, for example "kill -9"."""
        self._keep({"ts": time.time(), "node": node, "event": event, "msg": text})

    def _keep(self, line: dict[str, Any]) -> None:
        self.lines.append({**line, "id": len(self.lines) + 1})

    def poll(self) -> None:
        new = []
        for name in NAMES:
            path = self.folder / f"{name}.jsonl"
            if not path.exists():
                continue
            with open(path, "rb") as fh:
                fh.seek(self._offsets.get(name, 0))
                data = fh.read()
            data = data[: data.rfind(b"\n") + 1]  # a half-written last line waits
            self._offsets[name] = self._offsets.get(name, 0) + len(data)
            new += [json.loads(line) for line in data.splitlines()]
        for record in sorted(new, key=lambda r: r["ts"]):
            if record["event"] in SHOWN_EVENTS:
                self._keep({k: record[k] for k in ("ts", "node", "event", "msg", "role", "epoch")})


class Say(BaseModel):
    username: str = Field(min_length=1, max_length=40)
    content: str = Field(min_length=1, max_length=500)


def from_our_page(x_demo: Annotated[str | None, Header()] = None) -> None:
    """Other web sites open in the same browser must not be able to press our buttons."""
    if x_demo is None:
        raise HTTPException(403, "missing X-Demo header")


def make_app(net: LocalCluster) -> FastAPI:
    log = LogReader(net.workdir / "logs")
    lock = threading.Lock()  # one button at a time

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        net.start_all()
        yield
        net.stop_all()

    app = FastAPI(title="dchat demo", lifespan=lifespan, docs_url=None, redoc_url=None)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost"])
    button = [Depends(from_our_page)]

    def known(name: str) -> str:
        if name not in NAMES:
            raise HTTPException(404, f"no node {name}")
        return name

    def look_at(name: str) -> dict[str, Any]:
        status = net.status(name)
        after = max(0, status.get("delivered_seq", 0) - HISTORY)
        messages = net.call(name, f"/api/messages?after={after}") if status else None
        return {
            "running": net.running(name),
            "url": f"http://127.0.0.1:{net.api[name]}",  # the node's own chat page
            "status": status or None,
            "messages": messages or [],
        }

    @app.get("/demo/state")
    async def state(after: int = 0) -> dict[str, Any]:
        looks = await asyncio.gather(*(asyncio.to_thread(look_at, n) for n in NAMES))
        log.poll()
        return {
            "nodes": dict(zip(NAMES, looks, strict=True)),
            "sides": net.sides,
            "log": log.lines[after:][-300:],
        }

    @app.post("/demo/nodes/{name}/say", dependencies=button)
    def say(name: str, body: Say) -> None:
        if not net.say(known(name), body.content, body.username):
            raise HTTPException(503, f"{name} is not running")

    @app.post("/demo/nodes/{name}/{action}", dependencies=button)
    def node_button(name: str, action: Literal["kill", "start"]) -> None:
        with lock:
            if action == "kill" and net.running(known(name)):
                net.kill(name)
                log.add(name, "killed", "process killed with kill -9")
            elif action == "start" and not net.running(known(name)):
                net.start(name)
                for _ in range(100):  # a running split also holds for a node that comes back
                    if not net.sides or net.status(name):
                        break
                    time.sleep(0.05)
                net.apply_split(name)

    @app.post("/demo/split/{alone}", dependencies=button)
    def split(alone: str) -> None:
        with lock:
            net.split([known(alone)], [n for n in NAMES if n != alone])

    @app.post("/demo/heal", dependencies=button)
    def heal() -> None:
        with lock:
            net.split()

    @app.get("/")
    async def lab() -> FileResponse:
        return FileResponse(DIST / "lab.html")

    app.mount("/", StaticFiles(directory=DIST, html=True))
    return app


def main() -> int:
    parser = argparse.ArgumentParser(description="Live demo of the three nodes in a browser.")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--no-browser", action="store_true", help="do not open a browser window")
    args = parser.parse_args()
    if not (DIST / "index.html").exists():
        print("web/dist is missing; build it with: cd web && npm ci && npm run build")
        return 2
    net = LocalCluster(ROOT / "data" / "demo" / time.strftime("%Y%m%d-%H%M%S"), NAMES)
    url = f"http://127.0.0.1:{args.port}"
    print(f"Demo: {url}   (Ctrl+C stops it and all three nodes)")
    print(f"Logs and databases: {net.workdir}")
    if not args.no_browser:
        threading.Timer(1.5, webbrowser.open, [url]).start()
    uvicorn.run(make_app(net), host="127.0.0.1", port=args.port, log_level="warning")
    return 0


if __name__ == "__main__":
    sys.exit(main())
