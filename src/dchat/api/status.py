"""``GET /status`` and ``GET /events``: everything the dashboard shows (R21).

The dashboard asks every node by itself, about twice a second. So each card shows what
that node says about itself, and a node that does not answer is really not answering.
"""

from __future__ import annotations

from dataclasses import asdict
from typing import TYPE_CHECKING, Annotated, Any

from fastapi import APIRouter, Header, Response

from dchat.api.origins import allowed

if TYPE_CHECKING:
    from dchat.node.node_manager import NodeManager


def make_router(node: NodeManager) -> APIRouter:
    router = APIRouter()

    def let_our_pages_read(
        response: Response,
        origin: Annotated[str | None, Header()] = None,
        host: Annotated[str | None, Header()] = None,
    ) -> None:
        """Without this header the browser hides our answer from pages of other nodes."""
        response.headers["Vary"] = "Origin"
        response.headers["Cache-Control"] = "no-store"
        if origin is not None and allowed(node, origin, host):
            response.headers["Access-Control-Allow-Origin"] = origin

    @router.get("/status")
    async def status(
        response: Response,
        origin: Annotated[str | None, Header()] = None,
        host: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        let_our_pages_read(response, origin, host)
        return node.dashboard_status()

    @router.get("/events")
    async def events(
        response: Response,
        after: int = 0,
        origin: Annotated[str | None, Header()] = None,
        host: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        """Events after a number. ``run`` changes when the node restarts: then ask from 0."""
        let_our_pages_read(response, origin, host)
        return {"run": node.events.run, "events": [asdict(e) for e in node.events.after(after)]}

    return router
