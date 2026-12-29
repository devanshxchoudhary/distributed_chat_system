"""Which web pages may talk to this node.

A page loaded from node-a must be able to reach node-b (that is what browser failover and
the dashboard need), but some other web site that happens to be open in the same browser
must not. The browser tells us in the ``Origin`` header where the page came from.

This is not a login: a program that is not a browser can send any header it likes.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from urllib.parse import urlsplit

if TYPE_CHECKING:
    from dchat.node.node_manager import NodeManager

THIS_COMPUTER = {"127.0.0.1", "localhost", "::1"}


def allowed(node: NodeManager, origin: str | None, host_header: str | None) -> bool:
    """True for a page from this node or from any node we know, and for non-browsers."""
    if origin is None:
        return True  # curl, our scripts, our tests
    try:
        page = urlsplit(origin)
        page_host, page_port = page.hostname, page.port or 80
    except ValueError:
        return False
    if page.scheme != "http" or page_host is None:
        return False
    if page.netloc == host_header:
        return True  # our own page
    for known in node.web_nodes():
        same_host = page_host == known["host"] or page_host in THIS_COMPUTER
        if same_host and page_port == known["api_port"]:
            return True
    return False
