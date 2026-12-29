"""A real Chromium against three real node processes (requirements R19 to R21).

These tests are skipped when Playwright or its browser is not installed. CI sets
``E2E_REQUIRED=1``, so there a missing browser is a failure and not a silent skip.
``CHROMIUM_PATH`` names a browser that is installed somewhere else.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))

from local_cluster import LocalCluster  # noqa: E402

if TYPE_CHECKING:
    from playwright.sync_api import Browser, Page

NAMES = ["node-a", "node-b", "node-c"]


# One browser per file, not one per test run: while Playwright is open, its event loop
# runs in this thread, and the async tests in the other folders could not start theirs.
@pytest.fixture(scope="module")
def chromium() -> Iterator[Browser]:
    try:
        from playwright.sync_api import Error, sync_playwright
    except ImportError:
        _no_browser("Playwright is not installed: python -m pip install -e '.[dev,e2e]'")
    with sync_playwright() as playwright:
        try:
            path = os.environ.get("CHROMIUM_PATH")
            browser = playwright.chromium.launch(executable_path=path)
        except Error as exc:
            _no_browser(f"no Chromium: python -m playwright install chromium ({exc})")
        yield browser
        browser.close()


def _no_browser(why: str) -> Any:
    if os.environ.get("E2E_REQUIRED"):
        pytest.fail(why)
    pytest.skip(why)


@pytest.fixture
def net(tmp_path: Path) -> Iterator[LocalCluster]:
    """Three running nodes, node-c leads."""
    net = LocalCluster(tmp_path, NAMES)
    net.start_all()
    try:
        net.wait(lambda: net.leader() == "node-c", "node-c to lead")
        yield net
    finally:
        net.stop_all()


class Tabs:
    """Browser tabs. Every tab has its own storage, like a different person's computer."""

    def __init__(self, chromium: Browser, net: LocalCluster) -> None:
        self.chromium = chromium
        self.net = net
        self.errors: list[str] = []

    def url(self, node: str) -> str:
        return f"http://127.0.0.1:{self.net.api[node]}"

    def open(self, url: str) -> Page:
        page = self.chromium.new_context().new_page()
        page.on("pageerror", lambda error: self.errors.append(str(error)))
        page.goto(url)
        return page

    def chat(self, username: str, node: str) -> Page:
        page = self.open(self.url(node))
        page.get_by_label("Your name").fill(username)
        page.get_by_role("button", name="Join the chat").click()
        page.get_by_text(f"Connected to {node}.").wait_for()
        return page


@pytest.fixture
def tabs(chromium: Browser, net: LocalCluster) -> Iterator[Tabs]:
    tabs = Tabs(chromium, net)
    yield tabs
    for context in chromium.contexts:
        context.close()
    assert tabs.errors == []  # no JavaScript error in any tab


def say(page: Page, text: str) -> None:
    page.get_by_label("Message", exact=True).fill(text)
    page.keyboard.press("Enter")


def history(page: Page) -> list[tuple[int, str]]:
    """The delivered messages on the screen: (number, text), from top to bottom."""
    rows = page.locator("li.message[data-seq]").evaluate_all(
        "rows => rows.map(r => [Number(r.dataset.seq), r.querySelector('.text').textContent])"
    )
    return [(seq, text) for seq, text in rows]


def wait_for_messages(page: Page, count: int) -> list[tuple[int, str]]:
    page.wait_for_function(
        "n => document.querySelectorAll('li.message[data-seq]').length >= n", arg=count
    )
    return history(page)
