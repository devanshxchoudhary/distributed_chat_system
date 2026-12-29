"""The guided demos of ``scripts/demo.py``, clicked through from the first step to the last.

A step only gets its tick when the nodes report the expected state, so this also checks
the crash, the catch-up and the network split once more, seen from outside.
"""

from __future__ import annotations

import subprocess
import sys
import urllib.request
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from tests.support.helpers import free_port

if TYPE_CHECKING:
    from playwright.sync_api import Browser

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def lab() -> Iterator[str]:
    from failover_trial import wait_for

    url = f"http://127.0.0.1:{free_port()}"
    command = [sys.executable, "scripts/demo.py", "--no-browser", "--port", url.rpartition(":")[2]]
    process = subprocess.Popen(command, cwd=ROOT)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def answers() -> bool:
        try:
            return bool(opener.open(url, timeout=1).status == 200)
        except OSError:
            return False

    try:
        wait_for(answers, 15, "the demo page")
        yield url
    finally:
        process.terminate()
        process.wait(15)


def test_every_guided_demo_reaches_its_end(chromium: Browser, lab: str) -> None:
    page = chromium.new_context().new_page()
    errors: list[str] = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.goto(lab)
    for name in ("Leader crash", "Browser moves", "Missed messages", "Network split"):
        page.get_by_role("button", name=name, exact=True).first.click()
        while page.locator(".result").count() == 0:
            page.wait_for_function(
                "document.querySelector('.result')"
                " || [...document.querySelectorAll('.go')].some(b => !b.disabled)"
            )
            button = page.locator(".go:enabled")
            if button.count():
                button.click()
        assert "in the same order" in page.locator(".result").inner_text()
    assert errors == []
    page.context.close()
