"""R21: the dashboard shows what the nodes themselves report."""

from __future__ import annotations

import time

from tests.e2e.conftest import NAMES, Tabs


def test_the_dashboard_shows_a_crash_in_red_within_2_seconds(tabs: Tabs) -> None:
    page = tabs.open(f"{tabs.url('node-a')}/#dashboard")
    page.get_by_text("node-c leads in epoch 1. 3 of 3 members are healthy.").wait_for()
    assert page.locator(".card").count() == 3
    tabs.net.say("node-b", "hello")
    for name in NAMES:
        page.locator(f'.card[data-node="{name}"]').get_by_text("1 messages delivered").wait_for()

    killed = time.monotonic()
    tabs.net.kill("node-c")
    card = page.locator('.card.dead[data-node="node-c"]')
    card.get_by_text("Not answering").wait_for(timeout=2000)
    assert time.monotonic() - killed < 2
    red = page.evaluate("getComputedStyle(document.body).getPropertyValue('--bad').trim()")
    border = card.evaluate("card => getComputedStyle(card).borderTopColor")
    assert border == f"rgb({int(red[1:3], 16)}, {int(red[3:5], 16)}, {int(red[5:7], 16)})"

    page.get_by_text("node-b leads in epoch 2. 2 of 3 members are healthy.").wait_for()
    page.locator(".events").get_by_text("we are the leader, epoch 2").wait_for()
    tabs.net.start("node-c")
    page.get_by_text("node-c leads in epoch 3. 3 of 3 members are healthy.").wait_for()


def test_the_dashboard_survives_the_node_it_came_from(tabs: Tabs) -> None:
    page = tabs.open(f"{tabs.url('node-a')}/#dashboard")
    page.get_by_text("3 of 3 members are healthy.").wait_for()
    tabs.net.kill("node-a")
    page.locator('.card.dead[data-node="node-a"]').wait_for()
    page.get_by_text("node-c leads in epoch 1. 2 of 3 members are healthy.").wait_for()


def test_a_cut_off_leader_is_shown_as_having_no_majority(tabs: Tabs) -> None:
    page = tabs.open(f"{tabs.url('node-a')}/#dashboard")
    page.get_by_text("3 of 3 members are healthy.").wait_for()
    tabs.net.split(["node-c"], ["node-a", "node-b"])
    page.locator('[data-node="node-c"]').get_by_text("Leader, no majority").wait_for()
    page.get_by_text("node-b leads in epoch 2.").wait_for()
