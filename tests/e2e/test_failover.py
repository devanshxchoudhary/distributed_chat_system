"""R20: the node of a browser dies. The page moves to another node and loses nothing."""

from __future__ import annotations

import os
import signal

import pytest

from tests.e2e.conftest import NAMES, Tabs, say, wait_for_messages


@pytest.mark.parametrize("victim", ["node-a", "node-c"], ids=["backup", "leader"])
def test_killing_the_node_of_a_browser_loses_and_repeats_nothing(tabs: Tabs, victim: str) -> None:
    alice, bob = tabs.chat("alice", victim), tabs.chat("bob", "node-b")
    for i in range(20):
        say(alice, f"alice {i}")
        say(bob, f"bob {i}")
        if i == 9:
            tabs.net.kill(victim)  # kill -9 in the middle of the conversation
    alice.get_by_text(f"{victim} stopped answering. You were moved to").wait_for()
    seen = wait_for_messages(alice, 40)
    assert wait_for_messages(bob, 40) == seen
    assert [seq for seq, _ in seen] == list(range(1, 41))  # no gap, nothing twice
    assert sorted(t for _, t in seen) == sorted(
        f"{w} {i}" for w in ("alice", "bob") for i in range(20)
    )

    tabs.net.start(victim)  # it comes back: still one history, and nobody has to do anything
    tabs.net.wait(lambda: tabs.net.leader() == "node-c", "the group to be complete")
    say(alice, "after")
    assert wait_for_messages(alice, 41)[-1] == (41, "after")
    tabs.net.wait(
        lambda: all(tabs.net.history(n) == [*seen, (41, "after")] for n in NAMES), "equal histories"
    )


@pytest.mark.skipif(not hasattr(signal, "SIGSTOP"), reason="Windows cannot freeze a process")
def test_a_frozen_node_is_left_too(tabs: Tabs) -> None:
    """Nothing closes the connection here. Only the silence tells the page."""
    alice = tabs.chat("alice", "node-a")
    process = tabs.net.procs["node-a"].pid
    os.kill(process, signal.SIGSTOP)
    try:
        say(alice, "hello?")
        alice.get_by_text("node-a stopped answering. You were moved to").wait_for()
        assert wait_for_messages(alice, 1) == [(1, "hello?")]
    finally:
        os.kill(process, signal.SIGCONT)


def test_the_page_finds_a_node_after_all_of_them_were_down(tabs: Tabs) -> None:
    alice = tabs.chat("alice", "node-b")
    say(alice, "before")
    seen = wait_for_messages(alice, 1)
    for name in NAMES:
        tabs.net.kill(name)
    alice.get_by_text("node-b does not answer.").wait_for()
    say(alice, "written while nobody was there")
    tabs.net.start("node-c")
    tabs.net.start("node-a")
    assert wait_for_messages(alice, 2) == [*seen, (2, "written while nobody was there")]


def test_a_user_can_choose_another_node(tabs: Tabs) -> None:
    alice = tabs.chat("alice", "node-a")
    say(alice, "one")
    wait_for_messages(alice, 1)
    alice.locator(".servers").get_by_role("button", name="node-c").click()
    alice.get_by_text("You moved from node-a to node-c.").wait_for()
    say(alice, "two")
    assert wait_for_messages(alice, 2) == [(1, "one"), (2, "two")]
