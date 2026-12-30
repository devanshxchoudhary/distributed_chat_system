"""R19: people chat in the browser, and everybody sees the same order."""

from __future__ import annotations

from tests.e2e.conftest import Tabs, history, say, wait_for_messages


def test_two_browsers_see_the_same_messages_in_the_same_order(tabs: Tabs) -> None:
    alice, bob = tabs.chat("alice", "node-a"), tabs.chat("bob", "node-b")
    for i in range(10):
        say(alice, f"a{i}")
        say(bob, f"b{i}")
    seen = wait_for_messages(alice, 20)
    assert wait_for_messages(bob, 20) == seen
    assert [seq for seq, _ in seen] == list(range(1, 21))
    assert {text for _, text in seen} == {f"{who}{i}" for who in "ab" for i in range(10)}
    alice.locator(".people").get_by_text("bob").wait_for()  # who is online, on every node

    alice.reload()  # same name, and the history comes back
    assert wait_for_messages(alice, 20) == seen


def test_text_is_shown_as_text(tabs: Tabs) -> None:
    alice = tabs.chat("<i>alice</i>", "node-a")
    text = "<img src=x onerror=alert(1)> & two\nlines, ümläut 🙂"
    alice.get_by_label("Message", exact=True).fill(text)
    alice.get_by_role("button", name="Send").click()
    assert wait_for_messages(alice, 1) == [(1, text)]
    assert alice.locator(".messages img").count() == 0


def test_without_a_majority_the_page_says_so_and_keeps_the_message(tabs: Tabs) -> None:
    carol = tabs.chat("carol", "node-c")
    tabs.net.kill("node-a")
    tabs.net.kill("node-b")
    carol.get_by_text("Most servers are not reachable from here.").wait_for()
    say(carol, "is anybody there?")
    carol.get_by_text("Waiting until most servers are reachable").wait_for()
    assert history(carol) == []
    carol.reload()  # what was written is kept
    carol.get_by_text("is anybody there?").wait_for()
    assert history(carol) == []
    tabs.net.start("node-a")
    assert wait_for_messages(carol, 1) == [(1, "is anybody there?")]
