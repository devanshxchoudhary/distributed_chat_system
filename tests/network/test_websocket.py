"""The chat WebSocket and the dashboard endpoints, with real nodes and real sockets (R19 to R21).

The same things in a real browser: ``tests/e2e``.
"""

from __future__ import annotations

import asyncio
import json
import urllib.request
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import websockets

from dchat.node.node_manager import NodeManager
from tests.support.browser import FakeBrowser
from tests.support.cluster import NAMES
from tests.support.helpers import free_port, node_config, wait_until


class Web:
    """Three nodes with web servers, and the browsers a test connects to them."""

    def __init__(self, tmp_path: Path, cluster: str) -> None:
        self.tmp_path = tmp_path
        self.cluster = cluster
        self.nodes: dict[str, NodeManager] = {}
        self.port = {n: free_port() for n in NAMES[:3]}
        self.tcp = {n: free_port() for n in NAMES[:3]}
        self.browsers: list[FakeBrowser] = []

    async def start(self, *names: str) -> None:
        for name in names:
            seeds = tuple(f"127.0.0.1:{p}" for n, p in self.tcp.items() if n != name)
            rank = NAMES.index(name) + 1
            config = node_config(
                name, rank, self.tmp_path, seeds, self.tcp[name], cluster=self.cluster
            ).model_copy(update={"api_port": self.port[name]})
            self.nodes[name] = NodeManager(config)
            await self.nodes[name].start()

    async def ready(self, leader: str = "node-c") -> None:
        def settled() -> bool:
            states = [n.status() for n in self.nodes.values()]
            return all(
                s["majority"] and s["leader"] == leader and len(s["members"]) == 3 for s in states
            )

        await wait_until(settled)

    async def browser(self, username: str, node: str) -> FakeBrowser:
        browser = FakeBrowser(username)
        self.browsers.append(browser)
        await browser.connect(self.port[node])
        return browser


@pytest.fixture
async def web(tmp_path: Path, cluster: str) -> AsyncIterator[Web]:
    web = Web(tmp_path, cluster)
    yield web
    for browser in web.browsers:
        await browser.leave()
    for node in web.nodes.values():
        await node.stop()


async def test_browsers_on_different_nodes_see_the_same_messages_in_the_same_order(
    web: Web,
) -> None:
    await web.start(*NAMES[:3])
    await web.ready()
    alice, bob = await web.browser("alice", "node-a"), await web.browser("bob", "node-b")
    ids = []
    for i in range(20):
        ids.append(await alice.say(f"a{i}"))
        await bob.say(f"b{i}")
    await wait_until(lambda: len(alice.messages) == len(bob.messages) == 40)
    assert alice.history == bob.history
    assert [seq for seq, _ in alice.history] == list(range(1, 41))
    assert [m["message_id"] for m in alice.messages if m["mine"]] == ids
    assert [m["username"] for m in bob.messages if m["mine"]] == ["bob"] * 20
    assert set(alice.acks) == {(i, "accepted") for i in ids}

    late = await web.browser("late", "node-c")  # a new browser gets the whole history
    await wait_until(lambda: late.history == alice.history)


async def test_welcome_and_status_name_the_leader_the_nodes_and_who_is_online(web: Web) -> None:
    await web.start(*NAMES[:3])
    await web.ready()
    alice, bob = await web.browser("alice", "node-a"), await web.browser("bob", "node-b")
    await wait_until(lambda: alice.status.get("node_id") == "node-a")
    assert alice.status["leader"] == "node-c"
    assert alice.status["majority"] is True
    assert {n["node_id"]: n["api_port"] for n in alice.status["nodes"]} == web.port
    everybody = {"node-a": ["alice"], "node-b": ["bob"]}
    await wait_until(lambda: alice.status.get("users") == bob.status.get("users") == everybody)
    await bob.leave()
    await wait_until(lambda: alice.status["users"] == {"node-a": ["alice"]})


async def test_a_browser_that_changes_nodes_misses_and_repeats_nothing(web: Web) -> None:
    await web.start(*NAMES[:3])
    await web.ready()
    alice, bob = await web.browser("alice", "node-a"), await web.browser("bob", "node-b")
    await bob.say("one")
    await wait_until(lambda: len(alice.messages) == 1)

    await web.nodes.pop("node-a").stop()
    await asyncio.wait_for(alice.closed.wait(), 3)  # the node says goodbye, she notices at once
    await bob.say("while alice is away")
    await wait_until(lambda: len(bob.messages) == 2)
    await alice.connect(web.port["node-b"])
    await alice.say("back")
    await wait_until(lambda: len(alice.messages) == 3)
    assert alice.history == bob.history == [(1, "one"), (2, "while alice is away"), (3, "back")]


async def test_a_message_sent_again_through_another_node_is_delivered_once(web: Web) -> None:
    await web.start(*NAMES[:3])
    await web.ready()
    alice = await web.browser("alice", "node-a")
    message_id = await alice.say("only once")
    await wait_until(lambda: len(alice.messages) == 1)
    await alice.leave()
    # She did not see the answer in time, so she sends it again: to a backup, to the leader.
    for node in ("node-b", "node-c"):
        await alice.connect(web.port[node])
        await alice.say("only once", message_id)
        await wait_until(lambda: (message_id, "duplicate") in alice.acks)
        await alice.leave()
        alice.acks.clear()
    await alice.connect(web.port["node-b"])
    await alice.say("next")
    await wait_until(lambda: len(alice.messages) == 2)
    assert alice.history == [(1, "only once"), (2, "next")]
    assert all(n.status()["waiting_messages"] == 0 for n in web.nodes.values())


async def test_without_a_majority_the_message_waits_and_the_browser_is_told(web: Web) -> None:
    await web.start(*NAMES[:3])
    await web.ready()
    carol = await web.browser("carol", "node-c")
    await web.nodes.pop("node-a").stop()
    await web.nodes.pop("node-b").stop()
    await wait_until(lambda: carol.status.get("majority") is False)
    message_id = await carol.say("anybody there?")
    await wait_until(lambda: (message_id, "no_majority") in carol.acks)
    assert carol.messages == []
    await web.start("node-a")  # two of three again
    await wait_until(lambda: carol.history == [(1, "anybody there?")], limit=10)


async def test_a_message_from_the_small_side_can_be_sent_again_on_the_big_side(web: Web) -> None:
    """The browser leaves the cut-off node. After the repair both nodes have sent the message."""
    await web.start(*NAMES[:3])
    await web.ready()
    carol = await web.browser("carol", "node-c")
    web.nodes["node-c"].conns.cut = {"node-a", "node-b"}
    web.nodes["node-a"].conns.cut = web.nodes["node-b"].conns.cut = {"node-c"}
    await wait_until(lambda: carol.status.get("majority") is False)
    message_id = await carol.say("hello")
    await wait_until(lambda: (message_id, "no_majority") in carol.acks)
    await carol.leave()
    await carol.connect(web.port["node-a"])
    await carol.say("hello", message_id)
    await wait_until(lambda: carol.history == [(1, "hello")])
    for node in web.nodes.values():
        node.conns.cut = set()
    await web.ready()
    await carol.say("after")
    await wait_until(lambda: len(carol.messages) == 2)
    assert carol.history == [(1, "hello"), (2, "after")]
    c = web.nodes["node-c"]
    await wait_until(lambda: c.status()["waiting_messages"] == 0)
    assert [m["content"] for m in c.messages_after(0, 10)] == ["hello", "after"]


async def test_bad_messages_get_an_error_and_do_not_end_the_session(web: Web) -> None:
    await web.start("node-a")
    alice = await web.browser("alice", "node-a")
    bad: list[Any] = [
        "not json",
        {"type": "NONSENSE"},
        {"type": "CLIENT_MESSAGE", "message_id": "1", "content": "   "},
        {"type": "CLIENT_MESSAGE", "message_id": "1", "content": "x" * 2001},
        {"type": "CLIENT_HELLO", "client_id": "x", "username": "again"},
    ]
    for count, frame in enumerate(bad, start=1):
        await alice.send_raw(frame)
        await wait_until(lambda count=count: len(alice.errors) == count)  # type: ignore[misc]
    assert {e["code"] for e in alice.errors} == {"bad_message"}
    await alice.say("still here")
    await wait_until(lambda: alice.history == [(1, "still here")])


async def test_the_first_message_must_be_a_hello(web: Web) -> None:
    await web.start("node-a")
    async with websockets.connect(f"ws://127.0.0.1:{web.port['node-a']}/ws", proxy=None) as ws:
        await ws.send('{"type": "CLIENT_MESSAGE", "message_id": "1", "content": "hi"}')
        assert json.loads(await ws.recv())["code"] == "bad_hello"
        with pytest.raises(websockets.ConnectionClosed):
            await ws.recv()
    assert len(web.nodes["node-a"].hub) == 0


async def get(url: str, origin: str | None = None) -> tuple[dict[str, Any], str | None]:
    """The JSON answer, and which origin the browser may show it to."""

    def go() -> tuple[dict[str, Any], str | None]:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        request = urllib.request.Request(url, headers={"Origin": origin} if origin else {})
        with opener.open(request, timeout=3) as answer:
            return json.load(answer), answer.headers.get("Access-Control-Allow-Origin")

    return await asyncio.to_thread(go)


async def test_only_pages_of_our_own_nodes_may_connect(web: Web) -> None:
    await web.start(*NAMES[:3])
    await web.ready()
    a, b = web.port["node-a"], web.port["node-b"]
    for origin in (f"http://127.0.0.1:{b}", f"http://localhost:{b}", f"http://127.0.0.1:{a}"):
        browser = FakeBrowser("alice")
        web.browsers.append(browser)
        await browser.connect(a, origin=origin)
        assert (await get(f"http://127.0.0.1:{a}/status", origin))[1] == origin
    for origin in ("http://evil.example", f"http://evil.example:{b}", "http://127.0.0.1:1", "null"):
        with pytest.raises(websockets.InvalidStatus):
            await FakeBrowser("mallory").connect(a, origin=origin)
        assert (await get(f"http://127.0.0.1:{a}/status", origin))[1] is None


async def test_status_and_events_tell_the_dashboard_what_happened(web: Web) -> None:
    await web.start(*NAMES[:3])
    await web.ready()
    url = f"http://127.0.0.1:{web.port['node-c']}"
    status, _ = await get(f"{url}/status")
    assert (status["role"], status["leader"], status["rank"]) == ("leader", "node-c", 3)
    assert [n["node_id"] for n in status["nodes"]] == NAMES[:3]
    assert status["counters"]["conflicts"] == 0

    answer, _ = await get(f"{url}/events")
    assert answer["run"] == status["run"]
    kinds = [e["kind"] for e in answer["events"]]
    assert kinds.index("node_started") < kinds.index("election_won") < kinds.index("recovered")
    won = next(e for e in answer["events"] if e["kind"] == "election_won")
    assert "we are the leader" in won["detail"]["text"]
    last = answer["events"][-1]["number"]
    assert (await get(f"{url}/events?after={last}"))[0]["events"] == []

    await web.nodes.pop("node-a").stop()
    c = web.nodes["node-c"]
    await wait_until(lambda: c.status()["members"]["node-a"] == "offline")
    newer = (await get(f"{url}/events?after={last}"))[0]["events"]
    assert {"peer_down", "view_installed"} <= {e["kind"] for e in newer}
