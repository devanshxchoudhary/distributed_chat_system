"""R15: a new leader collects state from a majority before it numbers anything.

``choose_history`` alone first, then the worked example of blueprint section 7.2
with whole nodes on an in-memory network: the leader crashes when its message has
reached only one of the two backups.
"""

from __future__ import annotations

from pathlib import Path

from dchat.protocol.messages import ChatMessage, MessageType
from dchat.replication.recovery import MAX_BATCH_BYTES, batch, choose_history
from dchat.storage.database import Entry
from tests.support.fake_cluster import FakeCluster

ABC = ["node-a", "node-b", "node-c"]


def entry(seq: int, message_id: str, epoch: int = 1, rank: int = 3, content: str = "hi") -> Entry:
    message = ChatMessage(message_id=message_id, client_id="c", username="u", content=content)
    return Entry(seq, epoch, message, rank)


def ids(history: list[Entry]) -> list[str]:
    return [e.message.message_id for e in history]


def test_reports_are_merged_and_the_newer_stamp_wins() -> None:
    found = [entry(6, "old", epoch=1), entry(5, "x"), entry(6, "new", epoch=2), entry(5, "x")]
    assert ids(choose_history(4, found)) == ["x", "new"]
    same_epoch = [entry(5, "rank2", epoch=2, rank=2), entry(5, "rank3", epoch=2, rank=3)]
    assert ids(choose_history(4, same_epoch)) == ["rank3"]


def test_history_ends_at_the_first_number_nobody_has() -> None:
    assert ids(choose_history(4, [entry(5, "x"), entry(7, "z")])) == ["x"]
    assert choose_history(4, [entry(6, "y")]) == []


def test_one_message_under_two_numbers_counts_only_once() -> None:
    found = [entry(5, "x", epoch=2), entry(6, "y", epoch=2), entry(7, "x", epoch=1)]
    assert ids(choose_history(4, found)) == ["x", "y"]


def test_batches_are_limited_by_count_and_by_size() -> None:
    small = [entry(n, f"m{n}") for n in range(1, 202)]
    first, more = batch(small)
    assert (len(first), more) == (200, True)
    assert batch(small[:200]) == (small[:200], False)
    big = [entry(n, f"m{n}", content="\N{GRINNING FACE}" * 2000) for n in range(1, 101)]
    first, more = batch(big)
    assert more and 0 < len(first) * 8000 <= MAX_BATCH_BYTES


def settled(tmp_path: Path, names: list[str] = ABC) -> FakeCluster:
    net = FakeCluster(names, tmp_path)
    net.run_until(lambda: net.leader() == names[-1])
    net.say("node-a", "one")
    net.run_until(lambda: all(net.texts(n) == ["one"] for n in names))
    return net


def keep_multicast_from(net: FakeCluster, name: str) -> None:
    """Whatever node-c multicasts to ``name`` from now on is lost."""
    conns = net.nodes["node-c"].conns
    real_send = conns.send

    def send(to: str, env: object) -> bool:
        if to == name and env.type is MessageType.MULTICAST:  # type: ignore[attr-defined]
            return True
        return real_send(to, env)  # type: ignore[arg-type]

    conns.send = send  # type: ignore[method-assign]


def test_message_that_reached_only_the_other_backup_keeps_its_number(tmp_path: Path) -> None:
    """#2 is on node-c and node-a, so it is committed and shown. node-b, the next leader,
    has never seen it. It must learn it from node-a before it numbers anything."""
    net = settled(tmp_path)
    keep_multicast_from(net, "node-b")
    net.say("node-c", "two")
    net.run_until(lambda: net.texts("node-a") == ["one", "two"], limit=1)
    assert net.nodes["node-b"].db.last_seq() == 1

    net.crash("node-c")
    net.say("node-b", "three")  # typed on the next leader itself, during the election
    net.run_until(lambda: net.leader() == "node-b")
    net.run_until(
        lambda: all(net.texts(n) == ["one", "two", "three"] for n in ("node-a", "node-b"))
    )

    net.start("node-c")
    net.run_until(lambda: net.leader() == "node-c")
    assert net.texts("node-c") == ["one", "two", "three"]


def test_message_that_only_the_crashed_leader_had_is_replaced(tmp_path: Path) -> None:
    """#2 is only on node-c's disk: nobody saw it, so its number is free again."""
    net = settled(tmp_path)
    keep_multicast_from(net, "node-a")
    real = net.nodes["node-c"].conns.send
    net.nodes["node-c"].conns.send = (  # type: ignore[method-assign]
        lambda to, env: True if env.type is MessageType.MULTICAST else real(to, env)
    )
    net.say("node-a", "from a")  # node-c numbers it #2, saves it, and it goes nowhere
    net.run(0.1)
    assert net.nodes["node-c"].db.last_seq() == 2
    net.crash("node-c")
    net.say("node-b", "from b")
    net.run_until(lambda: net.leader() == "node-b")
    # node-a had got "accepted" for its message, but it was never delivered, so it is
    # sent again to the new leader. Nothing is lost and nothing is there twice.
    net.run_until(lambda: len(net.texts("node-a")) == len(net.texts("node-b")) == 3)
    net.start("node-c")
    net.run_until(lambda: net.leader() == "node-c")
    assert net.texts("node-c") == net.texts("node-a") == net.texts("node-b")
    assert sorted(net.texts("node-c")) == ["from a", "from b", "one"]


def test_new_leader_without_reports_from_a_majority_numbers_nothing(tmp_path: Path) -> None:
    net = settled(tmp_path)
    net.crash("node-c")
    net.crash("node-a")
    net.run_until(lambda: net.nodes["node-b"].role == "leader")
    net.say("node-b", "alone")
    net.run(5)
    b = net.nodes["node-b"]
    assert b.role == "leader" and b.status()["collecting_state"]
    assert b.db.last_seq() == 1 and b.status()["majority"] is False
    net.start("node-a")
    net.run_until(lambda: net.texts("node-a") == net.texts("node-b") == ["one", "alone"])


def test_all_nodes_crash_and_the_one_with_the_oldest_history_starts_first(tmp_path: Path) -> None:
    """node-c missed #2 and restarts alone. It remembers the group has three members, so it
    numbers nothing until a second node reports, and then learns #2 from it."""
    net = settled(tmp_path)
    net.crash("node-c")
    net.run_until(lambda: net.leader() == "node-b")
    net.say("node-a", "two")
    net.run_until(lambda: all(net.texts(n) == ["one", "two"] for n in ("node-a", "node-b")))
    net.crash("node-a")
    net.crash("node-b")

    net.start("node-c")
    net.run_until(lambda: net.nodes["node-c"].role == "leader")
    net.say("node-c", "three")
    net.run(5)
    assert net.texts("node-c") == ["one"]
    net.start("node-a")
    net.run_until(lambda: net.texts("node-c") == net.texts("node-a") == ["one", "two", "three"])


def test_restarted_node_refuses_the_older_of_two_leaders(tmp_path: Path) -> None:
    """node-a followed node-b (epoch 2) while node-c was cut off and still leads in epoch 1.
    node-a restarts and can only reach node-c: it must not help the old leader."""
    net = settled(tmp_path)
    net.split(["node-c"], ["node-a", "node-b"])
    net.run_until(lambda: net.nodes["node-b"].status()["majority"])
    net.say("node-b", "two")
    net.run_until(lambda: net.texts("node-a") == ["one", "two"])
    old_epoch = net.nodes["node-c"].epoch
    net.crash("node-a")
    net.start("node-a")
    net.split(["node-a", "node-c"], ["node-b"])
    net.say("node-c", "three")
    net.run_until(lambda: net.texts("node-c") == net.texts("node-a") == ["one", "two", "three"])
    assert net.nodes["node-c"].epoch > old_epoch + 1  # node-c had to win again, above epoch 2
