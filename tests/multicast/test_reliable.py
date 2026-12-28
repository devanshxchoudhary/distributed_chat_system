"""R11 and R12 acceptance: reliable, totally ordered delivery over a network that loses 20%.

Blueprint, PR 5: "3 browsers' worth of senders, 100 messages each, on a fake
network that drops 20% of messages: every node delivers the same sequence,
with no gaps or duplicates." Here each of the three nodes is one sender.
The fake network also shuffles the messages of each step, so they arrive out
of order (tests/support/fake_chat_net.py).
"""

from __future__ import annotations

import pytest

from dchat.protocol.messages import MessageType
from tests.support.fake_chat_net import FakeChatNet

PER_SENDER = 100


def send_bursts(net: FakeChatNet, per_sender: int) -> set[str]:
    """Every node sends ``per_sender`` messages, one per node per 50 ms step."""
    sent: set[str] = set()
    for number in range(1, per_sender + 1):
        for name in net.names:
            sent.add(net.submit(name, number).message_id)
        net.step()
    return sent


def check_same_sequence_no_gaps_no_duplicates(net: FakeChatNet, sent: set[str]) -> None:
    first = net.sequence(net.names[0])
    for name in net.names:
        assert net.sequence(name) == first, f"{name} delivered a different sequence"
    assert [seq for seq, _ in first] == list(range(1, len(sent) + 1))  # no gaps
    ids = [message_id for _, message_id in first]
    assert len(ids) == len(set(ids))  # no duplicates
    assert set(ids) == sent  # nothing lost
    for name in net.names:  # and every database holds the same history (R14)
        assert [(e.seq, e.message.message_id) for e in net.dbs[name].entries()] == first


@pytest.mark.parametrize("seed", [1, 2, 3, 4, 5])
def test_three_senders_100_messages_each_with_20_percent_loss(seed: int) -> None:
    net = FakeChatNet(["node-a", "node-b", "node-c"], drop=0.2, reorder=True, seed=seed)
    sent = send_bursts(net, PER_SENDER)
    total = len(sent)
    net.run_until(lambda: all(len(net.delivered[n]) == total for n in net.names))
    net.step(2.0)  # let any late retransmission arrive: nothing may be delivered twice

    check_same_sequence_no_gaps_no_duplicates(net, sent)
    # The mechanisms really did the work: messages were lost, and repaired.
    assert net.counters.dropped > 0.15 * net.counters.sent
    leader = net.nodes["node-c"]
    assert leader.retransmitted > 0
    assert sum(net.nodes[n].nacks_sent for n in ("node-a", "node-b")) > 0
    assert sum(r.duplicates_ignored for r in net.nodes.values()) > 0


def test_five_nodes_with_20_percent_loss() -> None:
    names = ["node-a", "node-b", "node-c", "node-d", "node-e"]
    net = FakeChatNet(names, drop=0.2, reorder=True, seed=7)
    sent = send_bursts(net, 40)
    net.run_until(lambda: all(len(net.delivered[n]) == len(sent) for n in names))
    check_same_sequence_no_gaps_no_duplicates(net, sent)


def test_no_loss_needs_no_repairs() -> None:
    net = FakeChatNet(["node-a", "node-b", "node-c"])
    sent = send_bursts(net, 20)
    net.run_until(lambda: all(len(net.delivered[n]) == len(sent) for n in net.names))
    check_same_sequence_no_gaps_no_duplicates(net, sent)
    assert net.nodes["node-c"].retransmitted == 0
    assert all(r.nacks_sent == 0 for r in net.nodes.values())


def test_ack_is_sent_only_after_the_message_is_in_sqlite() -> None:
    """R18: when a member says ACK(seq), its own database already holds seq."""
    net = FakeChatNet(["node-a", "node-b", "node-c"], drop=0.2, reorder=True, seed=11)
    real_send = net.send
    checked = 0

    def send(sender: str, to: str, msg_type: MessageType, payload: object) -> None:
        nonlocal checked
        if msg_type is MessageType.ACK:
            assert net.dbs[sender].get(payload.seq) is not None  # type: ignore[attr-defined]
            checked += 1
        real_send(sender, to, msg_type, payload)  # type: ignore[arg-type]

    net.send = send  # type: ignore[method-assign]
    sent = send_bursts(net, 20)
    net.run_until(lambda: all(len(net.delivered[n]) == len(sent) for n in net.names))
    assert checked > 0


def test_a_backup_that_misses_messages_catches_up_by_nack() -> None:
    """node-a is cut off for a while; the others commit without it, then it catches up."""
    net = FakeChatNet(["node-a", "node-b", "node-c"])
    net.alive.discard("node-a")  # node-a hears nothing and sends nothing
    sent = {net.submit("node-b", n).message_id for n in range(1, 31)}
    net.run_until(lambda: len(net.delivered["node-b"]) == 30)
    assert net.delivered["node-a"] == []  # a majority (b and c) was enough to commit
    net.alive.add("node-a")
    net.run_until(lambda: len(net.delivered["node-a"]) == 30)
    check_same_sequence_no_gaps_no_duplicates(net, sent)
