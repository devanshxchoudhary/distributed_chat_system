"""R5: the group view keeps a member list and numbers every change."""

from __future__ import annotations

from dchat.discovery.group_view import GroupView
from dchat.protocol.messages import GroupViewPayload, MemberInfo


def member(name: str, rank: int, status: str = "healthy") -> MemberInfo:
    return MemberInfo.model_validate(
        {
            "node_id": name,
            "rank": rank,
            "uuid": f"u-{name}",
            "tcp_addr": f"127.0.0.1:900{rank}",
            "api_port": 8000 + rank,
            "status": status,
        }
    )


def test_new_leader_numbers_its_view_above_everything_seen() -> None:
    view = GroupView()
    view.take_over(member("node-c", 3), highest_seen=7)
    assert view.view_id == 8
    assert view.leader_id == "node-c"
    assert list(view.members) == ["node-c"]


def test_join_adds_a_member_and_bumps_the_number_once() -> None:
    view = GroupView()
    view.take_over(member("node-c", 3), highest_seen=0)
    assert view.add_or_update(member("node-a", 1))
    assert view.view_id == 2
    assert not view.add_or_update(member("node-a", 1))  # same member again: no change
    assert view.view_id == 2


def test_status_change_bumps_the_number_and_offline_members_stay() -> None:
    view = GroupView()
    view.take_over(member("node-c", 3), highest_seen=0)
    view.add_or_update(member("node-a", 1))
    assert not view.set_statuses({"node-a": "healthy"})
    assert view.set_statuses({"node-a": "offline"})
    assert view.view_id == 3
    assert view.members["node-a"].status == "offline"  # still a member
    assert view.describe() == "node-a offline, node-c healthy"


def test_member_accepts_only_newer_views() -> None:
    view = GroupView()
    newer = GroupViewPayload(view_id=5, leader_id="node-c", members=[member("node-c", 3)])
    older = GroupViewPayload(view_id=4, leader_id="node-b", members=[member("node-b", 2)])
    assert view.accept(newer)
    assert not view.accept(older)
    assert not view.accept(newer)  # the same view twice changes nothing
    assert view.leader_id == "node-c"


def test_jump_above_a_reported_number() -> None:
    view = GroupView()
    view.take_over(member("node-d", 4), highest_seen=2)  # view 3
    assert not view.jump_above(2)
    assert view.jump_above(3)
    assert view.view_id == 4


def test_payload_lists_members_by_rank() -> None:
    view = GroupView()
    view.take_over(member("node-c", 3), highest_seen=0)
    view.add_or_update(member("node-a", 1))
    assert [m.node_id for m in view.payload().members] == ["node-a", "node-c"]
