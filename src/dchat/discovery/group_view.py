"""The group view: who is in the group, and how each member looks (R5, lectures 10 and 13).

A group view is a numbered member list. Only the leader changes it. Every time
something in it changes (a member joins, comes back, or its status changes),
the leader adds 1 to ``view_id`` and sends the whole list to every member as
GROUP_VIEW. Members simply keep the newest view they got from their leader.
So when all nodes show the same ``view_id``, they all agree on the members.

Crashed members stay in the view, marked ``offline``. They are never removed
automatically, so the majority never silently shrinks.

This file has no sockets and no clock, so the tests can drive it directly.
"""

from __future__ import annotations

from collections.abc import Iterable

from dchat.protocol.messages import GroupViewPayload, MemberInfo, PeerStatus


class GroupView:
    def __init__(self) -> None:
        self.view_id = 0  # 0 means "no view yet"
        self.leader_id: str | None = None
        self.members: dict[str, MemberInfo] = {}

    # -- used by every node ---------------------------------------------------------------------
    def payload(self) -> GroupViewPayload:
        assert self.leader_id is not None, "only a view with a leader can be sent"
        return GroupViewPayload(
            view_id=self.view_id, leader_id=self.leader_id, members=self.sorted_members()
        )

    def sorted_members(self) -> list[MemberInfo]:
        return sorted(self.members.values(), key=lambda m: m.rank)

    def others(self, node_id: str) -> list[MemberInfo]:
        return [m for m in self.sorted_members() if m.node_id != node_id]

    def accept(self, view: GroupViewPayload, *, force: bool = False) -> bool:
        """A member installs a view from its leader if it is newer than the one it has.

        ``force`` installs it anyway: the first view from a new leader's epoch
        replaces whatever an older leader told us, even if its number is lower.
        """
        if view.view_id <= self.view_id and not force:
            return False
        self.view_id = view.view_id
        self.leader_id = view.leader_id
        self.members = {m.node_id: m for m in view.members}
        return True

    def learn(self, members: Iterable[MemberInfo]) -> bool:
        """Add members we did not know (phase 5). Returns True if somebody was added.

        Used after a restart (the saved view, DISCOVER_REPLY) and by a new leader (from
        the STATE_REPORTs). It never removes anyone, so the majority never shrinks.
        """
        new = [m for m in members if m.node_id not in self.members]
        self.members.update({m.node_id: m for m in new})
        return bool(new)

    def describe(self) -> str:
        """One readable line for the log, for example ``node-a healthy, node-b offline``."""
        return ", ".join(f"{m.node_id} {m.status}" for m in self.sorted_members())

    # -- used only by the leader ----------------------------------------------------------------
    def take_over(self, leader: MemberInfo, highest_seen: int) -> None:
        """Become the owner of this view. The new view is numbered above every view seen."""
        self.leader_id = leader.node_id
        self.members[leader.node_id] = leader
        self.view_id = max(self.view_id, highest_seen) + 1

    def add_or_update(self, member: MemberInfo) -> bool:
        """Put a member in the view (JOIN_REQUEST). Returns True if the view changed."""
        if self.members.get(member.node_id) == member:
            return False
        self.members[member.node_id] = member
        self.view_id += 1
        return True

    def set_statuses(self, statuses: dict[str, PeerStatus]) -> bool:
        """Copy the failure detector's verdicts in. Returns True if any status changed."""
        changed = False
        for node_id, status in statuses.items():
            member = self.members.get(node_id)
            if member is not None and member.status != status:
                self.members[node_id] = member.model_copy(update={"status": status})
                changed = True
        if changed:
            self.view_id += 1
        return changed

    def jump_above(self, view_id: int) -> bool:
        """A member reported a view number at least as high as ours: renumber above it."""
        if view_id < self.view_id:
            return False
        self.view_id = view_id + 1
        return True
