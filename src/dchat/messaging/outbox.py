"""Messages typed on this node that have not been delivered yet (lecture 10).

A user's message goes to the leader as CLIENT_FORWARD. That frame can be lost
(or the leader can crash), so the node keeps the message here and sends it
again every second until a CLIENT_ACK says ``accepted`` or ``duplicate``.
Resending is safe because the message keeps its ``message_id``: the leader
numbers it only once.

Being numbered is not enough (phase 5): if the leader crashes before a majority
has the message, the number is lost with it. So after the CLIENT_ACK the node
stops resending but still keeps the message, until it is delivered here. When a
new leader appears, everything still in the outbox is sent to it.
"""

from __future__ import annotations

from dchat.protocol.messages import ChatMessage


class Outbox:
    def __init__(self, retry_after: float) -> None:
        self.retry_after = retry_after
        self._numbered: set[str] = set()  # accepted by the leader, waiting for delivery
        self._pending: dict[str, tuple[ChatMessage, float]] = {}  # message_id -> (msg, sent at)

    def __len__(self) -> int:
        return len(self._pending)

    def add(self, message: ChatMessage, now: float) -> None:
        self._pending[message.message_id] = (message, now)

    def numbered(self, message_id: str) -> None:
        """The present leader has numbered it: stop resending, but keep it."""
        if message_id in self._pending:
            self._numbered.add(message_id)

    def done(self, message_id: str) -> bool:
        """It was delivered here. Returns True if it was one of ours."""
        self._numbered.discard(message_id)
        return self._pending.pop(message_id, None) is not None

    def due(self, now: float) -> list[ChatMessage]:
        """Messages to send again now (not acknowledged for ``retry_after`` seconds)."""
        out = []
        for message_id, (message, sent) in list(self._pending.items()):
            if message_id not in self._numbered and now - sent >= self.retry_after:
                self._pending[message_id] = (message, now)
                out.append(message)
        return out

    def restart(self) -> list[ChatMessage]:
        """A new leader: every undelivered message must be sent (again) to it."""
        self._numbered.clear()
        return self.all()

    def all(self) -> list[ChatMessage]:
        """Every message not delivered yet, oldest first."""
        return [message for message, _ in self._pending.values()]
