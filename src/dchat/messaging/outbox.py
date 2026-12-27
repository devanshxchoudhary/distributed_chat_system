"""Messages this node has sent to the leader but not yet seen acknowledged (lecture 10).

A user's message goes to the leader as CLIENT_FORWARD. That frame can be lost
(or the leader can crash), so the node keeps the message here and sends it
again every second until a CLIENT_ACK says ``accepted`` or ``duplicate``.
Resending is safe because the message keeps its ``message_id``: the leader
numbers it only once.
"""

from __future__ import annotations

from dchat.protocol.messages import ChatMessage


class Outbox:
    def __init__(self, retry_after: float) -> None:
        self.retry_after = retry_after
        self._pending: dict[str, tuple[ChatMessage, float]] = {}  # message_id -> (msg, sent at)

    def __len__(self) -> int:
        return len(self._pending)

    def add(self, message: ChatMessage, now: float) -> None:
        self._pending[message.message_id] = (message, now)

    def done(self, message_id: str) -> bool:
        """The leader has numbered it. Returns True if it was still pending."""
        return self._pending.pop(message_id, None) is not None

    def due(self, now: float) -> list[ChatMessage]:
        """Messages to send again now (not acknowledged for ``retry_after`` seconds)."""
        out = []
        for message_id, (message, sent) in list(self._pending.items()):
            if now - sent >= self.retry_after:
                self._pending[message_id] = (message, now)
                out.append(message)
        return out

    def all(self) -> list[ChatMessage]:
        """Every pending message, for an immediate resend when a new leader appears."""
        return [message for message, _ in self._pending.values()]
