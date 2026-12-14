"""Heartbeat failure detector (R6, lecture 14).

The leader sends HEARTBEAT to every member every 500 ms, and each member
answers HEARTBEAT_ACK. Every node remembers, per peer, when it last heard
*anything* from that peer, and turns the silence into a status:

=============  ==================================  ==========
Status         Rule (default time-outs)            Dashboard
=============  ==================================  ==========
``healthy``    heard within 1 s                    green
``delayed``    1 s to 2 s of silence               yellow
``suspected``  more than 2 s of silence            red
``offline``    the TCP connection is closed        grey
=============  ==================================  ==========

A suspicion is not proof of a crash: the peer may just be slow, or the network
may be losing packets (lecture 14). That is why there are two steps before
``suspected``. From phase 3 on, a backup that suspects its leader starts a
Bully election.

The detector takes the time as an argument, so tests can use a fake clock.
"""

from __future__ import annotations

from dchat.protocol.messages import PeerStatus


class FailureDetector:
    def __init__(self, *, delayed_after: float = 1.0, suspected_after: float = 2.0) -> None:
        if not 0 < delayed_after < suspected_after:
            raise ValueError("need 0 < delayed_after < suspected_after")
        self.delayed_after = delayed_after
        self.suspected_after = suspected_after
        self._last_heard: dict[str, float] = {}

    def heard(self, node_id: str, now: float) -> None:
        """Any message from ``node_id`` shows it is alive."""
        self._last_heard[node_id] = now

    def watch(self, node_id: str, now: float) -> None:
        """Start the clock for a peer we expect to hear from, if it is not running yet.

        A peer we were never told about must not look dead at once, so the
        silence is counted from the moment we start watching it.
        """
        self._last_heard.setdefault(node_id, now)

    def forget(self, node_id: str) -> None:
        self._last_heard.pop(node_id, None)

    def silence(self, node_id: str, now: float) -> float | None:
        last = self._last_heard.get(node_id)
        return None if last is None else now - last

    def status(self, node_id: str, now: float, *, connected: bool) -> PeerStatus:
        """``connected`` is False when we have no open TCP connection with the peer."""
        silence = self.silence(node_id, now)
        if not connected:
            return "offline"
        if silence is None or silence <= self.delayed_after:
            return "healthy"
        if silence <= self.suspected_after:
            return "delayed"
        return "suspected"


class HeartbeatTimer:
    """Tells the leader when the next HEARTBEAT round is due (every ``interval`` seconds)."""

    def __init__(self, interval: float) -> None:
        self.interval = interval
        self._next: float | None = None

    def due(self, now: float) -> bool:
        if self._next is None or now >= self._next:
            self._next = now + self.interval
            return True
        return False

    def reset(self) -> None:
        self._next = None
