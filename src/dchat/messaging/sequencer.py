"""The sequencer: the leader gives every chat message one number (R10, lecture 10).

Total ordering with a sequencer is the simplest total-order algorithm of
lecture 10: ONE process (here the leader) numbers all messages 1, 2, 3 ...
Every node later delivers them strictly in that order, so every user sees the
same order, whoever sent what and wherever.

Duplicates: a sender resends a message until it hears back, so the leader may
get the same message twice. Each message carries a ``message_id`` chosen by the
sender. If that id is already stored, the leader answers with the number it
already gave instead of numbering it again. The check uses the database's
UNIQUE(message_id), so it still works after a restart.
"""

from __future__ import annotations

from dchat.protocol.messages import ChatMessage
from dchat.storage.database import Database, Entry


class Sequencer:
    def __init__(self, db: Database) -> None:
        self.db = db
        self.last_seq = db.last_seq()  # the last number given out

    def continue_after(self, seq: int) -> None:
        """We are a new leader and have collected the group's state: go on after ``seq``."""
        self.last_seq = seq

    def number(self, message: ChatMessage, epoch: int, leader_rank: int = 0) -> tuple[int, bool]:
        """Give ``message`` the next number and save it. Returns (seq, is_new).

        For a duplicate, returns the number it already has and ``is_new`` False.
        The message is saved BEFORE anybody hears about its number (R18).
        """
        existing = self.db.seq_of(message.message_id)
        if existing is not None:
            return existing, False
        self.last_seq += 1
        self.db.insert(Entry(self.last_seq, epoch, message, leader_rank))
        return self.last_seq, True
