"""Who is leader in phase 2: a stand-in rule until the Bully election exists (phase 3).

Discovery, the group view and heartbeats all need a leader, but the election
is the next phase. Until then every node uses this simple rule on its own:

    The leader is the node with the highest rank among this node itself and
    every peer it currently has an open TCP connection with.

When every node can reach every other node, all nodes pick the same leader,
which is also the node Bully would pick (Bully elects the highest reachable
rank). Unlike Bully there are no ELECTION, ANSWER or COORDINATOR messages, no
epochs, and nothing stops two leaders during a network split. Phase 3 replaces
this file with ``election/bully.py``. docs/decisions.md (D7) explains why.
"""

from __future__ import annotations


def pick_leader(own_id: str, own_rank: int, reachable: dict[str, int]) -> str:
    """``reachable`` maps node_id to rank for every peer we can reach right now."""
    best_id, best_rank = own_id, own_rank
    for node_id, rank in reachable.items():
        if rank > best_rank:
            best_id, best_rank = node_id, rank
    return best_id
