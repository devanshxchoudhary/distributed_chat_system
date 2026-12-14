# Decisions

Each entry: what we decided, and why. Newest at the bottom.

## D1. Bully, sequencer, reliable multicast and primary-backup (13 Dec 2026)

We use Bully leader election (lecture 12), heartbeat failure detection
(lecture 14), a sequencer for total ordering and reliable multicast with ACK
and NACK (lecture 10), and primary-backup replication (lecture 13). This
replaces the Raft design of the old `demo` branch, because the lectures and
the report form ask for these algorithms.

Safety rule added by us: a message is delivered only after a majority of the
group view has stored it, and a new leader collects state from a majority
before it numbers anything. This stops a cut-off leader from delivering
conflicting messages.

## D2. Discovery by UDP broadcast with a TCP seed fallback (13 Dec 2026)

Lecture 04 and the report form's "Broadcast" box. Broadcast is blocked on
eduroam, so each node also has a seed list of TCP addresses. In phase 1 the
seeds were the only way nodes found each other; UDP was added in phase 2.

## D3. Clean rebuild, re-typing only small proven pieces from `demo` (13 Dec 2026)

The `demo` branch is built around Raft (terms, votes, AppendEntries) and has
no Bully, sequencer or multicast. Adapting it would leave Raft words and
assumptions all over the code, which makes it hard to explain to the
professor. So we started from an empty `develop`, and only re-typed pieces
that do not depend on Raft, in a simpler style:

| From `demo` | Into | What we kept | What we changed |
| --- | --- | --- | --- |
| `protocol/framing.py` | `protocol/framing.py` | 4-byte length + JSON, `readexactly`, bad JSON keeps the stream in sync, oversize closes | Split decoding into `decode_body` so it can be tested alone |
| `node/network/tcp.py` | `network/tcp_client.py`, `tcp_server.py`, `connections.py` | One-way sockets, bounded queue that drops the oldest, backoff with jitter | Split into three short files; HELLO now checks cluster, identity and uuid; links keyed by address so seeds work before we know a node's id |
| `node/config.py` | `node/config.py` | TOML loading, address checks | Pydantic model; new fields (rank, cluster, UDP and API ports, time-outs) |
| `node/clock.py` | `node/clock.py` | Unchanged idea: real clock or a manual one for tests | — |
| `node/observability/logger.py` | `monitoring/logger.py` | Node, role and epoch in every line | Added the JSON log file |

The `demo` branch stays untouched as a reference.

## D4. One event queue per node (13 Dec 2026)

Network code never changes node state directly. It puts an event (peer up,
peer down, message received, timer tick) on one bounded queue, and the node
handles events one at a time. No locks, no races, and the log shows events in
the order they were handled.

## D5. Phase numbering (13 Dec 2026)

Phase N is pull request N+1 of the blueprint's weekend plan. Phase 0 is the
design docs, phase 1 is this skeleton and TCP layer, phase 2 is discovery and
heartbeats, and so on (see docs/progress.md).

## D6. Plain pip in CI instead of uv (13 Dec 2026)

`python -m pip install -e ".[dev]"` works on every laptop with no extra tool.
The `demo` branch used uv, which is one more tool for every member to learn.

## D7. A stand-in leader rule until Bully (14 Dec 2026)

The group view and the heartbeats need a leader, but the Bully election is
phase 3. Until then each node decides on its own: the leader is the highest
rank among itself and every peer it has an open TCP connection with
(`election/leader_rule.py`). Two exceptions: a peer that is still discovering
is skipped (it says so in its HELLO, or by sending DISCOVER), and a leader that
has been silent for 2 s is skipped until it talks again.

When all nodes reach each other, this picks the same node Bully would. It has
no ELECTION, ANSWER or COORDINATOR messages and no epochs, so it is not safe in
a network split. We wrote it as a separate small file so phase 3 can replace
it with `election/bully.py` without touching discovery or heartbeats.

## D8. Small protocol additions in phase 2 (14 Dec 2026)

Compared with the blueprint's message table (section 5.2):

| Message | Added field | Why |
| --- | --- | --- |
| HELLO | `discovering` | So a node that is still looking for the cluster is not picked as leader |
| DISCOVER_REPLY | `view_id`; `members` always includes the replier | The new node continues the view numbering, and can dial a replier that has no view yet |
| HEARTBEAT_ACK | `view_id`, `view_leader` | The leader resends a view a member missed, and renumbers above a view made by an earlier leader |
| GROUP_VIEW | member `status` is one of healthy, delayed, suspected, offline | The view shows the leader's judgment of every member, so every node shows the same picture |

DISCOVER is also sent over TCP to every seed, so broadcast and seeds share one
question and one answer. The leader sends HEARTBEAT to every connected peer,
not only to members, so a node that just finished discovery learns who leads.
UDP datagrams are plain JSON (one message each), checked exactly like TCP
messages.

## D9. Peer health is the leader's judgment (14 Dec 2026)

Only the leader sends heartbeats, so only the leader hears from every member.
It turns each member's silence into a status and puts it in the group view.
Backups show those statuses, and judge only the leader themselves (that is the
judgment that will start a Bully election in phase 3). Any status change is a
view change, so it gets a new view number and goes to every member.
