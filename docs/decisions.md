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

## D7. A stand-in leader rule until Bully (14 Dec 2026; replaced in phase 3)

**Replaced on 14 Dec 2026 by the Bully election (D10).** `election/leader_rule.py`
is deleted. The text below explains what phase 2 did.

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

## D10. Bully election as one small class with no sockets (14 Dec 2026)

`election/bully.py` holds the whole algorithm of lecture 12: ELECTION to every
higher rank, ANSWER back, a 1 s wait for an ANSWER, a 3 s wait for
COORDINATOR, and the winner's COORDINATOR. It gets a `send` function, a
`peers` function and the time from the node manager, and touches no socket or
clock. So the tests run whole elections on an in-memory network
(`tests/support/fake_bully_net.py`) with a fake clock, and the same class runs
in the real node.

When an election starts (blueprint section 6):

- a backup or syncing node has heard nothing from its leader for 2 s
  (`leader_timeout_ms`; any message counts, not only HEARTBEAT);
- discovery finished and nobody named a leader;
- a node has just synced with a leader of lower rank (D12).

Rules we added, each because a test or a trial showed it was needed:

- **A live leader that gets ELECTION** answers ANSWER and sends COORDINATOR
  again to the asker, so no new epoch is created (blueprint section 6, Leader row).
- **Only COORDINATOR ends a running election, not a HEARTBEAT.** The lecture's
  election always runs to the end. If a HEARTBEAT ended it, a higher node that
  started a takeover election would stop as soon as the old leader's next
  heartbeat came in.
- **A lower rank's COORDINATOR does not stop our running election.** The
  20-run failover trial found one run where node-a won alone (it had not sent
  ELECTION to node-b) and its COORDINATOR stopped node-b's election. Now node-b
  ignores it, wins with an epoch above the one it just saw, and node-a follows.
- **ELECTION goes to every connected higher rank,** including one that is
  still discovering. A discovering node is alive, so it answers ANSWER, and
  when its discovery ends it either follows the leader it found or holds its
  own election. In phase 2 we kept a list of "still discovering" peers, but a
  peer could stay on that list forever (that was the cause of the run above),
  so it is gone. The HELLO field `discovering` is still sent, for information.
- **A syncing node answers ELECTION but does not start its own election.**
  The freeze demo showed a stale ELECTION (sent while the node was frozen)
  making it start its takeover before it was in sync. If its leader really is
  gone, its own 2 s leader time-out starts the election instead.

## D11. Epochs are compared together with the leader's rank (14 Dec 2026)

A winner takes the highest epoch it has ever seen plus one, and every message
carries the sender's epoch in its envelope. Two leaders cut off from each
other can still pick the same number, so "newer" means a higher pair
`(epoch, leader rank)`, as the blueprint says in section 7.2. The epoch
decides; the rank only breaks a tie.

What is checked against the epoch (R9):

| Message | Older than the leader we follow | Newer |
| --- | --- | --- |
| COORDINATOR | ignored, logged `old epoch` | we follow the sender |
| HEARTBEAT | ignored, logged `old epoch` | we follow the sender (we missed its COORDINATOR) |
| GROUP_VIEW | ignored, logged `old epoch` | only accepted from our leader in our epoch |
| HEARTBEAT_ACK (to a leader) | ignored | — |

The "old epoch" warning is logged once per old leader and epoch, so a deposed
leader that keeps sending does not flood the log; `old_epoch_ignored` counts
every dropped message. HEARTBEAT now also carries the leader's `rank`, so an
unexpected HEARTBEAT can be judged like a COORDINATOR. COORDINATOR carries only
`rank`: the leader is the sender and the new epoch is the envelope's epoch.

**Known limit:** the epoch is kept in memory only. A restarted node starts at
0 and learns the current epoch from DISCOVER_REPLY, COORDINATOR or HEARTBEAT
before it can win, so it always picks a newer one in a connected cluster.
Saving the epoch in SQLite comes with the database in phase 4.

## D12. "Take over only after syncing" in phase 3 means: be in the leader's view (14 Dec 2026)

A node that follows a leader of lower rank (it restarted, it joined late, or
it was a deposed leader) is in state `syncing`. It sends JOIN_REQUEST until the
leader's GROUP_VIEW of the current epoch includes it. Then it is in sync and
starts an election, which it wins because it outranks the leader. It never
starts that takeover election before.

There is no chat history yet, so in phase 3 being in sync only means "same
epoch, same view". Phase 5 adds catching up on missed messages to the same
`syncing` step, so the takeover will then also wait for the history.

The node's `role` is now worked out in one place from four facts (still
discovering? election phase? are we the leader? are we in sync?), so the six
states of the blueprint can never disagree with each other.

## D13. SQLite through Python's own `sqlite3` module (14 Dec 2026)

The master spec lists `aiosqlite`. We use the `sqlite3` module that comes with
Python instead: one dependency less, and nothing to install. Each write is one
small row, and with `synchronous=FULL` the node has to wait for the disk before
it may send an ACK anyway (R18). Because a node handles one event at a time
(D4), a short blocking write cannot cause a race. If writes ever slow the event
loop down noticeably, moving them to a thread is a local change in
`storage/database.py`.

Settings: `journal_mode=WAL` (a crash in the middle of a write never corrupts
the file) and `synchronous=FULL` (a commit is on disk when it returns).

## D14. Three tables now instead of the blueprint's five (14 Dec 2026)

The blueprint's schema (section 8) has `schema_version`, `node_state`,
`messages`, `group_view` and `client_sessions`. Phase 4 creates the first
three, which is what phase 4 needs:

| Table | Phase 4 holds | Change from the blueprint |
| --- | --- | --- |
| `schema_version` | 1 | — |
| `node_state` | uuid, highest epoch seen, `committed_seq`, `delivered_seq` | The epoch is one number. The leader's rank (the tie-breaker of D11) is known from the messages, so it is not saved. `leader_id` and `view_id` are not saved: a restarted node learns both from the cluster |
| `messages` | seq, epoch, message_id (UNIQUE), client_id, username, content, client_ts | No `committed` column: a message is committed when `seq <= node_state.committed_seq`, one fact in one place |

`group_view` is not saved, because the leader owns the view and every node
gets it again by GROUP_VIEW after a restart. `client_sessions` belongs to the
browsers (phase 6).

## D15. The chat algorithms as one socket-free class (14 Dec 2026)

Like the Bully election (D10), all of phase 4 is code with no sockets and no
clock: `replication/primary_backup.py` (`Replicator`) plus four small helpers
in `messaging/` (sequencer, hold-back queue, ACK bookkeeping, outbox). The node
manager only checks the epoch of each message and hands it over. So the
acceptance test runs the same code on an in-memory network that loses 20% of
all messages and shuffles them (`tests/support/fake_chat_net.py`).

Choices inside it, each to keep the algorithm short and explainable:

- **ACK carries `stored_seq`**, "I have 1..N with no gap", as well as the
  number it acknowledges. HEARTBEAT_ACK carries the same number. So a lost ACK
  is repaired by the next one, and the leader needs one number per member
  instead of a table of who has which message.
- **Commit = the majority's prefix.** Sort the members' `stored_seq` (the
  leader's own included) from high to low; the value at position "majority"
  is committed. A message is committed only together with every number below
  it, so delivery in number order never waits for a commit.
- **Retransmission:** a member that is behind and made no progress for 1 s
  (`retransmit_ms`) gets up to 100 messages again. A NACK is answered at once.
  A member that has not reported its `stored_seq` yet gets no retransmission
  until its first ACK or HEARTBEAT_ACK, so a new leader does not flood anyone.
- **Duplicates:** the leader checks `message_id` (UNIQUE in SQLite); a member
  that gets a number it holds keeps one copy and ACKs again, so the leader
  stops resending.
- **Outbox:** the node a message was typed on resends CLIENT_FORWARD every
  second until CLIENT_ACK, and at once when it follows a new leader.
- **Replacing a message:** a member replaces a stored message only if it is
  uncommitted and the new one comes from a newer epoch, in one transaction.
  Anything else is logged as a conflict and kept; phase 5 makes conflicts
  impossible by collecting state before a new leader numbers anything.

## D16. "In sync" now also means "holds the committed history" (14 Dec 2026)

D12 said phase 5 would add the chat history to the `syncing` step. A small
part of that is in phase 4 already, because without it the rejoin takeover
(R8) could make a node with an old history the sequencer: a syncing node only
counts as in sync once its leader has told it the committed number (COMMIT or
HEARTBEAT) and it holds every message up to that number. It fetches what it
misses with the ordinary NACK of reliable multicast. Phase 5 adds
SYNC_REQUEST (batches of 200) and the new leader's STATE_QUERY.

## D17. Chat from the terminal until the browser page exists (14 Dec 2026)

Phase 4 has no web page, but the team must be able to demo and debug chat
messages. `--chat USERNAME` makes the node read lines from its terminal and
send each one as a chat message. Each line becomes a `ChatInput` event on the
node's queue, like a network message, so it goes through the same one-at-a-
time path the browser will use in phase 6. `scripts/order_check.py` uses the
same option to send 300 messages through three real processes.

## D18. Every stored message carries a stamp (28 Dec 2026)

The stamp is `(epoch, rank)` of the leader that last sent us the message. It has two uses:

- a new leader that gets two different messages under one number keeps the one with
  the newer stamp;
- after a leader change, a node counts a message as "I have it" only if it is committed
  or has the present leader's stamp. A new leader therefore sends uncommitted
  messages again under its own stamp, with their old numbers.

Without the second rule, a leftover message of a dead leader could be counted towards the
majority of a *different* message with the same number. Our random crash test fails in 133
of 150 runs without it. The blueprint planned the pair (section 8); D14 had left the rank out.

## D19. The group view and the last leader are saved (28 Dec 2026)

This changes D14, which did not save them. Two things go wrong otherwise:

- A node that restarts alone would think it is a group of one, and one of one is a
  majority. With the saved members it knows it is one of three, and waits.
- A node could report its state to a new leader, restart, forget that, and then help
  the old leader. Now it refuses any leader older than the last one it followed.

If the old leader is the only one it can reach, that leader is told about the newer epoch
and has to win again above it.

## D20. State collection asks everybody but needs only a majority (28 Dec 2026)

STATE_QUERY goes to every connected node, not only to members of the view. The leader
goes on when all of them have answered, or after 1 s with answers from a majority. Each
report also names the members its sender knows, and the leader adds them. The group
can only grow this way, so the majority never shrinks by accident.

STATE_REPORT contains the messages themselves (blueprint: only the numbers, messages on
request). That saves one round trip. Long reports come in batches, like SYNC_RESPONSE: at
most 200 messages and 500 kB, so a frame never reaches the 1 MiB limit.

## D21. A message stays in the outbox until it is delivered (28 Dec 2026)

In phase 4 the sender forgot a message once the leader had numbered it. If the leader then
crashed before a majority had it, the message was gone. Now CLIENT_ACK only stops the resending.
The sender keeps the message until it is delivered on its own node, and sends it to every new
leader. The unchanged `message_id` makes sure it is numbered only once.

## D22. A network split is simulated inside the nodes (28 Dec 2026)

`Connections.cut` is a set of node names. Everything to and from them is thrown away, while
the TCP connections stay open. It works the same on Windows, macOS and Linux and needs no
administrator rights, unlike firewall rules. Only heartbeats can notice it, as with a pulled
cable. It can only be used when a node is started with `--allow-fault-commands`.

## D23. A React demo page already in phase 5 (28 Dec 2026)

React is the team's choice for all web pages; the master spec's "no React" no longer
applies, and Node.js is only the build tool. The built page is committed (`web/dist`), so
demo machines need only Python.

The demo page is separate from the chat page of phase 6. `scripts/demo.py` starts
and kills the node processes, which a node could not do for itself, and passes on what the
nodes' HTTP API reports. The page and the script do no distributed work. FastAPI and
Uvicorn, planned for phase 6, are therefore already used by `api/server.py`.

## D24. The browser remembers its place, not the node (29 Dec 2026)

The blueprint's fifth table, `client_sessions`, is not built. It would have stored the last number each
browser saw, on the node the browser is connected to. But that number is needed exactly when this
node is dead. So the browser keeps it and says it in CLIENT_HELLO, and any node can go on from there.

The page keeps name, waiting messages and known nodes in `sessionStorage`, not in `localStorage` as
planned. It belongs to one tab, so two tabs can be two users in a demo on one laptop. After a reload the page
asks for the history from number 1, because the messages themselves are not stored in the browser.

## D25. A browser waits for the delivery, not for the CLIENT_ACK (29 Dec 2026)

The blueprint lets the browser resend "unacknowledged" messages. An acknowledged message can still be
lost if the leader crashes before a majority has it (the same reason as in D21). So the browser
keeps every message until MESSAGE_DELIVER brings it back.

A node without a majority does not send its browsers away. It says `no_majority`, and the user may move by hand.
During an election every node is without a majority for a moment, so moving at once would only cause unrest.

## D26. The dashboard asks every node directly (29 Dec 2026)

It would be simpler to ask one node for everything. But then the picture would be that node's opinion, and
it would be gone together with that node. For this a page from one node must be allowed to read from
another, so each node checks the `Origin` header against the nodes in its group view.

## D27. A small library for the WebSocket, and Playwright for tests (29 Dec 2026)

Uvicorn needs the `websockets` package to speak the browser's WebSocket protocol. It is used between browser
and node only. The nodes still use nothing but our own TCP and UDP code. Playwright, which controls the browser in
`tests/e2e`, is an optional install and is never needed to run the project.
