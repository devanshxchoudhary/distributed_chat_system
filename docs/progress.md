# Progress

Status words: NOT STARTED, IN PROGRESS, IMPLEMENTED, TESTED, VERIFIED ON
PHYSICAL MACHINES. TESTED means a passing automated test exists.

## Phases

| Phase | Blueprint PR | Builds | State |
| --- | --- | --- | --- |
| 0 | 1 | Design docs and decisions | Blueprint agreed; `docs/decisions.md` added in phase 1 |
| 1 | 2 | Skeleton, config, framing, TCP layer with HELLO, readable logs, CI | TESTED |
| 2 | 3 | UDP discovery with seed fallback, group view, heartbeats, peer health | TESTED |
| 3 | 4 | Bully election, epochs, rejoin takeover | TESTED |
| 4 | 5 | Sequencer, reliable multicast, hold-back queue, majority commit, SQLite | TESTED |
| 5 | 6 | New-leader state collection, SYNC catch-up, minority rule, failure script, React demo page | TESTED |
| 6 | 7 | React chat and dashboard, browser failover | TESTED |
| 7 | 8 | Two-laptop run, evidence, report form | NOT STARTED |
| 8 | 9 | Release, tag v1.0 | NOT STARTED |

## Requirements touched in phase 1

| ID | Requirement | Status | Test |
| --- | --- | --- | --- |
| R1 | Independent node processes, own ports and database | TESTED (own SQLite file per node since phase 4) | `tests/failure/test_processes.py`, `tests/unit/test_database.py` |
| R2 | TCP framing: partial reads, several frames, bad JSON, oversize | TESTED | `tests/unit/test_framing.py` |
| R3 | HELLO handshake, reconnect with backoff | TESTED | `tests/network/test_tcp.py` |
| R22 | Readable console logs and JSON log files | TESTED | `tests/unit/test_logger.py` |
| R25 | CI: Ruff, mypy, pytest | TESTED (runs on every pull request) | `.github/workflows/ci.yml` |

## Requirements touched in phase 2

| ID | Requirement | Status | Test |
| --- | --- | --- | --- |
| R4 | UDP broadcast discovery with TCP seed fallback | TESTED on one machine (two laptops: phase 7) | `tests/network/test_discovery.py`, `tests/failure/test_processes.py` |
| R5 | Group view with view number, kept by the leader | TESTED | `tests/unit/test_group_view.py`, `tests/network/test_discovery.py` |
| R6 | Heartbeats every 500 ms; healthy, delayed, suspected, offline | TESTED | `tests/election/test_heartbeat.py`, `tests/network/test_discovery.py` |

## Requirements touched in phase 3

| ID | Requirement | Status | Test |
| --- | --- | --- | --- |
| R7 | Bully: ELECTION, ANSWER, COORDINATOR, time-outs | TESTED on one machine (two laptops: phase 7) | `tests/election/test_bully.py`, `tests/failure/test_leader_takeover.py` |
| R8 | Higher-rank node takes over on rejoin, after syncing | TESTED ("syncing" = in the leader's view and epoch, and holding every message it has committed) | `tests/election/test_bully_rejoin.py` |
| R9 | Epochs; messages from older epochs ignored | TESTED (saved in SQLite since phase 4; MULTICAST and COMMIT are checked too) | `tests/election/test_epochs.py`, `tests/failure/test_backup_copy.py` |

## Requirements touched in phase 4

| ID | Requirement | Status | Test |
| --- | --- | --- | --- |
| R10 | Sequencer numbers each message once; duplicates rejected | TESTED | `tests/multicast/test_sequencer.py` |
| R11 | Reliable multicast: ACK, NACK, retransmission, duplicate detection | TESTED (fake network losing 20%; real TCP) | `tests/multicast/test_reliable.py` |
| R12 | Hold-back queue; delivery in number order, committed only | TESTED | `tests/multicast/test_holdback.py`, `tests/multicast/test_reliable.py` |
| R13 | Majority ACK before commit | TESTED | `tests/multicast/test_majority.py` |
| R14 | Primary-backup: every backup holds the full history | TESTED (real TCP, in one process and with three real processes) | `tests/failure/test_backup_copy.py`, `tests/failure/test_kill9.py` |
| R18 | Saved to SQLite before ACK; survives kill -9 | TESTED | `tests/multicast/test_reliable.py`, `tests/failure/test_kill9.py`, `tests/unit/test_database.py` |

## Requirements touched in phase 5

| ID | Requirement | Status | Test |
| --- | --- | --- | --- |
| R15 | New leader collects state from a majority before numbering | TESTED | `tests/failure/test_state_collection.py`, `tests/failure/test_random_crashes.py` |
| R16 | Restarted node catches up with SYNC_REQUEST | TESTED (real TCP and real processes) | `tests/failure/test_restart.py`, `tests/failure/test_simulate_failure.py` |
| R17 | Minority side delivers nothing; shows "no majority" | TESTED with a simulated split over real TCP (two laptops: phase 7) | `tests/failure/test_partition.py`, `tests/multicast/test_majority.py` |
| R23 | One command per failure scenario | TESTED | `tests/failure/test_simulate_failure.py` |

## Requirements touched in phase 6

| ID | Requirement | Status | Test |
| --- | --- | --- | --- |
| R19 | Browser chat page over native WebSocket | TESTED (Chromium) | `tests/e2e/test_chat.py`, `tests/network/test_websocket.py` |
| R20 | Browser failover and resume from the last seen number | TESTED on one machine (two laptops: phase 7) | `tests/e2e/test_failover.py`, `tests/network/test_websocket.py` |
| R21 | Dashboard from real `/status` and `/events` | TESTED (Chromium) | `tests/e2e/test_dashboard.py` |

R24 (two physical machines) and R26 (report form) are open; both belong to phase 7.

## Phase 1 report

**Acceptance checklist (blueprint):**

- [x] Fresh clone installs with one command: `python -m pip install -e ".[dev]"`
- [x] Framing tests cover partial reads, several frames, bad JSON and oversize
- [x] 3 node processes exchange HELLO
- [x] CI green

**How to check it yourself:** [running.md](running.md) (start nodes, crash and
reconnect demo) and [testing.md](testing.md) (46 automated tests and manual
checks M1 to M4).

**Known limits, on purpose for now:**

- A node gets a new uuid at every start. It is saved in SQLite from phase 4.
- Nodes find each other only through the seed list. UDP broadcast is phase 2.
- Every node's role is shown as `starting`; roles come with election in phase 3.
- A seed that refuses our HELLO (for example a different cluster name) is
  retried forever with backoff, and each refusal is logged on that seed.
- Messages other than HELLO are received and checked but not handled yet.

**What every member should be able to explain:**

1. Why TCP needs framing, and how `read_frame` survives partial reads and
   several messages in one read (`protocol/framing.py`).
2. Why each pair of nodes uses two one-way sockets, and how a node learns a
   peer's address from its HELLO and dials back (`network/connections.py`).
3. What the HELLO check refuses: wrong version, wrong cluster, sender not equal
   to node_id, our own id, and a second live node with the same id but another
   uuid.
4. How reconnect works: 0.1 s, 0.2 s, 0.4 s ... up to 2 s, with jitter.
5. Why all state changes go through one event queue (`node/node_manager.py`).

## Phase 2 report

**Acceptance checklist (blueprint):**

- [x] Node D started last finds the cluster by UDP broadcast
  (`test_node_d_started_last_finds_the_cluster_by_udp_broadcast`, in-process
  and with 4 real processes)
- [x] With broadcast off it finds it through a seed
  (`test_with_broadcast_off_node_d_finds_the_cluster_through_a_seed`)
- [x] All nodes show the same group view number (checked in every discovery test)
- [x] CI green

**What was built:**

- `network/udp_discovery.py`: DISCOVER by UDP broadcast, DISCOVER_REPLY by UDP
  unicast, several nodes sharing port 9100 on one laptop.
- DISCOVER is also sent over TCP to every seed, so the same question and answer
  work where broadcast is blocked.
- `discovery/group_view.py`: the numbered member list. The leader adds members
  on JOIN_REQUEST, copies peer health in, and sends GROUP_VIEW on every change.
- `election/heartbeat.py`: the failure detector and the 500 ms heartbeat timer.
- `election/leader_rule.py`: the stand-in leader rule (decisions.md D7).
- `node/node_manager.py`: the `discovering`, `leader` and `backup` roles.
- Start options `--no-broadcast` and `--seed`; node-d's config has no seeds.

**Known limits, on purpose for now:**

- No Bully election yet. The leader is the highest rank a node can reach.
  There are no epochs, and during a network split both sides can have a
  leader. Phase 3 replaces this.
- A higher-rank node takes over as soon as it has finished discovery. From
  phase 3 on it will first sync its history.
- When several nodes start at the same moment, they may each lead for a few
  milliseconds before agreeing.
- A crashed member stays in the view as `offline` forever; removing it is a
  manual step that does not exist yet.
- Discovery has only been tried on one machine. Two laptops come in phase 7.
- A node still gets a new uuid at every start (SQLite comes in phase 4).

**What every member should be able to explain:**

1. Why discovery needs UDP broadcast (no addresses known), and why we still
   keep TCP seeds (eduroam blocks broadcast).
2. Why DISCOVER is sent from a second UDP socket with its own port (replies
   must reach only the asker, not every node sharing port 9100), and why it is
   repeated every second (UDP can lose it silently).
3. What a group view is, who may change it (only the leader), and why the view
   number only grows (a new leader numbers above every view it has seen; a
   member reports its view number in HEARTBEAT_ACK).
4. The four peer states and their time-outs, and why `suspected` is not proof
   of a crash (the frozen-node demo).
5. Why crashed members stay in the view (the majority must not shrink by itself).
6. What the stand-in leader rule is, and what Bully in phase 3 adds.

## Phase 3 report

**Acceptance checklist (blueprint, PR 4):**

- [x] Killing the leader gives a new Bully leader within 5 s in 20 of 20 runs.
  `python scripts/failover_trial.py --runs 20` on 14 Dec 2026: 20 of 20 runs,
  node-b (the highest rank still alive) every time, 2.98 s to 3.05 s, mean
  2.99 s ([evidence/phase3-failover-20-runs.txt](evidence/phase3-failover-20-runs.txt)).
  CI runs the same check once (`tests/failure/test_leader_takeover.py`).
- [x] A restarted higher-rank node takes over only after syncing
  (`tests/election/test_bully_rejoin.py` checks the order: follow, in sync,
  then leader; manual check M9).
- [x] Old-epoch messages are ignored (`tests/election/test_epochs.py`, manual check M8).
- [x] CI green: ruff, mypy, 98 tests. The full suite passed 5 times in a row
  before merging.

**What was built:**

- `election/bully.py`: the Bully algorithm of lecture 12 in one class with no
  sockets: ELECTION to every higher rank, ANSWER, a 1 s ANSWER time-out, a 3 s
  COORDINATOR time-out, the winner's COORDINATOR, and epoch numbers compared
  as `(epoch, rank)`.
- `node/node_manager.py`: the six node states of blueprint section 6
  (discovering, syncing, backup, electing, waiting, leader), worked out in one
  `role` property. An election starts when the leader is silent for 2 s, when
  discovery finds no leader, and when a node has synced with a lower-ranked
  leader. COORDINATOR, HEARTBEAT and GROUP_VIEW from an older epoch are
  dropped and logged once.
- Messages: ELECTION, ANSWER and COORDINATOR payloads (each carries the
  sender's rank); HEARTBEAT now carries the leader's rank too.
- Config: `election_answer_ms` (1000) and `coordinator_wait_ms` (3000).
- `scripts/failover_trial.py`: kills the leader N times and times the failover.
- The stand-in leader rule (`election/leader_rule.py`, decisions.md D7) is deleted.

**Bugs found by testing and fixed before merging** (decisions.md D10):

1. The first 20-run trial had one run where node-a won although node-b was
   alive, because node-a still had node-b on a "still discovering" list from
   start-up and sent it no ELECTION. The list is gone, and a lower rank's
   COORDINATOR can no longer stop a higher node's running election.
2. The manual demo showed a takeover election ignoring the old leader's
   HEARTBEATs, so the leader marked the node `delayed`. Fixed.
3. The freeze demo showed a stale ELECTION making a still-syncing node start
   its takeover too early. A syncing node now only answers.

**Known limits, on purpose for now:**

- Bully's known weakness (lecture 12): during a network split each side
  elects its own leader. Epochs make the newer leader win after the split
  heals, but nothing stops both sides from acting during the split. The
  majority rule that stops the small side from delivering messages comes with
  the messages themselves in phases 4 and 5.
- "In sync" means only "same epoch, and in the leader's group view", because
  there is no chat history yet. Phase 5 adds the history catch-up to the same
  step.
- The epoch is kept in memory. A restarted node learns the current epoch from
  the cluster before it can win (decisions.md D11); saving it comes with
  SQLite in phase 4.
- Nodes must have different ranks; two nodes with the same rank are not
  detected.
- Start-up still waits the full 3 s of discovery when nobody is running yet,
  so the first leader appears after about 4 s.
- Only tried on one machine; two laptops come in phase 7.

**What every member should be able to explain:**

1. The three Bully messages and the two time-outs (1 s for ANSWER, 3 s for
   COORDINATOR), and why the highest rank alive always wins
   (`election/bully.py`, top of the file).
2. Why a failover takes about 3 s: 2 s until the leader is suspected, plus 1 s
   in which nobody higher answers.
3. What an epoch is, why a new leader takes "highest seen + 1", why we compare
   `(epoch, rank)`, and which messages are dropped when their epoch is old.
4. Why a returning higher node first follows the current leader and syncs, and
   only then takes over (it must not lead with an old history), and where that
   happens in the code (`_sync_tick` in `node/node_manager.py`).
5. Why only COORDINATOR ends a running election, not HEARTBEAT, and why a
   lower rank's COORDINATOR cannot stop it.
6. What Bully cannot do: a network split gives two leaders. What we will add
   against it in phases 4 and 5 (majority acknowledgement).

## Phase 4 report

**Acceptance checklist (blueprint, PR 5):**

- [x] 3 senders x 100 messages on a fake network that drops 20% of messages:
  every node delivers the same sequence, with no gaps or duplicates
  (`tests/multicast/test_reliable.py`, 5 random seeds in the suite; we also ran
  seeds 1 to 20 by hand on 14 Dec 2026, all 20 passed, each needing 7 to 10
  fake seconds, about 1,000 retransmissions and 15 to 19 NACKs).
- [x] The same with real processes and real TCP: `python scripts/order_check.py`
  (300 messages, all three SQLite files identical) and with
  `--kill node-a` / `--kill node-b` (kill -9 of a backup in the middle of the
  traffic). 3 runs of each on 14 Dec 2026, all ok in about 5 s.
- [x] CI: ruff, mypy, 144 tests. The full suite passed several times in a row
  before the pull request (see the PR for the CI result).

**What was built:**

- `storage/database.py`: one SQLite file per node (`db_path` in the TOML
  file), WAL mode and `synchronous=FULL`, tables `schema_version`,
  `node_state` and `messages` (decisions.md D13, D14). The node's uuid and the
  highest epoch it has seen are saved there, so both survive a restart.
- `messaging/sequencer.py`: the leader numbers messages 1, 2, 3 ... and
  answers a duplicate `message_id` with its old number.
- `messaging/holdback.py`: the hold-back queue (store in any order, deliver
  committed messages in number order, find gaps).
- `messaging/reliable_multicast.py`: the leader's ACK bookkeeping and
  retransmission after 1 s.
- `messaging/outbox.py`: a typed message is resent to the leader until it is
  acknowledged.
- `replication/primary_backup.py`: the whole flow (CLIENT_FORWARD,
  CLIENT_ACK, MULTICAST, ACK, NACK, COMMIT) and the majority commit, with no
  sockets (D15).
- Messages: the six payloads above; HEARTBEAT now carries `committed_seq` and
  HEARTBEAT_ACK `stored_seq`, so lost COMMITs and ACKs are repaired.
- `node/node_manager.py`: routes the six messages after the epoch checks,
  prints `numbered #N` and `DELIVER #N`, and a syncing node is only in sync
  once it holds the leader's committed history (D16).
- `--chat USERNAME`: type chat messages in a node's terminal (D17).
- `scripts/order_check.py`: 3 real processes, 300 messages, optional kill -9.
- Config: `timeouts.retransmit_ms` (1000).

**Bugs found by testing and fixed before the pull request:**

1. Two existing TCP tests used ACK as a dummy message without a payload. ACK
   now has a checked payload, so they were dropped as invalid; the tests now
   send real ACK payloads.
2. The manual leader-crash demo showed that a restarted highest-rank node
   could take over before it had fetched the messages it missed, and would
   then number new messages with numbers that were already used. The
   `syncing` step now waits for the committed history (D16), and
   `tests/failure/test_backup_copy.py` checks it.

**Known limits at the end of phase 4 (phase 5 has fixed the first three):**

- **A new leader trusts its own database.** It numbers on from the highest
  number it holds and does not ask the others first (STATE_QUERY is phase 5).
  If the old leader crashed right after a message reached only one backup,
  and that backup is not the new leader, the message can be lost or its
  number given to another message. The member then logs a conflict and keeps
  its own copy. It needs the leader to crash after a MULTICAST reached one
  backup but before it reached the next leader; our demos and tests did not
  hit it.
- **The small side of a network split still numbers messages.** It cannot
  commit or deliver them (no majority), but the leader does not stop numbering
  and the messages wait without a "no majority" answer. Phase 5 adds that rule
  and the 2 + 1 partition test over real TCP.
- A restarted or late node catches up with NACK, 200 messages per request.
  Phase 5 adds SYNC_REQUEST for this.
- A message typed on a node that crashes before the leader acknowledged it is
  lost: the outbox is only in memory. (Since phase 6 the browser keeps it and sends it
  again through another node.)
- Total order only: two messages from the same user can be numbered in a
  different order than typed if the first one's CLIENT_FORWARD is lost and
  resent (FIFO order per sender is not promised).
- Members that crashed stay in the group view, so they count in the majority
  (on purpose, blueprint section 7). A node started alone is a group of one
  and delivers at once.
- Only tried on one machine; two laptops come in phase 7.

**What every member should be able to explain:**

1. The life of one message: CLIENT_FORWARD, number, save, MULTICAST, save,
   ACK, majority, COMMIT, DELIVER (`replication/primary_backup.py`, top of the
   file), and where the sequencer is (the leader).
2. Why every node shows the same order: one sequencer numbers everything, and
   the hold-back queue delivers strictly by number (lecture 10).
3. The four repair mechanisms: ACK with `stored_seq`, retransmission after
   1 s, NACK on a gap, duplicate detection by number and by `message_id`.
   Which one repairs a lost MULTICAST, a lost ACK, a lost COMMIT and a lost
   CLIENT_FORWARD.
4. Why "committed" needs a majority, how `committed_up_to` works (sort the
   stored numbers, take position "majority"), and why crashed members still
   count.
5. Why a node writes to SQLite before it sends ACK, and what WAL and
   `synchronous=FULL` do (R18). What is in each table.
6. What a new leader does not do yet (state collection, phase 5), and why
   that matters only when a leader crashes in the middle of a message.

## Phase 5 report

**Acceptance checklist (blueprint, PR 6):**

- [x] kill -9 the leader mid-burst: no committed message lost
  (`simulate_failure.py leader-crash`, also in CI; the stricter random version is
  `tests/failure/test_random_crashes.py`).
- [x] 2 + 1 partition over real TCP: the single node delivers nothing and shows
  "no majority" (`tests/failure/test_partition.py`, `simulate_failure.py partition`).
  The split is simulated inside the nodes, not by a real cable.
- [x] ruff, mypy and 196 tests pass (see the pull request for the CI result).

**What was built** (how it works: [recovery.md](recovery.md)):

- `replication/recovery.py`: merging the STATE_REPORTs of a majority into one history.
- `replication/primary_backup.py`: a new leader collects state first; SYNC_REQUEST and
  SYNC_RESPONSE; a leader without a majority for 2 s stops numbering; only
  confirmed messages count after a leader change.
- `storage/database.py`: each message has a stamp (epoch and rank of the leader that
  sent it); the group view and the last leader are saved. Phase 4 databases are upgraded.
- `messaging/outbox.py`: a typed message is kept until it is delivered, not only until it is numbered.
- `election/bully.py`: after a restart, a node refuses leaders older than its last one.
- `api/server.py`: a small HTTP API on each node.
- `scripts/simulate_failure.py`, `scripts/demo.py`, `web/`: the failure scenarios
  as commands, and as a React page.

**Bugs found by testing and fixed before the pull request:**

1. A leader that restarted within 2 s was told by the others that it still leads, and
   believed it without an election. It now ignores that answer and is elected again.
2. A restarted node could wait forever: its leader held an election and it
   answered, but left the election to others because it was still syncing. It now
   takes part when its own leader asks.
3. A new leader did not show a recovered message if it already knew that number
   to be committed, until the next message came.

The random crash test found all three. The third and second needed over 300 random runs.

**Known limits:**

- **A brand-new node that starts cut off forms its own group of one** and delivers
  alone, because nobody has told it about the others. If it meets the others later,
  the two histories conflict: this is logged and not merged. A node that has once been
  in a group remembers it, so this only concerns the very first start.
- A message typed on a node that crashes before the message is delivered can be lost:
  the outbox is only in memory. (Since phase 6 the browser keeps it. It is still true for
  messages typed with `--chat`.)
- The network split is simulated on one machine. Two laptops come in phase 7.
- During a split both sides still elect a leader (Bully's known weakness). Only
  the side with a majority can use it.
- After a node was alone for a while, its higher epoch makes the others hold one more
  election when it returns. New messages wait a few seconds; nothing is lost.
- In a group of two, no crash is tolerated: a majority of two is two.
- The HTTP API has no login. It is meant for a network you trust.

**What every member should be able to explain:**

1. Why a new leader must not trust its own database, and why reports from a majority are enough.
2. What a stamp is, and why the newer one wins when two reports disagree.
3. Why a message left over from an older leader does not count until the new leader sends it again.
4. What happens on each side of a 2 + 1 split, and why two leaders are not a disaster.
5. Why a node saves the group's members and its last leader on disk.
6. When SYNC_REQUEST is used and when NACK.

## Phase 6 report

**Acceptance checklist (blueprint, PR 7):**

- [x] Two browsers see the same order (`tests/e2e/test_chat.py`).
- [x] Killing their node moves them to another without losing or repeating messages
  (`tests/e2e/test_failover.py`: kill -9 of a backup and of the leader, in the middle of 40 messages).
- [x] The dashboard shows the crash in red within 2 s (`tests/e2e/test_dashboard.py`).
- [x] ruff, mypy and 218 tests pass (see the pull request for the CI result).

**What was built** (how it works: [web.md](web.md)):

- `api/websocket.py`: the chat WebSocket. A session sends "every delivered message after the last
  number", so missed and new messages take the same path.
- `api/status.py`, `api/origins.py`: `/status` and `/events` for the dashboard, and the check
  which pages may connect.
- `web/src/`: the chat page, the dashboard, and `lib/chatClient.js`, which moves a browser to
  another node. The demo page is now in `web/src/lab/` and has a fourth guided demo.
- HEARTBEAT and HEARTBEAT_ACK carry the names of the online users (only for display).
- The event list is filled by the logger, so dashboard and console use the same words.
- `tests/e2e/`: the first automated tests with a real browser, also in CI.

**Bugs found and fixed before the pull request:**

1. If the browser's first node was also the last in the list and died, the page tried that dead node
   forever. The test that kills the leader found it.
2. Found while writing the resend rule: a message sent again to a node that had already delivered it would have stayed in that
   node's outbox for good. The node now answers `duplicate` at once.
3. The test scripts sometimes picked a port that another connection took a moment later, so a node
   could not start. They now use ports below the range for outgoing connections.

**Changed from the blueprint** (decisions.md D24 to D26): no `client_sessions` table, storage per tab,
and a CLIENT_ACK does not end the waiting.

**Known limits:** see the list at the end of [web.md](web.md). The most important ones: a page can only be
*opened* from a node that is alive, there is no login, and only Chromium has been tested.

**What every member should be able to explain:**

1. Why browsers use a WebSocket to one node, while the nodes use our own protocol.
2. The three rules that let a browser change nodes without losing or repeating a message.
3. Why a CLIENT_ACK is not enough for the browser to forget a message.
4. How the page notices a crash, and how it notices a frozen node.
5. Why the dashboard asks every node, and not only the leader.
6. What React, FastAPI and Uvicorn do here, and that none of them does any distributed work.
