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
| 4 | 5 | Sequencer, reliable multicast, hold-back queue, majority commit, SQLite | NOT STARTED |
| 5 | 6 | New-leader state collection, SYNC catch-up, minority rule, failure script | NOT STARTED |
| 6 | 7 | React chat and dashboard, browser failover | NOT STARTED |
| 7 | 8 | Two-laptop run, evidence, report form | NOT STARTED |
| 8 | 9 | Release, tag v1.0 | NOT STARTED |

## Requirements touched in phase 1

| ID | Requirement | Status | Test |
| --- | --- | --- | --- |
| R1 | Independent node processes, own ports and database | TESTED (ports and processes; the database comes in phase 4) | `tests/failure/test_processes.py` |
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
| R8 | Higher-rank node takes over on rejoin, after syncing | TESTED ("syncing" = in the leader's view and epoch; chat history catch-up joins this step in phase 5) | `tests/election/test_bully_rejoin.py` |
| R9 | Epochs; messages from older epochs ignored | TESTED (epoch kept in memory; saved in SQLite from phase 4) | `tests/election/test_epochs.py` |

R10 to R21, R23, R24 and R26 are NOT STARTED.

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
