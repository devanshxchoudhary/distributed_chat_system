# Progress

Status words: NOT STARTED, IN PROGRESS, IMPLEMENTED, TESTED, VERIFIED ON
PHYSICAL MACHINES. TESTED means a passing automated test exists.

## Phases

| Phase | Blueprint PR | Builds | State |
| --- | --- | --- | --- |
| 0 | 1 | Design docs and decisions | Blueprint agreed; `docs/decisions.md` added in phase 1 |
| 1 | 2 | Skeleton, config, framing, TCP layer with HELLO, readable logs, CI | TESTED |
| 2 | 3 | UDP discovery with seed fallback, group view, heartbeats, peer health | TESTED |
| 3 | 4 | Bully election, epochs, rejoin takeover | NOT STARTED |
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

R7 to R21, R23, R24 and R26 are NOT STARTED. In particular, R7 (Bully
election) is not built: the leader is chosen by a stand-in rule until phase 3
(see decisions.md D7).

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
