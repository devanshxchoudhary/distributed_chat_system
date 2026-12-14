# Progress

Status words: NOT STARTED, IN PROGRESS, IMPLEMENTED, TESTED, VERIFIED ON
PHYSICAL MACHINES. TESTED means a passing automated test exists.

## Phases

| Phase | Blueprint PR | Builds | State |
| --- | --- | --- | --- |
| 0 | 1 | Design docs and decisions | Blueprint agreed; `docs/decisions.md` added in phase 1 |
| 1 | 2 | Skeleton, config, framing, TCP layer with HELLO, readable logs, CI | TESTED |
| 2 | 3 | UDP discovery with seed fallback, group view, heartbeats, peer health | NOT STARTED |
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

R4 to R21, R23, R24 and R26 are NOT STARTED.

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
