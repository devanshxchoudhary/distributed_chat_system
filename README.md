# Distributed Chat System

A group chat that runs on several independent Python server nodes. The nodes
find each other, elect a leader, put every message in one total order, copy it
to every node, and keep working when a node crashes. It is our project for the
University of Stuttgart Distributed Systems course.

All distributed algorithms are written by us: our own TCP and UDP sockets,
Bully election, heartbeats, sequencer-based total ordering, reliable multicast
with ACK and NACK, and primary-backup replication. No Raft, no Paxos, no
middleware that already solves a requirement.

## Status

Phases 1 and 2 are done. Nodes find each other by UDP broadcast (or through
TCP seeds where broadcast is blocked), connect over our own TCP protocol, agree
on a leader and a numbered group view, and send heartbeats that mark each peer
healthy, delayed, suspected or offline. The Bully election (phase 3), chat
messages and the database are not built yet; until phase 3 a simple stand-in
rule picks the leader. See [docs/progress.md](docs/progress.md) for every
requirement and its status.

## Quick start

Needs Python 3.12 or newer.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"  # the one install command

python scripts/start_cluster.py node-a node-b node-c   # three nodes, Ctrl+C stops them
```

After about 3 seconds all three print the same `group view N` line with
leader node-c. Then start `python scripts/start_node.py config/node-d.toml`
in another terminal: it has no seeds and finds the others by UDP broadcast.
Full steps, expected output and the crash and freeze demos:
[docs/running.md](docs/running.md).

## Tests (the same four checks as CI)

```bash
ruff check .
ruff format --check .
mypy src
pytest -v          # 74 tests, about 12 seconds
```

What every test checks, and the manual demo checks: [docs/testing.md](docs/testing.md).

## Documentation

| File | What it says |
| --- | --- |
| [docs/running.md](docs/running.md) | Setup, starting nodes, manual demo, logs, config fields |
| [docs/testing.md](docs/testing.md) | How to run the tests, what each one checks, manual checks |
| [docs/progress.md](docs/progress.md) | Status of every phase and requirement |
| [docs/decisions.md](docs/decisions.md) | Design decisions and why we made them |

Rule: every phase updates these files, and they only describe what is
actually built.

## Where things are

| Folder | What it holds |
| --- | --- |
| `config/` | One TOML file per node: id, rank, addresses, ports, seeds, time-outs |
| `src/dchat/protocol/` | Framing (4-byte length + JSON), message envelope, validation |
| `src/dchat/network/` | Our own TCP server, outbound links with reconnect, HELLO checks, UDP discovery |
| `src/dchat/discovery/` | The group view (numbered member list) |
| `src/dchat/election/` | Heartbeat failure detector, stand-in leader rule (Bully comes in phase 3) |
| `src/dchat/node/` | Config loading, clock, the node manager (event queue; discovering, leader and backup roles) |
| `src/dchat/monitoring/` | Console and JSON logs, in-memory event list |
| `scripts/` | Start one node or a local cluster |
| `tests/` | `unit/`, `election/`, `network/`, `failure/`, and shared `support/` helpers |
| `docs/` | Running, testing, progress, decisions |

The full design (architecture, protocol, algorithms, plan) is in our team
blueprint. Decisions that shape the code are in [docs/decisions.md](docs/decisions.md).
