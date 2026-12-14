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

Phase 1 is done: project skeleton, config files, TCP framing, our own TCP layer
with the HELLO handshake and reconnect, readable logs and CI. Nodes connect and
greet each other; they do not elect a leader or carry chat messages yet. See
[docs/progress.md](docs/progress.md) for every requirement and its status.

## Quick start

Needs Python 3.12 or newer.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"  # the one install command

python scripts/start_cluster.py node-a node-b node-c   # three nodes, Ctrl+C stops them
```

Each node prints `HELLO accepted from ...` for the other two. Full steps,
expected output and a crash-and-reconnect demo: [docs/running.md](docs/running.md).

## Tests (the same four checks as CI)

```bash
ruff check .
ruff format --check .
mypy src
pytest -v          # 46 tests, about one second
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
| `src/dchat/network/` | Our own TCP server, outbound links with reconnect, HELLO checks |
| `src/dchat/node/` | Config loading, clock, the node manager (start, event queue, stop) |
| `src/dchat/monitoring/` | Console and JSON logs, in-memory event list |
| `scripts/` | Start one node or a local cluster |
| `tests/` | `unit/`, `network/`, `failure/`, and shared `support/` helpers |
| `docs/` | Running, testing, progress, decisions |

The full design (architecture, protocol, algorithms, plan) is in our team
blueprint. Decisions that shape the code are in [docs/decisions.md](docs/decisions.md).
