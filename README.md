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
source .venv/bin/activate          # Windows: .venv\Scripts\activate
python -m pip install -e ".[dev]"  # the one install command

python scripts/start_cluster.py node-a node-b node-c   # three nodes, Ctrl+C stops them
# or one node per terminal:
python scripts/start_node.py config/node-a.toml
```

You should see lines like:

```
20:35:30 INFO  [node-a starting epoch 0] HELLO accepted from node-b (rank 2, 127.0.0.1:9002)
```

Each node also writes a JSON log to `data/logs/<node>.jsonl`.

## Checks (the same as CI)

```bash
ruff check .
ruff format --check .
mypy src
pytest -v
```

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
| `docs/` | Decisions and progress |

The full design (architecture, protocol, algorithms, plan) is in our team
blueprint. Decisions that shape the code are in [docs/decisions.md](docs/decisions.md).
