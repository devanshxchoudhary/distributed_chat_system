# Distributed Chat System

Group 52 project for the **Distributed Systems** course at the University of
Stuttgart, winter semester 2026/27.

Team: Keshav Sharma, Devansh Choudhary, Dhanush Thalur Ravi.

## What it is

A group chat that does not depend on one server. Three to five server nodes
run as separate programs, on one laptop or on several. When the project is
finished:

- the nodes find each other on the network by themselves;
- they elect one leader with the **Bully algorithm**;
- the leader acts as a **sequencer**: it gives every chat message a number, so
  every user sees the messages in the same order;
- every message is copied to the other nodes (**primary-backup replication**
  with **reliable multicast**, ACK and NACK);
- if a node or the leader crashes, the others notice through missed
  **heartbeats**, elect a new leader and carry on. A node that comes back
  fetches the messages it missed.

Users will chat through a React web page connected to any node.

We write all distributed algorithms ourselves, on plain TCP and UDP sockets.
We use no Raft, no Paxos and no library that already solves these problems.

## Current status

**Phase 1 of 8 is done.** Right now the nodes start, connect to each other
over our own TCP protocol, greet each other with a HELLO message, and
reconnect when a node restarts. There is **no** leader election, chat
messaging, database or web page yet.

| Phase | What it builds | State |
| --- | --- | --- |
| 0 | Design and decisions | Done |
| 1 | Project skeleton, config files, TCP framing, TCP connections with HELLO, logs, CI | **Done and tested (46 tests)** |
| 2 | UDP discovery, group view, heartbeats, failure detection | Not started |
| 3 | Bully leader election | Not started |
| 4 | Sequencer, reliable multicast, total order, SQLite storage | Not started |
| 5 | Crash recovery and catch-up of missed messages | Not started |
| 6 | React chat page and node dashboard | Not started |
| 7 | Run on two laptops, collect evidence, report form | Not started |
| 8 | Final release | Not started |

Every requirement and its status: [docs/progress.md](docs/progress.md).

## How phase 1 works, in short

```
 node-a (rank 1)          node-b (rank 2)          node-c (rank 3)
   :9001  <──── TCP ────>   :9002  <──── TCP ────>   :9003
     ^                                                 ^
     └──────────────────────── TCP ────────────────────┘
```

- Each node reads its own config file in `config/` (name, rank, port, and the
  addresses of the other nodes, called *seeds*).
- At start it dials every seed. The first message on each connection is a
  **HELLO** with the node's name, rank and cluster name. A HELLO from a wrong
  cluster, a fake name or a duplicate node is refused.
- Every message is JSON with a 4-byte length in front (**framing**), because
  TCP is a stream of bytes and has no message borders of its own.
- If a peer disappears, the node retries the connection, waiting 0.1 s, 0.2 s,
  0.4 s and so on, at most 2 s between tries.
- Inside a node, network code only puts events on one queue, and the node
  handles them one at a time. That way there are no race conditions.

## Run it

Needs Python 3.12 or newer.

```bash
git clone https://github.com/devanshxchoudhary/distributed_chat_system.git
cd distributed_chat_system
python -m venv .venv
source .venv/bin/activate          # Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"

python scripts/start_cluster.py node-a node-b node-c   # Ctrl+C stops all three
```

Each node prints `HELLO accepted from ...` for the other two. To run one node
per terminal, the crash-and-reconnect demo, logs and config fields, see
[docs/running.md](docs/running.md).

## Test it

```bash
ruff check .            # lint
ruff format --check .   # formatting
mypy src                # type check
pytest -v               # 46 automated tests, about one second
```

GitHub runs the same four checks on every pull request. What each test checks,
plus four manual checks to do before a demo: [docs/testing.md](docs/testing.md).

## Project layout

| Folder | What it holds |
| --- | --- |
| `config/` | One TOML file per node (node-a to node-d) |
| `src/dchat/protocol/` | Framing (4-byte length + JSON), message format, validation |
| `src/dchat/network/` | Our TCP server, outgoing connections with reconnect, HELLO checks |
| `src/dchat/node/` | Config loading, clock, node manager (start, event queue, stop) |
| `src/dchat/monitoring/` | Console logs, JSON log files, event list |
| `scripts/` | Start one node, or several nodes at once |
| `tests/` | `unit/`, `network/` and `failure/` tests |
| `docs/` | Guides, progress and design decisions |

## Documentation

| File | What it says |
| --- | --- |
| [docs/running.md](docs/running.md) | Setup, starting nodes, manual demo, logs, config fields |
| [docs/testing.md](docs/testing.md) | Running the tests, what each one checks, manual checks |
| [docs/progress.md](docs/progress.md) | Status of every phase and requirement |
| [docs/decisions.md](docs/decisions.md) | Design decisions and why we made them |

We update these files with every phase, and they only describe what is
actually built.
