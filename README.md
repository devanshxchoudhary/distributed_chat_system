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

**Phases 1 to 3 of 8 are done.** Right now the nodes find each other by UDP
broadcast (or through TCP seeds where broadcast is blocked), connect over our
own TCP protocol, elect a leader with the **Bully algorithm** (with epoch
numbers), keep a numbered group view, and send heartbeats that mark every peer
healthy, delayed, suspected or offline. When the leader is killed, a new one
is elected in about 3 s (measured 20 of 20 times under 5 s). There is no chat
messaging, database or web page yet.

| Phase | What it builds | State |
| --- | --- | --- |
| 0 | Design and decisions | Done |
| 1 | Project skeleton, config files, TCP framing, TCP connections with HELLO, logs, CI | **Done and tested** |
| 2 | UDP discovery, group view, heartbeats, failure detection | **Done and tested** |
| 3 | Bully leader election, epochs, takeover after syncing | **Done and tested (98 tests in total)** |
| 4 | Sequencer, reliable multicast, total order, SQLite storage | Not started |
| 5 | Crash recovery and catch-up of missed messages | Not started |
| 6 | React chat page and node dashboard | Not started |
| 7 | Run on two laptops, collect evidence, report form | Not started |
| 8 | Final release | Not started |

Every requirement and its status: [docs/progress.md](docs/progress.md).

## How phases 1 to 3 work, in short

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
- **Discovery (phase 2):** a starting node broadcasts DISCOVER on UDP port 9100
  and also asks its TCP seeds. Every node that hears it answers with the
  current member list, so the new node learns everyone's address.
- **Group view:** the leader keeps a numbered member list and sends it to all
  nodes on every change, so all nodes show the same view number. A crashed
  node stays in the list as `offline`.
- **Heartbeats:** the leader sends HEARTBEAT every 500 ms and members answer.
  1 s of silence makes a peer `delayed`, 2 s `suspected`, a closed connection
  `offline`.
- **Bully election (phase 3):** when the leader is silent for 2 s, a node
  sends ELECTION to every node with a higher rank. A higher node that is alive
  answers ANSWER and runs its own election. A node that hears no ANSWER within
  1 s has won: it takes the next **epoch** number and sends COORDINATOR to
  everyone. Messages from a leader with an older epoch are ignored, so a
  leader that was frozen cannot interfere when it wakes up.
- **Taking over after a restart:** a higher-rank node that comes back first
  follows the current leader and gets in sync, and only then takes over by
  Bully.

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

After about 4 seconds node-c says `we are the leader, epoch 1` and all three
print the same `group view N` line. Then start
`python scripts/start_node.py config/node-d.toml` in another terminal: it has no
seeds, finds the others by UDP broadcast, syncs, and takes over as leader with
epoch 2. Press Ctrl+C in node-d and node-c leads again about 3 seconds later.
One node per terminal, the seed-fallback, crash, freeze and rejoin demos, logs
and config fields: [docs/running.md](docs/running.md).

## Test it

```bash
ruff check .            # lint
ruff format --check .   # formatting
mypy src                # type check
pytest -v               # 98 automated tests, about 30 seconds

python scripts/failover_trial.py --runs 20   # kill the leader 20 times, about 3 minutes
```

GitHub runs the same four checks on every pull request. What each test checks,
plus ten manual checks to do before a demo: [docs/testing.md](docs/testing.md).

## Project layout

| Folder | What it holds |
| --- | --- |
| `config/` | One TOML file per node (node-a to node-d) |
| `src/dchat/protocol/` | Framing (4-byte length + JSON), message format, validation |
| `src/dchat/network/` | Our TCP server, outgoing connections with reconnect, HELLO checks, UDP discovery |
| `src/dchat/discovery/` | The group view (numbered member list) |
| `src/dchat/election/` | Heartbeat failure detector, Bully election with epochs (`bully.py`) |
| `src/dchat/node/` | Config loading, clock, node manager (event queue; the six node states) |
| `src/dchat/monitoring/` | Console logs, JSON log files, event list |
| `scripts/` | Start one node or several at once; time leader failover (`failover_trial.py`) |
| `tests/` | `unit/`, `election/`, `network/` and `failure/` tests |
| `docs/` | Guides, progress, design decisions, and test evidence (`docs/evidence/`) |

## Documentation

| File | What it says |
| --- | --- |
| [docs/running.md](docs/running.md) | Setup, starting nodes, manual demo, logs, config fields |
| [docs/testing.md](docs/testing.md) | Running the tests, what each one checks, manual checks |
| [docs/progress.md](docs/progress.md) | Status of every phase and requirement |
| [docs/decisions.md](docs/decisions.md) | Design decisions and why we made them |

We update these files with every phase, and they only describe what is
actually built.
