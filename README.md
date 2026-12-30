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

Users chat through a React web page connected to any node. If that node dies, the
page moves to another one by itself.

We write all distributed algorithms ourselves, on plain TCP and UDP sockets.
We use no Raft, no Paxos and no library that already solves these problems.

## Current status

**Phases 1 to 6 of 8 are done.** The nodes find each other by UDP broadcast (or
through TCP seeds), connect over our own TCP protocol, elect a leader with the
**Bully algorithm**, and carry **chat messages** that the leader numbers and a
**majority** stores before anyone sees them.

Since phase 5 the group also **recovers from crashes and network splits**:

- a new leader first asks the others what they have, so a message that users
  have seen is never lost and never changes its number;
- a node that comes back fetches everything it missed;
- a leader that is cut off from the majority stops, and says so. Messages typed
  there wait, and are delivered after the network is repaired.

Since phase 6 every node serves two web pages: the **chat page**, whose browser moves
to another node when its own dies, without losing or repeating a message, and the
**dashboard**, which shows every node's state live.

You can watch all of this in a browser: `python scripts/demo.py` starts three
real nodes and a React page with guided demos.

Not done yet: the run on two laptops and the report form (phase 7), and the final
release (phase 8).

| Phase | What it builds | State |
| --- | --- | --- |
| 0 | Design and decisions | Done |
| 1 | Project skeleton, config files, TCP framing, TCP connections with HELLO, logs, CI | **Done and tested** |
| 2 | UDP discovery, group view, heartbeats, failure detection | **Done and tested** |
| 3 | Bully leader election, epochs, takeover after syncing | **Done and tested** |
| 4 | Sequencer, reliable multicast, total order, SQLite storage | **Done and tested** |
| 5 | Crash recovery, network splits, catch-up of missed messages, live demo page | **Done and tested** |
| 6 | React chat page, browser failover, node dashboard | **Done and tested** |
| 7 | Run on two laptops, collect evidence, report form | Not started |
| 8 | Final release | Not started |

Every requirement and its status: [docs/progress.md](docs/progress.md).

## How phases 1 to 6 work, in short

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
  follows the current leader and gets in sync (including the messages it
  missed), and only then takes over by Bully.
- **Chat messages (phase 4):** a typed message goes to the leader
  (CLIENT_FORWARD). The leader, acting as **sequencer**, gives it the next
  number, saves it, and sends MULTICAST to every member. Each member saves it
  to its own SQLite file and answers ACK. Once a majority (2 of 3) holds every
  number up to N, the leader sends COMMIT(N), and every node prints
  `DELIVER #N` in number order. A member that notices a gap sends NACK; the
  leader also resends anything not acknowledged within 1 s.
- **Crash recovery (phase 5):** a new leader sends STATE_QUERY and waits for
  STATE_REPORTs from a majority before it numbers anything. A restarted node
  sends SYNC_REQUEST and gets the missed messages in batches of up to 200.
- **Network split (phase 5):** both sides may elect a leader, but only the side
  with a majority can number and deliver messages. Step by step, in simple
  words: [docs/recovery.md](docs/recovery.md).
- **Browsers (phase 6):** a browser holds one WebSocket to one node. It remembers the last
  number it saw and keeps what it wrote until it is delivered. When its node dies, it
  tells the next node that number and sends the kept messages again under their old ids.
  Step by step: [docs/web.md](docs/web.md).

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

**Chat in the browser:** open <http://127.0.0.1:8001> (node-a) and <http://127.0.0.1:8002>
(node-b) in two tabs and join with two names. The dashboard is at
<http://127.0.0.1:8001/#dashboard>. You do not need Node.js: the built pages are in the repository.

**See the crashes** (three real nodes you can kill, restart and cut off with buttons):

```bash
python scripts/demo.py        # opens http://127.0.0.1:8000, Ctrl+C stops everything
```

To chat in terminals, start each node in its own terminal with a user name, for example
`python scripts/start_node.py config/node-a.toml --chat alice`, and type lines:
every terminal prints the same `DELIVER #N alice: ...` lines in the same order.
`python scripts/order_check.py` checks 300 messages through three real nodes.
One node per terminal, the seed-fallback, crash, freeze and rejoin demos, logs
and config fields: [docs/running.md](docs/running.md).

## Test it

```bash
ruff check .            # lint
ruff format --check .   # formatting
mypy src                # type check
pytest -v               # 218 automated tests, about 5 minutes

python scripts/simulate_failure.py leader-crash   # also: backup-crash, partition, all-crash
python scripts/failover_trial.py --runs 20   # kill the leader 20 times, about 3 minutes
python scripts/order_check.py --kill node-a  # 300 messages, kill -9 a backup, about 6 seconds
```

12 of the tests use a real browser. They are skipped until you install it once:
`python -m pip install -e ".[dev,e2e]"` and `python -m playwright install chromium`.

GitHub runs the same four checks on every pull request. What each test checks,
plus twenty-two manual checks to do before a demo: [docs/testing.md](docs/testing.md).

## Project layout

| Folder | What it holds |
| --- | --- |
| `config/` | One TOML file per node (node-a to node-d) |
| `src/dchat/protocol/` | Framing (4-byte length + JSON), message format, validation |
| `src/dchat/network/` | Our TCP server, outgoing connections with reconnect, HELLO checks, UDP discovery |
| `src/dchat/discovery/` | The group view (numbered member list) |
| `src/dchat/election/` | Heartbeat failure detector, Bully election with epochs (`bully.py`) |
| `src/dchat/messaging/` | Sequencer, hold-back queue, ACK bookkeeping and retransmission, outbox |
| `src/dchat/replication/` | Primary-backup replication with majority commit (`primary_backup.py`), new-leader state collection (`recovery.py`) |
| `src/dchat/api/` | Each node's web server: pages (`server.py`), chat WebSocket (`websocket.py`), dashboard data (`status.py`), which pages may connect (`origins.py`) |
| `src/dchat/storage/` | Each node's own SQLite file (`database.py`) |
| `src/dchat/node/` | Config loading, clock, node manager (event queue; the six node states) |
| `src/dchat/monitoring/` | Console logs, JSON log files, event list |
| `scripts/` | Start one node or several at once; time leader failover (`failover_trial.py`); check total order with real processes (`order_check.py`); one command per failure (`simulate_failure.py`); the browser demo (`demo.py`) |
| `web/` | The React pages: `src/pages/` (chat, dashboard), `src/lib/chatClient.js` (WebSocket and moving to another node), `src/lab/` (the demo page). `web/dist/` is the built result, so running needs no Node.js |
| `tests/` | `unit/`, `election/`, `multicast/`, `network/`, `failure/` and `e2e/` (real browser) tests |
| `docs/` | Guides, progress, design decisions, and test evidence (`docs/evidence/`) |

## Documentation

| File | What it says |
| --- | --- |
| [docs/running.md](docs/running.md) | Setup, starting nodes, manual demo, logs, config fields |
| [docs/testing.md](docs/testing.md) | Running the tests, what each one checks, manual checks |
| [docs/recovery.md](docs/recovery.md) | How crash recovery and network splits work, in simple words, with worked examples |
| [docs/web.md](docs/web.md) | How the chat page, the move to another node and the dashboard work, in simple words |
| [docs/progress.md](docs/progress.md) | Status of every phase and requirement |
| [docs/decisions.md](docs/decisions.md) | Design decisions and why we made them |

We update these files with every phase, and they only describe what is
actually built.
