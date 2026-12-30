# How to run the project

This page only describes what is built today (phases 1 to 6). The quickest way to
see everything is the browser demo in section 12. To just chat, see section 13. The nodes:

- find each other by **UDP broadcast**, or through **TCP seeds** where broadcast
  is blocked;
- connect over our own TCP protocol and greet each other with HELLO;
- elect a leader with the **Bully algorithm** (ELECTION, ANSWER, COORDINATOR),
  and number every leader with an **epoch**;
- keep a numbered **group view** (the member list), owned by the leader;
- send **heartbeats** every 500 ms and mark each peer healthy, delayed,
  suspected or offline. A leader that is silent for 2 s causes a new election;
- carry **chat messages** (phase 4): the leader numbers every message (it is
  the **sequencer**), sends it to every member (**reliable multicast** with
  ACK, NACK and retransmission), and every node shows ("delivers") a message
  only once a **majority** has stored it, strictly in number order;
- keep everything in their **own SQLite file** (`data/node-a.db` and so on):
  the messages, the node's uuid and the highest epoch it has seen.

- **recover** (phase 5): a new leader collects the others' state before it
  numbers anything, a restarted node fetches what it missed, and a leader
  without a majority stops. How and why: [recovery.md](recovery.md).

- serve a **chat page** and a **dashboard** (phase 6). A browser whose node dies moves
  to another node by itself. How and why: [web.md](web.md).

## 1. One-time setup

You need **Python 3.12 or newer** and **git**. Check with `python --version`
(on some systems the command is `python3`).

```bash
git clone https://github.com/devanshxchoudhary/distributed_chat_system.git
cd distributed_chat_system

python -m venv .venv
source .venv/bin/activate            # Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"    # installs our code plus pytest, ruff and mypy
```

The install adds four runtime libraries: `pydantic` checks config files and
messages, and `fastapi`, `uvicorn` and `websockets` serve the web pages and the
connection to the browser. Everything distributed is our own code. If you installed the
project before phase 6, run the last command again.

Every time you open a new terminal, go to the project folder and activate the
virtual environment again (`source .venv/bin/activate`).

## 2. Run three nodes with one command

```bash
python scripts/start_cluster.py node-a node-b node-c
```

This starts three separate Python processes, one per node. Each one reads its
own file in `config/`. Press **Ctrl+C** to stop all of them.

What you should see (from our run on 14 Dec 2026; times and uuids will differ,
and the lines from the network code, `DISCOVER` and `HELLO` are left out):

```
12:42:55 INFO  [node-a discovering epoch 0] started: rank 1, TCP 127.0.0.1:9001 (listening on 0.0.0.0), UDP discovery on port 9100, uuid 525e6160
12:42:58 INFO  [node-a discovering epoch 0] discovery finished: found the cluster through UDP broadcast, 2 peer(s) connected
12:42:58 INFO  [node-a electing epoch 0] starting an election (discovery found no leader); ELECTION to node-b, node-c
12:42:58 INFO  [node-a electing epoch 0] ANSWER from node-b; waiting up to 3.0 s for its COORDINATOR
12:42:58 INFO  [node-c electing epoch 0] starting an election (discovery found no leader); ELECTION to nobody (no higher rank is reachable)
12:42:58 INFO  [node-c electing epoch 0] ELECTION from node-a (rank 1); sending ANSWER
12:42:59 INFO  [node-c leader epoch 1] no higher rank answered: we are the leader, epoch 1; COORDINATOR to node-a, node-b
12:42:59 INFO  [node-c leader epoch 1] group view 3 (leader node-c, node-b joined): node-a healthy, node-b healthy, node-c healthy
12:42:59 INFO  [node-a syncing epoch 1] COORDINATOR from node-c: following leader node-c (rank 3), epoch 1
12:42:59 INFO  [node-a backup epoch 1] in sync with leader node-c (epoch 1, view 3)
12:42:59 INFO  [node-b backup epoch 1] in sync with leader node-c (epoch 1, view 3)
```

(This run is from phase 3. Since phase 4 every node also prints a `database ...`
line at start, and the `in sync` line ends with `messages up to #N`.)

How to read a line: `[node-a electing epoch 0]` means "written by node-a, its
state is `electing`, the epoch of the leader it follows is 0" (0 = no leader
yet). The six states (blueprint section 6):

| State | Meaning |
| --- | --- |
| `discovering` | The first 3 s: looking for the cluster |
| `syncing` | Follows a leader, but is not in that leader's group view yet, or still lacks messages the leader has committed |
| `backup` | Follows a leader, is in its group view and holds every committed message |
| `electing` | Sent ELECTION to every higher rank; waits 1 s for an ANSWER |
| `waiting` | Got an ANSWER; waits 3 s for the COORDINATOR |
| `leader` | Won the election |

This is the Bully algorithm of lecture 12: node-a asks node-b and node-c,
node-b answers "I take over", node-b asks node-c, node-c answers, and node-c
finds nobody above itself, so after 1 s it wins epoch 1 and tells everyone.

**Success check:** after about 4 seconds, all three nodes print the same
`group view N` line, with leader node-c, epoch 1 and all three members `healthy`.

## 3. Run each node in its own terminal

This is closer to the real demo, because you can stop and start nodes one by
one. Open a terminal per node, activate the venv in each, and run:

```bash
python scripts/start_node.py config/node-a.toml     # terminal 1
python scripts/start_node.py config/node-b.toml     # terminal 2
python scripts/start_node.py config/node-c.toml     # terminal 3
```

Options you can add at the end:

| Option | What it does |
| --- | --- |
| `--log-level DEBUG` | Also show every failed connect attempt, every UDP broadcast and every ignored message |
| `--no-broadcast` | Turn UDP discovery off for this node (it neither sends nor answers DISCOVER), as on eduroam |
| `--seed 127.0.0.1:9001` | Use this seed instead of the ones in the config file (repeat for more seeds) |
| `--allow-fault-commands` | Demo and tests only: allows `POST /api/cut`, which simulates a network split on this node |
| `--chat alice` | Every line you type in this terminal is sent as a chat message from user `alice` (section 9) |

## 4. Demo: a new node finds the cluster by UDP broadcast, then takes over

`config/node-d.toml` has **no seeds** on purpose. The only way it can find the
others is the broadcast.

1. Start node-a, node-b and node-c (step 2 or 3) and wait for `group view 3`.
2. In a new terminal: `python scripts/start_node.py config/node-d.toml`
3. node-d prints (our run, `DISCOVER` and `HELLO` lines left out):

```
12:43:20 INFO  [node-d discovering epoch 0] discovery finished: found the cluster through UDP broadcast, 3 peer(s) connected
12:43:20 INFO  [node-d syncing epoch 1] we outrank node-c; we take over by Bully once we are in sync with it
12:43:20 INFO  [node-d syncing epoch 1] group view 4 (leader node-c, from node-c): node-a healthy, node-b healthy, node-c healthy, node-d healthy
12:43:20 INFO  [node-d backup epoch 1] in sync with leader node-c (epoch 1, view 4)
12:43:20 INFO  [node-d electing epoch 1] starting an election (we outrank leader node-c and are now in sync); ELECTION to nobody (no higher rank is reachable)
12:43:21 INFO  [node-d leader epoch 2] no higher rank answered: we are the leader, epoch 2; COORDINATOR to node-a, node-b, node-c
12:43:21 INFO  [node-d leader epoch 2] group view 5 (leader node-d, won the election, epoch 2): node-a healthy, node-b healthy, node-c healthy, node-d healthy
```

4. node-c prints `COORDINATOR from node-d: following leader node-d (rank 4),
   epoch 2; stepping down`, and all four print the same `group view 5`.

The order matters (requirement R8): node-d first **follows** node-c, gets
**in sync** (it is in node-c's group view), and only **then** starts the
election that makes it leader. Since phase 4, "in sync" also means "holds
every message the leader has committed" (section 10). The view number goes on from 4 to 5; it never
restarts at 1, and the epoch goes from 1 to 2.

## 5. Demo: the same with broadcast off (seed fallback)

1. Keep node-a, node-b and node-c running (stop node-d with Ctrl+C).
2. Start node-d with broadcast off and only node-a as a seed:

```bash
python scripts/start_node.py config/node-d.toml --no-broadcast --seed 127.0.0.1:9001
```

3. node-d prints `UDP discovery off` at start, then
   `DISCOVER_REPLY from node-a via TCP`, then
   `discovery finished: found the cluster through TCP, 3 peer(s) connected`.
   It learned the addresses of node-b and node-c from node-a's answer.
4. As in section 4, node-d syncs and then takes over. All four nodes again
   print the same `group view N`.

## 6. Demo: the leader crashes (Bully election)

Start node-a, node-b, node-c and node-d (sections 2 and 4), so node-d leads.
Press **Ctrl+C** in node-d. Our run (shortened):

```
12:43:24 WARNING [node-c backup epoch 2] link from node-d closed
12:43:24 WARNING [node-c backup epoch 2] leader node-d looks offline (last heard 0.2 s ago)
12:43:26 INFO  [node-c electing epoch 2] starting an election (leader node-d silent for 2.0 s); ELECTION to nobody (no higher rank is reachable)
12:43:26 INFO  [node-c electing epoch 2] ELECTION from node-a (rank 1); sending ANSWER
12:43:26 INFO  [node-c electing epoch 2] ELECTION from node-b (rank 2); sending ANSWER
12:43:27 INFO  [node-c leader epoch 3] no higher rank answered: we are the leader, epoch 3; COORDINATOR to node-a, node-b
12:43:27 INFO  [node-c leader epoch 3] group view 7 (leader node-c, member status changed): node-a healthy, node-b healthy, node-c healthy, node-d offline

12:43:26 INFO  [node-a electing epoch 2] starting an election (leader node-d silent for 2.0 s); ELECTION to node-b, node-c
12:43:26 INFO  [node-a electing epoch 2] ANSWER from node-c; waiting up to 3.0 s for its COORDINATOR
12:43:27 INFO  [node-a syncing epoch 3] COORDINATOR from node-c: following leader node-c (rank 3), epoch 3
12:43:27 INFO  [node-a backup epoch 3] in sync with leader node-c (epoch 3, view 7)
```

So: 2 s of silence from the leader starts the election, 1 s later the highest
rank still alive (node-c) wins with the next epoch (3). That is about 3 s in
total. node-d stays in the view as `offline` on purpose (the majority in later
phases must not shrink by itself).

**Measured 20 times with real processes** (kill -9 of the leader, real
time-outs): `python scripts/failover_trial.py --runs 20`. It takes about
3 minutes and prints one line per run and a summary. Our result on
14 Dec 2026, in [evidence/phase3-failover-20-runs.txt](evidence/phase3-failover-20-runs.txt):
**20 of 20 runs had node-b as the new leader within 5 s, each in about 3.0 s.**

## 7. Demo: a frozen leader, old epochs, and taking over again

(macOS and Linux only.) A frozen process keeps its TCP connections open but
says nothing, so only the heartbeats can notice it. With node-a, node-b and
node-c running (node-c leads), pause node-c for 4 seconds:

```bash
pgrep -f node-c.toml                 # prints the process id, e.g. 1614
kill -STOP 1614; sleep 4; kill -CONT 1614
```

Our run (shortened):

```
12:44:19 WARNING [node-a backup epoch 1] leader node-c looks delayed (last heard 1.0 s ago)
12:44:20 WARNING [node-a backup epoch 1] leader node-c looks suspected (last heard 2.0 s ago)
12:44:20 INFO  [node-a electing epoch 1] starting an election (leader node-c silent for 2.0 s); ELECTION to node-b, node-c
12:44:21 INFO  [node-b leader epoch 2] no higher rank answered: we are the leader, epoch 2; COORDINATOR to node-a, node-c

   ... node-c wakes up, still thinking it leads in epoch 1 ...
12:44:22 WARNING [node-a backup epoch 2] GROUP_VIEW from node-c ignored: old epoch 1 (we follow node-b, epoch 2, rank 2)
12:44:22 INFO  [node-c syncing epoch 2] COORDINATOR from node-b: following leader node-b (rank 2), epoch 2; stepping down
12:44:22 INFO  [node-c syncing epoch 2] we outrank node-b; we take over by Bully once we are in sync with it
12:44:22 INFO  [node-c backup epoch 2] in sync with leader node-b (epoch 2, view 6)
12:44:22 INFO  [node-c electing epoch 2] starting an election (we outrank leader node-b and are now in sync); ELECTION to nobody (no higher rank is reachable)
12:44:23 INFO  [node-c leader epoch 3] no higher rank answered: we are the leader, epoch 3; COORDINATOR to node-a, node-b
12:44:23 INFO  [node-b syncing epoch 3] COORDINATOR from node-c: following leader node-c (rank 3), epoch 3; stepping down
```

What this shows:

- About 1 s of silence gives `delayed`, 2 s gives `suspected` and an election.
- When node-c wakes up, its messages carry the **old epoch 1**, and every node
  that already follows epoch 2 ignores them (requirement R9). The warning is
  printed once per old leader, so it does not flood the screen.
- node-c steps down, follows node-b, gets in sync, and only then takes over
  with epoch 3 (R8).
- Right after waking, node-c briefly marks everyone else as `suspected`,
  because from its point of view it heard nobody for 4 s. A suspicion is not
  proof of a crash (lecture 14).

## 8. Demo: a crashed node comes back

Press Ctrl+C in node-c (the leader). node-b takes over in about 3 s
(section 6). Then start node-c again. Our run (shortened):

```
12:44:37 INFO  [node-c discovering epoch 0] discovery finished: found the cluster through UDP broadcast, 2 peer(s) connected
12:44:37 INFO  [node-c syncing epoch 4] DISCOVER_REPLY from node-b: following leader node-b (rank 2), epoch 4
12:44:37 INFO  [node-c syncing epoch 4] we outrank node-b; we take over by Bully once we are in sync with it
12:44:37 INFO  [node-c backup epoch 4] in sync with leader node-b (epoch 4, view 12)
12:44:37 INFO  [node-c electing epoch 4] starting an election (we outrank leader node-b and are now in sync); ELECTION to nobody (no higher rank is reachable)
12:44:38 INFO  [node-c leader epoch 5] no higher rank answered: we are the leader, epoch 5; COORDINATOR to node-a, node-b
```

(This run is from phase 3, before the epoch was saved.) Since phase 4 the
node also reads the highest epoch it has seen from its SQLite file at start
and prints it in its `database ...` line, so even alone it never reuses an
old epoch. It learns the current epoch 4 from the cluster and wins with epoch 5.
A node with a lower rank that comes back (for example node-a) only syncs and
becomes a backup; nobody holds an election.

## 9. Demo: chat messages in one order on every node

Open three terminals and start each node with `--chat` and a user name:

```bash
python scripts/start_node.py config/node-a.toml --chat alice    # terminal 1
python scripts/start_node.py config/node-b.toml --chat bob      # terminal 2
python scripts/start_node.py config/node-c.toml --chat carol    # terminal 3
```

Wait for `we are the leader, epoch 1` on node-c. Then type a line in any of
the three terminals and press Enter. Our run (three lines typed quickly in each
terminal; most lines left out):

```
15:09:36 INFO  [node-a discovering epoch 0] database data/node-a.db: 0 message(s), committed up to #0, delivered up to #0, epoch 0
15:09:40 INFO  [node-c leader epoch 1] numbered #1: 2d6b6b15 from carol
15:09:40 INFO  [node-c leader epoch 1] numbered #4: 53a9f918 from alice
15:09:40 INFO  [node-c leader epoch 1] numbered #7: 6bfdd38d from bob
15:09:40 INFO  [node-c leader epoch 1] DELIVER #1 carol: c0
15:09:40 INFO  [node-a backup epoch 1] DELIVER #1 carol: c0
15:09:40 INFO  [node-a backup epoch 1] DELIVER #4 alice: a0
15:09:40 INFO  [node-b backup epoch 1] DELIVER #4 alice: a0
15:09:40 INFO  [node-b backup epoch 1] DELIVER #7 bob: b0
```

What happens for one line typed on node-a (blueprint section 7.3):

1. node-a keeps it in its outbox and sends **CLIENT_FORWARD** to the leader node-c.
2. node-c checks the message id (duplicate?), gives it the next number,
   **saves it in `data/node-c.db`**, prints `numbered #N`, and sends
   **CLIENT_ACK** back to node-a.
3. node-c sends **MULTICAST(#N)** to node-a and node-b, one TCP send each.
4. Each of them saves it in its own database first, then answers **ACK**.
5. As soon as the leader plus one backup (2 of 3, a majority) hold every
   number up to N, they are **committed**: node-c sends **COMMIT(N)** (and
   repeats it in every HEARTBEAT).
6. Every node prints `DELIVER #N user: text` in strict number order.

**Success check:** all three terminals print the same `DELIVER` lines with the
same numbers in the same order, whoever typed what.

To look into a node's database (the `sqlite3` command line tool is optional;
Python can do the same):

```bash
python -c "import sqlite3; [print(r) for r in sqlite3.connect('data/node-a.db').execute('SELECT seq, username, content FROM messages ORDER BY seq')]"
```

## 10. Demo: the leader crashes while people chat

Keep the three terminals of section 9. Press **Ctrl+C** in node-c (the leader),
then type a line in node-a right away, during the election. Our run (shortened):

```
15:09:45 INFO  [node-b leader epoch 2] sequencer ready: next number 10 (committed up to 9)
15:09:45 INFO  [node-b leader epoch 2] numbered #10: 23514f7b from alice
15:09:45 INFO  [node-a syncing epoch 2] DELIVER #10 alice: during election
```

The line typed during the election waited in node-a's outbox and was sent to
node-b as soon as node-a followed it. node-b numbers on from the highest
number in its own database (9).

Now start node-c again (same command as before). It reads its database,
notices from node-b's HEARTBEAT that #10 to #16 are committed but missing,
fetches them (phase 4: with **NACK**), and only then takes over:

```
15:09:49 INFO  [node-c discovering epoch 0] database data/node-c.db: 9 message(s), committed up to #9, delivered up to #9, epoch 1
15:09:52 INFO  [node-c syncing epoch 2] we outrank node-b; we take over by Bully once we are in sync with it
15:09:52 INFO  [node-c syncing epoch 2] gap: missing #10 to #16; NACK to node-b
15:09:52 INFO  [node-b leader epoch 2] NACK from node-c for #10 to #16; sending 7 again
15:09:52 INFO  [node-c syncing epoch 2] DELIVER #10 alice: during election
15:09:52 INFO  [node-c backup epoch 2] in sync with leader node-b (epoch 2, view 9, messages up to #16)
15:09:53 INFO  [node-c leader epoch 3] sequencer ready: next number 17 (committed up to 16)
```

So nothing is numbered twice and nobody's history is lost. (This run is from
phase 4. Since phase 5, node-b also prints `collecting state before numbering`
and `state collected from 2 of 3 members`, and node-c fetches the missing
messages with `SYNC_REQUEST` instead of NACK. See section 14.)

## 11. Check total order with 300 messages, and kill -9 a backup

One command starts three real node processes on free ports in a temporary
folder, writes 100 lines into each of them at the same time, waits, and then
compares the three SQLite files:

```bash
python scripts/order_check.py                  # about 7 s
python scripts/order_check.py --kill node-a    # kill -9 node-a in the middle of the traffic
```

Our output on 14 Dec 2026:

```
killed node-a with SIGKILL; its database holds 166 messages
node-a: 300 messages, numbers 1..300
node-b: 300 messages, numbers 1..300
node-c: 300 messages, numbers 1..300
ok: all three nodes stored and delivered the same 300 messages in the same
order, numbers 1..300, no gaps, no duplicates (5.2 s)
```

With `--kill`, the killed node's database is opened right after the kill: it
is intact and agrees with the others. The node is then restarted, catches up
and sends the rest of its messages. `--messages 50` changes the number per sender.

## 12. The browser demo: kill, restart and cut off nodes

```bash
python scripts/demo.py
```

This starts node-a, node-b and node-c as three real processes and opens
<http://127.0.0.1:8000>. The built page is in the repository (`web/dist`), so
you do not need Node.js. Ctrl+C stops the page and all three nodes. Every start
uses a new folder in `data/demo/`, so the history starts empty.

What you see:

- **What each node has delivered:** one row per node, one column per message
  number, coloured by sender. Same colours in every row means the same order
  everywhere. A crashed node's row fades and stops growing.
- **One card per node:** its state, its epoch, how many messages it has stored
  and delivered, and how many typed messages are still waiting. Type a message as alice
  (node-a), bob (node-b) or carol (node-c). `Kill` is a real kill -9. `Cut off`
  separates the node from the other two.
- **What the nodes say:** lines from the nodes' own log files.
- **Guided demo:** four demos with a button for each step. A step gets its tick
  only when the nodes really report the expected state.

| Guided demo | Steps | What to say |
| --- | --- | --- |
| Leader crash | send, kill node-c, watch, send, start node-c | 2 s of silence, Bully elects node-b with a new epoch, node-b collects state, the chat goes on; node-c catches up before it takes over |
| Browser moves | open the chat as alice on node-a, send, kill node-a, send, start node-a | her page tells the next node the last number it saw, so nothing is missed and nothing comes twice |
| Missed messages | kill node-a, send ten, start node-a | two of three are a majority; node-a asks for what it missed and its row fills up |
| Network split | cut off node-c, watch, send on both sides, repair | two leaders, but only the side with two nodes delivers; the message on the small side waits and is delivered after the repair |

`Chat` on a node's card opens that node's real chat page (section 13), already joined as
alice, bob or carol. The whole tour takes about a minute. The page only shows and presses buttons:
`scripts/demo.py` starts the processes, and all distributed work happens in the nodes.

**Changing a page** (only this needs Node.js 22): `cd web`, `npm ci`, then
`npm run build` writes `web/dist`. Reload the browser; the nodes can keep running. Commit
`web/dist` together with the change. GitHub checks that the two belong together.

## 13. Chat in the browser, and the dashboard

Start each node in its own terminal, so that you can stop them one by one:

```bash
python scripts/start_node.py config/node-a.toml     # terminal 1
python scripts/start_node.py config/node-b.toml     # terminal 2
python scripts/start_node.py config/node-c.toml     # terminal 3
```

(`start_cluster.py` works too, but it stops all nodes as soon as one of them stops.)

| Node | Chat page | Dashboard |
| --- | --- | --- |
| node-a | <http://127.0.0.1:8001> | <http://127.0.0.1:8001/#dashboard> |
| node-b | <http://127.0.0.1:8002> | <http://127.0.0.1:8002/#dashboard> |
| node-c | <http://127.0.0.1:8003> | <http://127.0.0.1:8003/#dashboard> |

1. Open the chat page of node-a and join as `alice`. Open the one of node-b in a second tab and
   join as `bob`. Each tab is its own user. (`http://127.0.0.1:8001/?name=alice` joins directly.)
2. Write in both. Both tabs show the same messages with the same numbers on the right.
3. Open the dashboard of node-b in a third tab.
4. Press **Ctrl+C** in node-a's terminal. For a crash without a goodbye, use
   `pkill -9 -f node-a.toml` on macOS and Linux.
5. alice's page says `node-a stopped answering. You were moved to node-b`. Keep writing. On the
   dashboard, node-a turns red.
6. Stop node-c, the leader, as well. Now only one of three nodes is left. The page says that most
   servers are not reachable, and a new message shows that it waits.
7. Start node-a again. After a few seconds the message gets its number.

**Success check:** both tabs show the same messages with the numbers 1, 2, 3 and so on, with no
gap and nothing twice.

On the left of the chat page you see all servers and who is online. Click a server to move there.
The colours follow your system's light or dark setting.

## 14. One command per failure

The same failures without a browser, with checks at the end. Each takes about 20 seconds.

```bash
python scripts/simulate_failure.py leader-crash   # kill -9 the leader in a burst of 200 messages
python scripts/simulate_failure.py backup-crash   # kill -9 a backup, 400 messages go on without it
python scripts/simulate_failure.py partition      # cut the leader off from the other two
python scripts/simulate_failure.py all-crash      # kill -9 all three nodes
```

Our output of `partition` on 28 Dec 2026:

```
partition:
  three nodes are running, node-c leads in epoch 1
  network split: node-c (the leader) alone, node-a and node-b together
  big side: node-b leads in epoch 2 with a majority (2 of 3)
  small side: node-c still thinks it leads, but says NO MAJORITY (1 of 3)
  checked: the big side goes on chatting
  checked: the single node delivered nothing
  checked: its message waits, it is not lost
  network healed
  checked: all three nodes have the same history
  checked: numbers 1..12, no gap
  checked: no message is there twice
  checked: all 12 expected messages are there
ok: partition (20.7 s)
```

Add `--keep data/partition` to keep the nodes' logs and databases for a closer look.
All four outputs are in
[evidence/phase5-failure-scenarios.txt](evidence/phase5-failure-scenarios.txt).

The network split is simulated inside the nodes: they throw away everything to
and from the other side. The TCP connections stay open but silent, as with a pulled cable. A
split between two real laptops is planned for phase 7.

## 15. Where the logs go

Every node also writes one JSON line per log message to
`data/logs/<node-id>.jsonl`, for example `data/logs/node-a.jsonl`:

```json
{"ts": 1797251379.10, "level": "INFO", "node": "node-a", "role": "syncing", "epoch": 1, "event": "leader_changed", "peer": "node-c", "msg": "COORDINATOR from node-c: following leader node-c (rank 3), epoch 1"}
```

`peer` names the other node the line is about, when there is one. Useful
`event` values: `discovery_finished`, `election_started`, `election_received`,
`answer_received`, `election_won`, `leader_changed`, `takeover_pending`,
`synced`, `old_epoch_ignored`, `lower_claim_ignored`, `view_installed`,
`leader_health`, `peer_down`, and for chat messages `database_opened`,
`sequencer_ready`, `sequenced`, `delivered`, `nack_sent`, `nack_received`,
`retransmit`, `duplicate_ignored`, `replaced`, `conflict`, and for recovery
`state_query`, `state_report`, `recovered`, `sync_request`, `sync_response`,
`no_majority`, `majority_back`, `simulated_split`.
`scripts/failover_trial.py` reads `election_won` and `leader_changed` to time
a failover.

The `data/` folder (logs and the `.db` files) is ignored by git. Delete it any
time to start clean: **this deletes the chat history and the saved epochs too.**
Delete it on all nodes at once, not on one only.

## 16. Config files

Each node has one TOML file in `config/`. The important fields:

| Field | Meaning |
| --- | --- |
| `node_id` | The node's name, for example `node-a` |
| `rank` | Its Bully priority. The highest rank that is alive leads. Every node needs a different rank. |
| `cluster` | Nodes with a different cluster name are refused at HELLO and ignored in discovery |
| `advertise_host`, `tcp_port` | The address other nodes use to reach this node |
| `udp_port` | The discovery port. Must be the same on every node (9100). |
| `udp_discovery` | `false` turns broadcast off for this node (same as `--no-broadcast`) |
| `broadcast_addr` | Where DISCOVER is sent. `255.255.255.255` works on most networks; on two laptops you can also use the LAN's broadcast address, e.g. `192.168.1.255` |
| `seeds` | Addresses this node also asks at start; the fallback when broadcast is blocked |
| `db_path` | This node's own SQLite file, e.g. `data/node-a.db`. Created at the first start. Every node needs its own file |
| `[timeouts]` | `discover_ms` 3000 (wait for answers), `heartbeat_ms` 500, `delayed_ms` 1000, `leader_timeout_ms` 2000 (suspected; a silent leader starts an election), `election_answer_ms` 1000 (Bully: wait for ANSWER), `coordinator_wait_ms` 3000 (Bully: wait for COORDINATOR after an ANSWER), `retransmit_ms` 1000 (resend an unanswered MULTICAST, CLIENT_FORWARD or NACK), plus connect and reconnect values |

`api_port` is the port of the node's own web server (`0` turns it off): the chat page, the
dashboard and a small HTTP API. Open `http://127.0.0.1:8001/status` while node-a runs to see its
state as JSON; `/events` lists what happened, `/api/messages` the messages it has delivered.
There is no login: only use it in a network you trust.

To run on two laptops, set `advertise_host` to the laptop's own LAN IP and put
the other laptop's address in `seeds` as a fallback. Both laptops must allow
UDP port 9100, the TCP ports and the `api_port` through their firewall. We have not tested
this on two machines yet; that is planned for phase 7.

## Common problems

| Problem | Fix |
| --- | --- |
| `cannot start: ...` | The config file has a bad value; the message says which one. |
| `address already in use` | An old node is still running. Stop it, or wait a few seconds. |
| `ModuleNotFoundError: dchat` or `pydantic` | Activate the venv and run the install command again. |
| A node only prints `dialling ...` | The other node is not running yet. It connects as soon as it starts. |
| `discovery finished: nobody answered` although others run | Broadcast is blocked (firewall, eduroam, VPN). Add a seed or use `--seed`. |
| Two nodes both say they are leader for a long time | They cannot reach each other over TCP. Check firewall and `advertise_host`. Only the one with a majority delivers messages; the other one logs `NO MAJORITY`. |
| `NO MAJORITY` and nothing is delivered | This leader does not reach more than half of the known members (itself included). Start the missing nodes. A node remembers the members in its database, so a node that was once in a group of three does not work alone. For a fresh group, stop all nodes and delete `data/`. |
| `ignored: old epoch` warnings | Normal right after a frozen or cut-off leader comes back: its messages are from an older epoch. They stop once it follows the new leader. |
| The browser says `web/dist is missing` | You are not in a full clone of the repository. Clone it again, or build the pages (section 12). |
| The browser cannot open a node's page | That node is not running. An open page moves to another node by itself, but a new page can only come from a node that is alive. |
| The chat page finds no other node on two laptops | `advertise_host` is still `127.0.0.1`. The page uses this address to reach the other nodes. |
| Typed lines are not delivered | Did you start the node with `--chat NAME`? Nothing is delivered while fewer than a majority of the group view (2 of 3) are running; the message waits and is sent again. |
| `conflicts with a committed message we hold` error | Two groups that never knew each other both delivered messages, and then met. Decide which history to keep and delete the other nodes' `.db` files. |
