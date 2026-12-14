# How to run the project

This page only describes what is built today (phases 1 to 3). The nodes:

- find each other by **UDP broadcast**, or through **TCP seeds** where broadcast
  is blocked;
- connect over our own TCP protocol and greet each other with HELLO;
- elect a leader with the **Bully algorithm** (ELECTION, ANSWER, COORDINATOR),
  and number every leader with an **epoch**;
- keep a numbered **group view** (the member list), owned by the leader;
- send **heartbeats** every 500 ms and mark each peer healthy, delayed,
  suspected or offline. A leader that is silent for 2 s causes a new election.

They do **not** carry chat messages or store anything in a database yet
(phases 4 and 5).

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

The install only adds one runtime library, `pydantic`, which we use to check
config files and messages. Everything distributed is our own code.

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

How to read a line: `[node-a electing epoch 0]` means "written by node-a, its
state is `electing`, the epoch of the leader it follows is 0" (0 = no leader
yet). The six states (blueprint section 6):

| State | Meaning |
| --- | --- |
| `discovering` | The first 3 s: looking for the cluster |
| `syncing` | Follows a leader, but is not in that leader's group view yet |
| `backup` | Follows a leader and is in its group view |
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
election that makes it leader. In phase 5 "in sync" will also mean "has
copied the chat history". The view number goes on from 4 to 5; it never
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

The restarted node starts at epoch 0 (the epoch is not saved on disk until
phase 4), learns the current epoch 4 from the cluster, and wins with epoch 5.
A node with a lower rank that comes back (for example node-a) only syncs and
becomes a backup; nobody holds an election.

## 9. Where the logs go

Every node also writes one JSON line per log message to
`data/logs/<node-id>.jsonl`, for example `data/logs/node-a.jsonl`:

```json
{"ts": 1797251379.10, "level": "INFO", "node": "node-a", "role": "syncing", "epoch": 1, "event": "leader_changed", "peer": "node-c", "msg": "COORDINATOR from node-c: following leader node-c (rank 3), epoch 1"}
```

`peer` names the other node the line is about, when there is one. Useful
`event` values: `discovery_finished`, `election_started`, `election_received`,
`answer_received`, `election_won`, `leader_changed`, `takeover_pending`,
`synced`, `old_epoch_ignored`, `lower_claim_ignored`, `view_installed`,
`leader_health`, `peer_down`. `scripts/failover_trial.py` reads
`election_won` and `leader_changed` to time a failover.
The `data/` folder is ignored by git. Delete it any time to start clean.

## 10. Config files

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
| `[timeouts]` | `discover_ms` 3000 (wait for answers), `heartbeat_ms` 500, `delayed_ms` 1000, `leader_timeout_ms` 2000 (suspected; a silent leader starts an election), `election_answer_ms` 1000 (Bully: wait for ANSWER), `coordinator_wait_ms` 3000 (Bully: wait for COORDINATOR after an ANSWER), plus connect and reconnect values |

`api_port` and `db_path` are already in the files but are not used until
later phases.

To run on two laptops, set `advertise_host` to the laptop's own LAN IP and put
the other laptop's address in `seeds` as a fallback. Both laptops must allow
UDP port 9100 and the TCP ports through their firewall. We have not tested
this on two machines yet; that is planned for phase 7.

## Common problems

| Problem | Fix |
| --- | --- |
| `cannot start: ...` | The config file has a bad value; the message says which one. |
| `address already in use` | An old node is still running. Stop it, or wait a few seconds. |
| `ModuleNotFoundError: dchat` or `pydantic` | Activate the venv and run the install command again. |
| A node only prints `dialling ...` | The other node is not running yet. It connects as soon as it starts. |
| `discovery finished: nobody answered` although others run | Broadcast is blocked (firewall, eduroam, VPN). Add a seed or use `--seed`. |
| Two nodes both say they are leader for a long time | They cannot reach each other over TCP. Check firewall and `advertise_host`. (Bully cannot stop this during a network split; see progress.md, known limits.) |
| `ignored: old epoch` warnings | Normal right after a frozen or cut-off leader comes back: its messages are from an older epoch. They stop once it follows the new leader. |
