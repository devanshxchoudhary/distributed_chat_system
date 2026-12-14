# How to run the project

This page only describes what is built today (phases 1 and 2). The nodes:

- find each other by **UDP broadcast**, or through **TCP seeds** where broadcast
  is blocked;
- connect over our own TCP protocol and greet each other with HELLO;
- agree on a **leader** and a numbered **group view** (the member list);
- send **heartbeats** every 500 ms and mark each peer healthy, delayed,
  suspected or offline.

They do **not** run the Bully election yet (phase 3; until then a simple
stand-in rule picks the leader, see [decisions.md](decisions.md) D7), carry
chat messages, or store anything in a database.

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

What you should see (times and uuids will differ; lines from the network code,
marked `net`, are left out here):

```
started node-a (pid 1222)
...
11:59:58 INFO  [node-c discovering epoch 0] started: rank 3, TCP 127.0.0.1:9003 (listening on 0.0.0.0), UDP discovery on port 9100, uuid 88c9843e
11:59:58 INFO  [node-b discovering epoch 0] HELLO accepted from node-c (rank 3, 127.0.0.1:9003)
...
12:00:01 INFO  [node-c discovering epoch 0] discovery finished: found the cluster through TCP, 2 peer(s) connected
12:00:01 INFO  [node-c leader epoch 0] leader is now node-c (highest rank we can reach)
12:00:01 INFO  [node-c leader epoch 0] group view 2 (leader node-c, node-a joined): node-a healthy, node-c healthy
12:00:01 INFO  [node-c leader epoch 0] group view 3 (leader node-c, node-b joined): node-a healthy, node-b healthy, node-c healthy
12:00:01 INFO  [node-a backup epoch 0] group view 3 (leader node-c, from node-c): node-a healthy, node-b healthy, node-c healthy
12:00:01 INFO  [node-b backup epoch 0] group view 3 (leader node-c, from node-c): node-a healthy, node-b healthy, node-c healthy
```

How to read a line: `[node-b backup epoch 0]` means "written by node-b, its
role is `backup`, its epoch is 0". Roles are `discovering` (the first 3 s),
`leader` and `backup`. The epoch stays 0 until the election in phase 3.

When all three start at the same moment, each may call itself leader for a
few milliseconds before they settle on node-c. That is expected.

**Success check:** after about 3 seconds, all three nodes print the same
`group view N` line, with leader node-c and all three members `healthy`.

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

## 4. Demo: a new node finds the cluster by UDP broadcast

`config/node-d.toml` has **no seeds** on purpose. The only way it can find the
others is the broadcast.

1. Start node-a, node-b and node-c (step 2 or 3) and wait for `group view 3`.
2. In a new terminal: `python scripts/start_node.py config/node-d.toml`
3. node-d prints:

```
12:00:03 INFO  [node-d discovering epoch 0] DISCOVER_REPLY from node-a via UDP broadcast: leader node-c, view 3, 3 member(s)
12:00:03 INFO  [node-d discovering epoch 0] HELLO accepted from node-a (rank 1, 127.0.0.1:9001)
...
12:00:03 INFO  [node-d discovering epoch 0] discovery finished: found the cluster through UDP broadcast, 3 peer(s) connected
12:00:03 INFO  [node-d leader epoch 0] leader is now node-d (highest rank we can reach)
12:00:03 INFO  [node-d leader epoch 0] group view 4 (leader node-d, became leader): node-a healthy, node-b healthy, node-c healthy, node-d healthy
```

4. The other three print `DISCOVER from node-d ... via UDP; answering`, then
   `leader is now node-d` and the same `group view 4`.

node-d becomes leader because it has the highest rank (4). The view number
goes on from 3 to 4; it never restarts at 1.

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
4. All four nodes again print the same `group view N`.

## 6. Demo: heartbeats and peer health

**A crashed node.** With all four running, press Ctrl+C in node-d (the leader).
Within a moment the others print `link from node-d closed`,
`leader is now node-c`, and a new view in which node-d is still listed, as
`offline`:

```
12:01:34 INFO  [node-c leader epoch 0] group view 10 (leader node-c, member status changed): node-a healthy, node-b healthy, node-c healthy, node-d offline
```

Crashed members stay in the view on purpose (the majority in later phases must
not shrink by itself).

**A frozen node** (macOS and Linux only). A frozen process keeps its TCP
connections open but says nothing, so only the heartbeats can notice it. With
node-d leading, find its process id and pause it for 4 seconds:

```bash
pgrep -f node-d.toml                 # prints the process id, e.g. 1327
kill -STOP 1327; sleep 4; kill -CONT 1327
```

What we saw on 14 Dec 2026:

```
12:02:04 WARNING [node-c backup epoch 0] leader node-d looks delayed (last heard 1.0 s ago)
12:02:05 WARNING [node-c backup epoch 0] leader node-d is suspected; following the next highest rank
12:02:05 INFO  [node-c leader epoch 0] leader is now node-c (highest rank we can reach)
12:02:06 INFO  [node-c leader epoch 0] group view 7 (...): node-a healthy, node-b healthy, node-c healthy, node-d delayed
12:02:07 INFO  [node-c leader epoch 0] group view 8 (...): node-a healthy, node-b healthy, node-c healthy, node-d suspected
12:02:07 INFO  [node-c backup epoch 0] leader is now node-d (highest rank we can reach)
12:02:07 INFO  [node-c backup epoch 0] group view 10 (leader node-d, from node-d): node-a healthy, node-b healthy, node-c healthy, node-d healthy
```

So: about 1 s of silence gives `delayed`, 2 s gives `suspected`, and then the
next highest rank takes over. When node-d wakes up and sends heartbeats again,
it leads again. Right after waking, node-d briefly marks everyone else as
`suspected`, because from its point of view it did not hear anyone for 4 s.
This is the lecture 14 point that a suspicion is not proof of a crash.

## 7. Where the logs go

Every node also writes one JSON line per log message to
`data/logs/<node-id>.jsonl`, for example `data/logs/node-a.jsonl`:

```json
{"ts": 1797245208.10, "level": "INFO", "node": "node-a", "role": "backup", "epoch": 0, "event": "view_installed", "msg": "group view 3 (leader node-c, from node-c): ..."}
```

Useful `event` values: `discovery_finished`, `leader_changed`,
`view_installed`, `leader_health`, `leader_suspected`, `peer_down`.
The `data/` folder is ignored by git. Delete it any time to start clean.

## 8. Config files

Each node has one TOML file in `config/`. The important fields:

| Field | Meaning |
| --- | --- |
| `node_id` | The node's name, for example `node-a` |
| `rank` | Its priority. The highest reachable rank leads. |
| `cluster` | Nodes with a different cluster name are refused at HELLO and ignored in discovery |
| `advertise_host`, `tcp_port` | The address other nodes use to reach this node |
| `udp_port` | The discovery port. Must be the same on every node (9100). |
| `udp_discovery` | `false` turns broadcast off for this node (same as `--no-broadcast`) |
| `broadcast_addr` | Where DISCOVER is sent. `255.255.255.255` works on most networks; on two laptops you can also use the LAN's broadcast address, e.g. `192.168.1.255` |
| `seeds` | Addresses this node also asks at start; the fallback when broadcast is blocked |
| `[timeouts]` | `discover_ms` 3000 (wait for answers), `heartbeat_ms` 500, `delayed_ms` 1000, `leader_timeout_ms` 2000 (suspected), plus connect and reconnect values |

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
| Two nodes both say they are leader for a long time | They cannot reach each other over TCP. Check firewall and `advertise_host`. |
