# How to run the project

This page only describes what is built today (phase 1). Right now the nodes
start, connect to each other over our own TCP protocol, greet each other with
a HELLO message, and reconnect when a peer comes back. They do **not** elect a
leader, carry chat messages, or store anything in a database yet.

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
config files. Everything distributed is our own code.

Every time you open a new terminal, go to the project folder and activate the
virtual environment again (`source .venv/bin/activate`).

## 2. Run three nodes with one command

```bash
python scripts/start_cluster.py node-a node-b node-c
```

This starts three separate Python processes, one per node. Each one reads its
own file in `config/` (`node-a.toml`, `node-b.toml`, `node-c.toml`). Press
**Ctrl+C** to stop all of them.

What you should see (times and uuids will differ):

```
started node-a (pid 739)
started node-b (pid 740)
started node-c (pid 741)
10:46:48 INFO  [node-b starting epoch 0] started: rank 2, TCP 127.0.0.1:9002 (listening on 0.0.0.0), uuid e58a5380
10:46:48 INFO  [node-b net] dialling 127.0.0.1:9001
...
10:46:48 INFO  [node-c starting epoch 0] HELLO accepted from node-b (rank 2, 127.0.0.1:9002)
10:46:48 INFO  [node-a starting epoch 0] HELLO accepted from node-c (rank 3, 127.0.0.1:9003)
...
```

How to read a line: `[node-b starting epoch 0]` means "this line was written
by node-b, its role is `starting`, and its epoch is 0". The role stays
`starting` for now because there is no election yet (phase 3). Lines marked
`net` come from the network code.

**Success check:** each of the three nodes prints `HELLO accepted from` for
both other nodes, so 6 such lines in total.

## 3. Run each node in its own terminal

This is closer to the real demo, because you can stop and start nodes one by
one. Open three terminals, activate the venv in each, and run:

```bash
python scripts/start_node.py config/node-a.toml     # terminal 1
python scripts/start_node.py config/node-b.toml     # terminal 2
python scripts/start_node.py config/node-c.toml     # terminal 3
```

Add `--log-level DEBUG` at the end to also see every failed connect attempt
and retry.

There is also a fourth config, `config/node-d.toml` (rank 4), if you want to
try four nodes.

## 4. Manual demo: crash and reconnect

1. Start node-a and node-b in two terminals (step 3).
2. Both print `HELLO accepted from` the other one.
3. Press **Ctrl+C** in node-b's terminal. node-a prints
   `WARNING ... link from node-b closed`. node-a keeps trying to reach node-b
   in the background (0.1 s, 0.2 s, 0.4 s ... at most 2 s between tries).
4. Start node-b again. Within about 2 seconds both nodes print
   `HELLO accepted from` again.

We ran exactly this on 14 Dec 2026 and saw the output described above.

## 5. Where the logs go

Every node also writes one JSON line per log message to
`data/logs/<node-id>.jsonl`, for example `data/logs/node-a.jsonl`:

```json
{"ts": 1797245208.10, "level": "INFO", "node": "node-a", "role": "starting", "epoch": 0, "event": "node_started", "msg": "started: rank 1, ..."}
```

The `data/` folder is ignored by git. Delete it any time to start clean.

## 6. Config files

Each node has one TOML file in `config/`. The important fields:

| Field | Meaning |
| --- | --- |
| `node_id` | The node's name, for example `node-a` |
| `rank` | Its priority. The Bully election in phase 3 will pick the highest rank. |
| `cluster` | Nodes with a different cluster name are refused at HELLO |
| `advertise_host`, `tcp_port` | The address other nodes use to reach this node |
| `seeds` | The other nodes' addresses this node dials at start |
| `[timeouts]` | Connect time-out and reconnect backoff (heartbeat values are for phase 2) |

`udp_port`, `api_port` and `db_path` are already in the files but are not used
until later phases.

To run on two laptops, set `advertise_host` to the laptop's own LAN IP and the
`seeds` to the other laptop's IP. We have not tested this on two machines yet;
that is planned for phase 7.

## Common problems

| Problem | Fix |
| --- | --- |
| `cannot start: ...` | The config file has a bad value; the message says which one. |
| `address already in use` | An old node is still running. Stop it, or wait a few seconds. |
| `ModuleNotFoundError: dchat` or `pydantic` | Activate the venv and run the install command again. |
| A node only prints `dialling ...` | The other node is not running yet. It connects as soon as it starts. |
