# How to test the project

This page lists every check that exists today (phases 1 to 3). Do the setup in
[running.md](running.md) first and activate the venv.

## 1. Run all checks (the same four as CI)

```bash
ruff check .            # lint: finds bugs and bad style
ruff format --check .   # checks the code formatting
mypy src                # type checker (strict mode)
pytest -v               # all automated tests
```

Expected result on 14 Dec 2026: ruff and mypy report no problems, and pytest
prints `98 passed` in about 30 seconds. (Two discovery tests are *skipped*
instead of passed on a machine where UDP broadcast cannot reach the machine
itself, for example with no network at all. On GitHub they run.)

GitHub runs the same four commands on every pull request and every push to
`main` (see `.github/workflows/ci.yml`). A pull request is only merged when
they pass.

## 2. Run only some tests

```bash
pytest tests/unit                         # fast tests of single pieces
pytest tests/election                     # failure detector, Bully election, epochs, rejoin
pytest tests/network                      # real TCP and UDP sockets inside one process
pytest tests/failure                      # starts real node processes (incl. one leader kill)
DCHAT_FAILOVER_RUNS=20 pytest tests/failure/test_leader_takeover.py   # the kill 20 times (~3 min)
pytest tests/unit/test_framing.py -v      # one file
pytest -k reconnect -v                    # every test with "reconnect" in its name
```

## 3. What the 98 tests check

### `tests/unit/test_framing.py` (9 tests): TCP framing

TCP is a stream of bytes with no message borders. We put a 4-byte length in
front of each JSON message. These tests check that:

- a message survives encode and decode, including non-English characters;
- a message that arrives one byte at a time is still read correctly;
- several messages that arrive in one chunk are split correctly;
- bad JSON is dropped and the next message is still read (the stream stays in sync);
- JSON that is not an object, and bytes that are not valid UTF-8, are refused;
- a length above the limit is refused before reading the body, and we cannot send one either;
- a peer that disconnects in the middle of a message gives a clear error.

### `tests/unit/test_messages.py` (22 tests): message envelope

- a correct HELLO message is accepted;
- every message type from our protocol design exists in the code;
- envelopes with wrong or missing fields are refused (6 different broken cases plus a missing-field case);
- a HELLO payload is refused if the message type is not HELLO;
- a GROUP_VIEW is checked: a good one is accepted, an unknown status (`red`)
  or an empty member list is refused;
- broken HEARTBEAT, HEARTBEAT_ACK, DISCOVER, JOIN_REQUEST and DISCOVER_REPLY
  payloads are refused, and so are a HEARTBEAT without the leader's rank, an
  ELECTION without a rank, an ANSWER with rank 0 and a COORDINATOR with an
  extra epoch field (the epoch belongs in the envelope) (9 cases);
- correct ELECTION, ANSWER and COORDINATOR messages are accepted;
- a UDP datagram survives encode and decode, and garbage datagrams (not JSON,
  not an object, not UTF-8, too big) are refused.

### `tests/unit/test_group_view.py` (6 tests): the group view (R5)

- a new leader numbers its view above every view number it has seen;
- a join adds a member and adds 1 to the view number; the same join again changes nothing;
- a status change adds 1 to the view number, and an `offline` member stays in the view;
- a member only accepts a view with a higher number than the one it has;
- the leader can renumber above a number a member reports;
- members are listed by rank.

### `tests/election/test_heartbeat.py` (6 tests): failure detector (R6)

These use a fake clock, so they run in microseconds.

- silence moves a peer from healthy (up to 1 s) to delayed (1 to 2 s) to suspected (over 2 s);
- hearing from a peer again makes it healthy again;
- a closed connection means offline;
- silence is counted from when we start watching a peer, not from 0;
- time-outs in the wrong order are refused;
- the heartbeat timer fires every 500 ms.

### `tests/election/test_bully.py` (10 tests): the Bully election (R7)

These run `election/bully.py` on an in-memory network with a fake clock
(`tests/support/fake_bully_net.py`), so a whole election takes milliseconds and
gives the same result every time.

- with node-d crashed, an election started by node-a ends with node-c (the
  highest rank alive) as everyone's leader, in epoch 1;
- ELECTION only goes to higher ranks, and ANSWER comes back from them;
- a node with nobody above it wins after the 1 s ANSWER time-out, not before;
- an ANSWER with no COORDINATOR after it restarts the election after 3 s, and
  the node then wins;
- a live leader that gets ELECTION answers and announces itself again, with
  no new epoch;
- each new leader gets a higher epoch (1, 2, 3 as leaders crash one by one);
- all four nodes starting an election at the same time still agree on one leader;
- a lower rank's COORDINATOR cannot stop a higher node's running election
  (this was a real bug found by the 20-run trial, see decisions.md D10);
- a takeover election is not stopped by the old leader's HEARTBEAT or COORDINATOR;
- a node that may not start an election yet (still syncing) only answers.

### `tests/election/test_epochs.py` (7 tests): epochs (R9)

- a newer epoch wins even from a lower rank; the rank only breaks a tie;
- a claim from an older epoch is ignored and does not change the leader;
- a newer claim replaces the leader, also when it comes as a HEARTBEAT;
- the next epoch is above every epoch the node has ever seen;
- only COORDINATOR ends a running election, a HEARTBEAT does not;
- **a real node drops a HEARTBEAT and a GROUP_VIEW with an old epoch** (its
  leader and view stay the same, and both are counted);
- **a frozen leader** (real sockets; it handles no events for a while) is
  replaced by node-b with a newer epoch; when it wakes up, its old-epoch
  HEARTBEAT is ignored by node-a, and it follows node-b, syncs, and takes over
  again with an even newer epoch.

### `tests/election/test_bully_rejoin.py` (3 tests): takeover only after syncing (R8)

Real TCP sockets, nodes inside one process. Each test checks the order of the
node's own events.

- **node-c crashes, node-b leads; node-c restarts** and does exactly:
  discovery finished, follows node-b (with node-b's epoch), in sync, and only
  then becomes leader with a newer epoch;
- **node-d joins with the highest rank:** same order, and its epoch is one above node-c's;
- **node-a (lowest rank) restarts:** it syncs and stays a backup; nobody
  holds an election and the epoch does not change.

### `tests/unit/test_config.py` (10 tests): config files

- all four shipped config files load, and their ranks and ports do not clash;
- missing optional values get defaults;
- 6 kinds of bad values are refused (for example a bad port or `0.0.0.0` as advertise address);
- a missing required key is refused;
- `host:port` strings are split correctly.

### `tests/unit/test_logger.py` (3 tests): logs

- each console line shows node, role and epoch;
- the in-memory event list is numbered and never grows past its limit;
- lines from the network code still name the node.

### `tests/network/test_tcp.py` (13 tests): our TCP layer

These start real TCP servers on this machine.

- two nodes exchange HELLO in both directions;
- messages arrive in the order they were sent;
- the connection is closed on a bad HELLO: wrong cluster, sender not equal to
  node id, our own node id, first message not a HELLO, first message not JSON (5 tests);
- a second node with the same id but a different uuid is refused;
- a bad message after HELLO is dropped and the connection keeps working;
- an oversize message closes the connection;
- a link reconnects after the peer restarts;
- dialling an address where nobody listens keeps retrying with backoff;
- when the send queue is full, the oldest message is dropped.

### `tests/network/test_discovery.py` (6 tests): phase 2 acceptance (R4 to R6)

These start 3 or 4 real nodes inside one Python process, with real TCP and UDP
sockets and short time-outs (heartbeat 100 ms, suspected after 600 ms). Each
test uses its own cluster name and UDP port, so tests cannot hear each other.

- **node-d, started last with no seeds, finds the cluster by UDP broadcast**;
  all four nodes end with the same view number, node-d leads (by Bully, after
  syncing), all healthy;
- **with broadcast off, node-d finds the cluster through one seed** (node-a)
  and learns node-b and node-c from node-a's answer; same view everywhere;
- the view number keeps growing when a new leader takes over;
- a stopped leader stays in everyone's view as `offline`, and node-b takes over;
- a member that stops answering heartbeats goes healthy, delayed, then
  suspected in the leader's view, and the other members get that view too;
- a node with another cluster name on the same UDP port is not discovered (it
  elects itself in its own cluster).

The phase 2 test "a silent leader is passed over" is replaced by the frozen
leader test in `test_epochs.py`, because Bully now does that job.

### `tests/failure/test_leader_takeover.py` (1 test): phase 3 acceptance (R7)

Runs `scripts/failover_trial.py` once: three real node processes with the real
time-outs, kill -9 of the leader node-c, and a check in the JSON logs that
node-a and node-b both follow **node-b** in a newer epoch within **5 s**, and
that the leader does not change again in the next second. With
`DCHAT_FAILOVER_RUNS=20` it repeats this 20 times. The script on its own
(`python scripts/failover_trial.py --runs 20`) prints a table; our result is in
[evidence/phase3-failover-20-runs.txt](evidence/phase3-failover-20-runs.txt).

### `tests/failure/test_processes.py` (2 tests): real processes

- starts three real node processes on free ports and checks in their logs that
  every node accepted a HELLO from the other two;
- **phase 2 acceptance with real processes:** starts node-a, node-b and
  node-c, waits, then starts node-d with no seeds. Checks in the JSON logs
  that node-d says `found the cluster through UDP broadcast` and that all four
  nodes' last `group view` number is the same.

## 4. Manual checks

Do these by hand before a demo. Each one takes about a minute.

| # | What to do | What you should see |
| --- | --- | --- |
| M1 | `python scripts/start_cluster.py node-a node-b node-c` | ELECTION and ANSWER lines, then `we are the leader, epoch 1` on node-c and `in sync with leader node-c` on the others ([running.md section 2](running.md#2-run-three-nodes-with-one-command)) |
| M2 | Ctrl+C one backup, start it again | `link from ... closed`, then `HELLO accepted from ...` and `in sync with leader` again after the restart |
| M3 | After M1, open `data/logs/node-a.jsonl` | One JSON object per line with `node`, `role`, `epoch`, `event`, `peer`, `msg` |
| M4 | Change `tcp_port` in a copy of a config to `99999` and start it | `cannot start: ...` naming the bad value, and the node exits |
| M5 | After M1, start node-d: [running.md section 4](running.md#4-demo-a-new-node-finds-the-cluster-by-udp-broadcast-then-takes-over) | node-d says `found the cluster through UDP broadcast`, `in sync with leader node-c`, then `we are the leader, epoch 2`; all four print the same `group view N` |
| M6 | Seed fallback: [running.md section 5](running.md#5-demo-the-same-with-broadcast-off-seed-fallback) | node-d says `UDP discovery off`, then `found the cluster through TCP`; same view number everywhere |
| M7 | Ctrl+C the leader: [running.md section 6](running.md#6-demo-the-leader-crashes-bully-election) | about 2 s later `starting an election (leader ... silent for 2.0 s)`, about 1 s after that the highest rank left says `we are the leader` with the next epoch; the old leader stays in the view as `offline` |
| M8 | Freeze the leader for 4 s: [running.md section 7](running.md#7-demo-a-frozen-leader-old-epochs-and-taking-over-again) | `delayed`, `suspected`, an election and a new leader; after it wakes, `ignored: old epoch` warnings, then it follows, syncs and takes over with a newer epoch |
| M9 | Ctrl+C the leader, wait 5 s, start it again: [running.md section 8](running.md#8-demo-a-crashed-node-comes-back) | the restarted node prints `following leader`, `in sync with leader`, and only then `starting an election` and `we are the leader` |
| M10 | `python scripts/failover_trial.py --runs 20` (about 3 min) | 20 lines ending in `ok`, then `20 of 20 runs had node-b as new leader within 5 s` |

## 5. Not testable yet

Chat messages, ordering, replication, the database, the new leader's state
collection and the browser interface are not built, so there is nothing to
test for them. The network-split demo (2 + 1 nodes, only the majority side may
deliver) needs the majority rule of phases 4 and 5. Discovery and the election
on two physical laptops have not been tried yet (phase 7). See
[progress.md](progress.md) for the plan.
