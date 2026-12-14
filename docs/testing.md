# How to test the project

This page lists every check that exists today (phases 1 and 2). Do the setup in
[running.md](running.md) first and activate the venv.

## 1. Run all checks (the same four as CI)

```bash
ruff check .            # lint: finds bugs and bad style
ruff format --check .   # checks the code formatting
mypy src                # type checker (strict mode)
pytest -v               # all automated tests
```

Expected result on 14 Dec 2026: ruff and mypy report no problems, and pytest
prints `74 passed` in about 12 seconds. (Two discovery tests are *skipped*
instead of passed on a machine where UDP broadcast cannot reach the machine
itself, for example with no network at all. On GitHub they run.)

GitHub runs the same four commands on every pull request and every push to
`main` (see `.github/workflows/ci.yml`). A pull request is only merged when
they pass.

## 2. Run only some tests

```bash
pytest tests/unit                         # fast tests of single pieces
pytest tests/election                     # failure detector and the stand-in leader rule
pytest tests/network                      # real TCP and UDP sockets inside one process
pytest tests/failure                      # starts real node processes
pytest tests/unit/test_framing.py -v      # one file
pytest -k reconnect -v                    # every test with "reconnect" in its name
```

## 3. What the 74 tests check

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

### `tests/unit/test_messages.py` (17 tests): message envelope

- a correct HELLO message is accepted;
- every message type from our protocol design exists in the code;
- envelopes with wrong or missing fields are refused (6 different broken cases plus a missing-field case);
- a HELLO payload is refused if the message type is not HELLO;
- a GROUP_VIEW is checked: a good one is accepted, an unknown status (`red`)
  or an empty member list is refused;
- broken HEARTBEAT, HEARTBEAT_ACK, DISCOVER, JOIN_REQUEST and DISCOVER_REPLY
  payloads are refused (5 cases);
- a UDP datagram survives encode and decode, and garbage datagrams (not JSON,
  not an object, not UTF-8, too big) are refused.

### `tests/unit/test_group_view.py` (6 tests): the group view (R5)

- a new leader numbers its view above every view number it has seen;
- a join adds a member and adds 1 to the view number; the same join again changes nothing;
- a status change adds 1 to the view number, and an `offline` member stays in the view;
- a member only accepts a view with a higher number than the one it has;
- the leader can renumber above a number a member reports;
- members are listed by rank.

### `tests/election/test_heartbeat.py` (7 tests): failure detector (R6)

These use a fake clock, so they run in microseconds.

- silence moves a peer from healthy (up to 1 s) to delayed (1 to 2 s) to suspected (over 2 s);
- hearing from a peer again makes it healthy again;
- a closed connection means offline;
- silence is counted from when we start watching a peer, not from 0;
- time-outs in the wrong order are refused;
- the heartbeat timer fires every 500 ms;
- the stand-in leader rule picks the highest reachable rank.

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

### `tests/network/test_discovery.py` (7 tests): phase 2 acceptance (R4 to R6)

These start 3 or 4 real nodes inside one Python process, with real TCP and UDP
sockets and short time-outs (heartbeat 100 ms, suspected after 600 ms). Each
test uses its own cluster name and UDP port, so tests cannot hear each other.

- **node-d, started last with no seeds, finds the cluster by UDP broadcast**;
  all four nodes end with the same view number, node-d leads, all healthy;
- **with broadcast off, node-d finds the cluster through one seed** (node-a)
  and learns node-b and node-c from node-a's answer; same view everywhere;
- the view number keeps growing when a new leader takes over;
- a stopped leader stays in everyone's view as `offline`, and node-b takes over;
- a member that stops answering heartbeats goes healthy, delayed, then
  suspected in the leader's view, and the other members get that view too;
- a node with another cluster name on the same UDP port is not discovered;
- a leader that stops sending heartbeats is passed over (node-b leads), and
  leads again once it sends heartbeats again.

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
| M1 | `python scripts/start_cluster.py node-a node-b node-c` | 6 lines `HELLO accepted from`, each node names the other two |
| M2 | Crash and reconnect, see [running.md section 4](running.md#4-manual-demo-crash-and-reconnect) | `link from node-b closed`, then `HELLO accepted from node-b` again after restart |
| M3 | After M1, open `data/logs/node-a.jsonl` | One JSON object per line with `node`, `role`, `epoch`, `msg` |
| M4 | Change `tcp_port` in a copy of a config to `99999` and start it | `cannot start: ...` naming the bad value, and the node exits |
| M5 | After M1, start node-d: [running.md section 4](running.md#4-demo-a-new-node-finds-the-cluster-by-udp-broadcast) | node-d says `found the cluster through UDP broadcast`; all four print the same `group view N`, leader node-d |
| M6 | Seed fallback: [running.md section 5](running.md#5-demo-the-same-with-broadcast-off-seed-fallback) | node-d says `UDP discovery off`, then `found the cluster through TCP`; same view number everywhere |
| M7 | Ctrl+C the leader | others print `link from ... closed`, a new leader, and a view with the old leader `offline` |
| M8 | Freeze the leader for 4 s: [running.md section 6](running.md#6-demo-heartbeats-and-peer-health) | `looks delayed` after about 1 s, `is suspected` after about 2 s, next rank leads; the frozen node leads again after it wakes |

## 5. Not testable yet

The Bully election and epochs, chat messages, ordering, replication, the
database and the browser interface are not built, so there is nothing to test
for them. Discovery on two physical laptops has not been tried yet (phase 7).
See [progress.md](progress.md) for the plan.
