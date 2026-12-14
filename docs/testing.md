# How to test the project

This page lists every check that exists today (phase 1). Do the setup in
[running.md](running.md) first and activate the venv.

## 1. Run all checks (the same four as CI)

```bash
ruff check .            # lint: finds bugs and bad style
ruff format --check .   # checks the code formatting
mypy src                # type checker (strict mode)
pytest -v               # all automated tests
```

Expected result on 14 Dec 2026: ruff and mypy report no problems, and pytest
prints `46 passed` in about one second.

GitHub runs the same four commands on every pull request and every push to
`main` (see `.github/workflows/ci.yml`). A pull request is only merged when
they pass.

## 2. Run only some tests

```bash
pytest tests/unit                         # fast tests of single pieces
pytest tests/network                      # real TCP sockets inside one process
pytest tests/failure                      # starts real node processes
pytest tests/unit/test_framing.py -v      # one file
pytest -k reconnect -v                    # every test with "reconnect" in its name
```

## 3. What the 46 tests check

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

### `tests/unit/test_messages.py` (10 tests): message envelope

- a correct HELLO message is accepted;
- every message type from our protocol design exists in the code;
- envelopes with wrong or missing fields are refused (6 different broken cases plus a missing-field case);
- a HELLO payload is refused if the message type is not HELLO.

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

### `tests/failure/test_processes.py` (1 test): real processes

- starts three real node processes on free ports and checks in their logs that
  every node accepted a HELLO from the other two.

## 4. Manual checks

Do these by hand before a demo. Each one takes about a minute.

| # | What to do | What you should see |
| --- | --- | --- |
| M1 | `python scripts/start_cluster.py node-a node-b node-c` | 6 lines `HELLO accepted from`, each node names the other two |
| M2 | Crash and reconnect, see [running.md section 4](running.md#4-manual-demo-crash-and-reconnect) | `link from node-b closed`, then `HELLO accepted from node-b` again after restart |
| M3 | After M1, open `data/logs/node-a.jsonl` | One JSON object per line with `node`, `role`, `epoch`, `msg` |
| M4 | Change `tcp_port` in a copy of a config to `99999` and start it | `cannot start: ...` naming the bad value, and the node exits |

## 5. Not testable yet

Leader election, heartbeats, UDP discovery, chat messages, ordering,
replication, the database and the browser interface are not built, so there
is nothing to test for them. See [progress.md](progress.md) for the plan.
