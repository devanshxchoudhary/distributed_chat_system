# How to test the project

This page lists every check that exists today (phases 1 to 6). Do the setup in
[running.md](running.md) first and activate the venv.

## 1. Run all checks (the same four as CI)

```bash
ruff check .            # lint: finds bugs and bad style
ruff format --check .   # checks the code formatting
mypy src                # type checker (strict mode)
pytest -v               # all automated tests
```

Once, before the first run, install the browser for the 12 tests in `tests/e2e`:

```bash
python -m pip install -e ".[dev,e2e]"
python -m playwright install chromium
```

Without it these 12 tests are skipped, and the other 206 still run.

Expected result on 29 Dec 2026: ruff and mypy report no problems, and pytest
prints `218 passed` in about 5 minutes. (Two discovery tests are *skipped*
instead of passed on a machine where UDP broadcast cannot reach the machine
itself, for example with no network at all. On GitHub they run.)

GitHub runs the same four commands on every pull request and every push to
`main` (see `.github/workflows/ci.yml`), with the browser tests. It also builds the web pages
and checks that `web/dist` is the result of `web/src`. A pull request is only merged when
they pass.

## 2. Run only some tests

```bash
pytest tests/unit                         # fast tests of single pieces
pytest tests/election                     # failure detector, Bully election, epochs, rejoin
pytest tests/network                      # real TCP and UDP sockets inside one process
pytest tests/multicast                    # sequencer, hold-back queue, majority, 20% loss (~1 s)
pytest tests/failure                      # crashes, restarts, network splits (~2 min)
pytest tests/e2e                          # a real browser against real nodes (~3 min)
DCHAT_RANDOM_RUNS=1000 pytest tests/failure/test_random_crashes.py    # 1,000 random runs (~3 min)
DCHAT_FAILOVER_RUNS=20 pytest tests/failure/test_leader_takeover.py   # the kill 20 times (~3 min)
pytest tests/unit/test_framing.py -v      # one file
pytest -k reconnect -v                    # every test with "reconnect" in its name
```

## 3. What the 218 tests check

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

### `tests/unit/test_messages.py` (37 tests): message envelope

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
  not an object, not UTF-8, too big) are refused;
- phase 4: correct CLIENT_FORWARD, CLIENT_ACK, MULTICAST, ACK, NACK and COMMIT
  messages are accepted, and 8 broken ones are refused: an empty message, a
  message over 2,000 characters, an unknown CLIENT_ACK status, number 0, an ACK
  without `stored_seq`, a backwards NACK, a NACK asking for over 200 numbers,
  and a negative COMMIT;
- phase 5: correct STATE_QUERY, STATE_REPORT, SYNC_REQUEST and SYNC_RESPONSE
  messages are accepted, and 5 broken ones are refused.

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

### `tests/election/test_epochs.py` (9 tests): epochs (R9)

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
  again with an even newer epoch;
- after a restart a node accepts the leader it followed last, but no older one;
- a leader that hears of a newer epoch wins again above it, instead of
  announcing its old epoch.

### `tests/election/test_bully_rejoin.py` (3 tests): takeover only after syncing (R8)

Real TCP sockets, nodes inside one process. Each test checks the order of the
node's own events.

- **node-c crashes, node-b leads; node-c restarts** and does exactly:
  discovery finished, follows node-b (with node-b's epoch), in sync, and only
  then becomes leader with a newer epoch;
- **node-d joins with the highest rank:** same order, and its epoch is one above node-c's;
- **node-a (lowest rank) restarts:** it syncs and stays a backup; nobody
  holds an election and the epoch does not change.

### `tests/unit/test_database.py` (8 tests): each node's SQLite file (R18)

- a new file gets its tables, WAL mode and `synchronous=FULL` (a write is on
  disk before we send an ACK), and the folder is created if missing;
- the node's uuid, the epoch, the committed and delivered numbers and the
  messages are still there after closing and opening the file again;
- `message_id` is UNIQUE: the same message cannot be stored twice, and a
  refused insert leaves nothing behind;
- replacing a message (a newer leader's message for an uncommitted number)
  happens in one transaction and frees the old number;
- reading a range of messages and the highest number;
- only committed messages and those from our present leader count as confirmed;
- the group view and the last leader survive a restart;
- a database from phase 4 is upgraded and keeps its messages.

### `tests/multicast/test_reliable.py` (9 tests): phase 4 acceptance (R11, R12)

These run `replication/primary_backup.py` on an in-memory network with a fake
clock (`tests/support/fake_chat_net.py`) that **loses 20% of all messages**
(MULTICAST, ACK, NACK, COMMIT, CLIENT_FORWARD, HEARTBEAT, everything) and
**shuffles** the order of the messages of each step.

- **3 senders x 100 messages with 20% loss** (5 runs with different random
  seeds): every node delivers the same 300 messages in the same order, numbers
  exactly 1..300, no duplicates, nothing lost, and all three databases hold the
  same history. The test also checks that messages really were lost and
  repaired: there were retransmissions, NACKs and ignored duplicates;
- the same with 5 nodes, 40 messages each;
- with no loss, nothing is retransmitted and nobody sends NACK;
- **an ACK is only sent after the message is in the sender's SQLite** (R18);
- a backup that is cut off misses 30 messages (the other two still commit,
  because they are a majority), and catches up by NACK when it is back.

### `tests/multicast/test_sequencer.py` (3 tests): the sequencer (R10)

- numbers are 1, 2, 3 and each message is saved;
- a message sent twice keeps its first number and is not saved twice;
- numbering and the duplicate check go on correctly after a restart.

### `tests/multicast/test_holdback.py` (4 tests): the hold-back queue (R12)

- messages that arrive as 3, 1, 4 are delivered as 1, then 2, 3, 4 once 2 arrives;
- nothing is delivered before it is committed, and nothing twice;
- a commit number above what the node holds shows a gap (and the NACK range is limited);
- after a restart the queue is rebuilt from the saved numbers.

### `tests/multicast/test_majority.py` (12 tests): majority commit (R13, R17)

- the majority formula for 1 to 7 members (3 -> 2, 4 -> 3, 5 -> 3, 7 -> 4);
- "committed up to N" needs a majority holding every number up to N;
- a leader whose backups have just gone numbers and saves a message but never
  commits or delivers it;
- leader plus one backup is enough in a group of three;
- a crashed member still counts in the group size: in a group of four, two
  nodes are not enough, three are;
- a leader without a majority for 2 s stops numbering; the message waits and is
  numbered once a majority answers again;
- a backup's message also waits while its leader has no majority.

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

### `tests/failure/test_state_collection.py` (9 tests): a new leader collects state (R15)

Whole nodes on an in-memory network with a fake clock (`tests/support/fake_cluster.py`).

- merging the reports: the newer stamp wins, the history ends at the first number
  nobody has, one message never counts twice, batches stay below the size limit;
- **the example of [recovery.md](recovery.md):** the leader crashes when its message
  has reached only one backup, and the *other* backup becomes leader. It learns the
  message first, and the message keeps its number;
- a message that only the crashed leader had was never shown; its number is used
  again, and the sender sends the message again;
- a new leader without reports from a majority numbers nothing;
- all nodes crash, and the one with the oldest history starts first: it waits for a
  second node and learns the missing message from it;
- a restarted node does not help the older of two leaders.

### `tests/failure/test_random_crashes.py` (20 tests): random crashes and splits

The strictest test we have. Each run plays 40 seconds of random kill -9, restarts,
network splits, lost and late messages in a group of 3 or 5 nodes, while users keep typing.
Then everything is repaired. It checks **at every delivery** that no two nodes
ever show different messages under one number, and at the end that nothing was lost,
doubled or reordered. 20 random seeds run by default; on 28 Dec 2026 we also ran
seeds 1 to 1,000 on the final code: all passed.

To see that the test can fail, we switched off the safety rules one by one
in a copy of the code and ran 150 seeds each. It failed every time:

| Rule switched off | Runs that failed |
| --- | --- |
| New leader does not wait for a majority of reports | 135 of 150 |
| Leftovers of an older leader count as confirmed | 133 of 150 |
| A restarted node forgets the group's members | 85 of 150 |
| Newer stamps do not win when reports are merged | 59 of 150 |
| The sender forgets a message as soon as it is numbered | 58 of 150 |
| A restarted node forgets which leader it followed | 10 of 150 |
| Nothing switched off | 0 of 150 |

### `tests/failure/test_restart.py` (2 tests): catching up (R16)

Real TCP, three nodes in one process.

- a backup that missed 450 messages fetches them with SYNC_REQUEST in batches;
- all three nodes stop and start again: the history is still there and the
  numbering goes on.

### `tests/failure/test_partition.py` (2 tests): network split 2 + 1 (R17)

Real TCP, three nodes in one process. Once the leader is alone, once a backup.
The single node delivers and numbers nothing and reports no majority; the other
two go on. After the repair all three have the same history, including the message
that waited on the small side.

### `tests/failure/test_simulate_failure.py` (4 tests): phase 5 acceptance

Runs the four scenarios of `scripts/simulate_failure.py` with real processes and
kill -9: `leader-crash`, `backup-crash`, `partition` and `all-crash`.

### `tests/network/test_api.py` (3 tests): the HTTP API of a node

- status, sending a message and reading it back; an empty message is refused;
- the split command answers 403 unless the node was started with `--allow-fault-commands`;
- a port that is already in use gives an error at start.

### `tests/network/test_websocket.py` (10 tests): browsers and nodes (R19 to R21)

Real nodes and real WebSockets, but a small Python client instead of a browser
(`tests/support/browser.py`).

- two clients on different nodes get the same 40 messages in the same order, and a late one gets them all;
- the status names the leader, all nodes and who is online on every node;
- **a client whose node stops goes on at another node** and misses and repeats nothing;
- **a message sent again through two other nodes is delivered once**;
- without a majority the answer is `no_majority`, and the message is delivered later;
- during a network split a client moves from the small to the big side and sends its message
  again; after the repair it is there once;
- five kinds of bad messages get an ERROR and the connection goes on; the first message must be CLIENT_HELLO;
- pages from other web sites are refused, pages from our own nodes are not;
- `/status` and `/events` report the election, the recovery and a stopped member.

### `tests/e2e/` (12 tests): a real browser (R19 to R21, phase 6 acceptance)

Chromium, controlled by Playwright, against three real node processes with the real time-outs.

- `test_chat.py` (3): two browsers write at the same time and show **the same order**; text that
  looks like HTML is shown as text; without a majority the page says so and keeps the message, also
  over a reload;
- `test_failover.py` (5): **kill -9 of the browser's node in the middle of 40 messages**, once a
  backup and once the leader: both browsers end with the same numbers 1 to 40. A frozen node is left
  after 3 s. All nodes die and two come back: the page finds them. A user moves by hand;
- `test_dashboard.py` (3): **a killed node is red within 2 s**, and the new leader and its epoch
  appear; the dashboard goes on when the node it was loaded from dies; a cut-off leader is shown with
  `Leader, no majority`;
- `test_lab.py` (1): clicks through all four guided demos of `scripts/demo.py` to the end.

### `tests/failure/test_leader_takeover.py` (1 test): phase 3 acceptance (R7)

Runs `scripts/failover_trial.py` once: three real node processes with the real
time-outs, kill -9 of the leader node-c, and a check in the JSON logs that
node-a and node-b both follow **node-b** in a newer epoch within **5 s**, and
that the leader does not change again in the next second. With
`DCHAT_FAILOVER_RUNS=20` it repeats this 20 times. The script on its own
(`python scripts/failover_trial.py --runs 20`) prints a table; our result is in
[evidence/phase3-failover-20-runs.txt](evidence/phase3-failover-20-runs.txt).

### `tests/failure/test_backup_copy.py` (4 tests): chat over real TCP (R14, R18, R9)

Three nodes inside one process with real sockets and short time-outs.

- every node sends 10 messages: all three deliver the same 30 in the same
  order, and all three databases hold the full history (R14);
- a backup is stopped, 5 messages are sent without it, and it is started
  again: it keeps its uuid and its old history from SQLite, and catches up
  on the 5 it missed (with SYNC_REQUEST since phase 5);
- the epoch is saved: the leader restarted alone reads it from its file and
  wins with the next epoch, without any peer to learn it from;
- the highest node comes back after missing 5 messages: it fetches them
  **before** it takes over (it is in sync with node-b first), and numbering
  goes on at 9 with no conflict.

### `tests/failure/test_kill9.py` (1 test): kill -9 with real processes (R18)

Runs `scripts/order_check.py --messages 30 --kill node-a`: three real node
processes, 30 messages typed into each, node-a killed with SIGKILL in the
middle of the traffic. Its database must open and agree with the others; after
a restart all three must hold and deliver the same 90 messages in the same order.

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
| M11 | Chat in three terminals: [running.md section 9](running.md#9-demo-chat-messages-in-one-order-on-every-node) | every terminal prints the same `DELIVER #N user: text` lines in the same order |
| M12 | Ctrl+C the leader while chatting, type a line, then restart it: [running.md section 10](running.md#10-demo-the-leader-crashes-while-people-chat) | the line typed during the election is delivered with the next number; the restarted node prints `gap: missing ...; NACK`, `in sync ... messages up to #N`, then takes over |
| M13 | `python scripts/order_check.py` and `python scripts/order_check.py --kill node-a` | `ok: all three nodes stored and delivered the same 300 messages ...` both times |
| M14 | Start all three with `--chat` (M11), wait for `in sync`, Ctrl+C node-a and node-b, wait 3 s, type a line in node-c | node-c prints `NO MAJORITY` and does not number the line. Start node-b again: the line is numbered, and both print `DELIVER #N` |
| M15 | `python scripts/demo.py`, guided demo **Leader crash**: [running.md section 12](running.md#12-the-browser-demo-kill-restart-and-cut-off-nodes) | all 5 steps get a tick; node-b leads about 3 s after the kill; at the end all three rows look the same |
| M16 | Guided demo **Missed messages** | the row of node-a stops during the ten messages and fills up after its restart |
| M17 | Guided demo **Network split** | node-c shows `Leader, no majority` and 1 waiting message; after the repair all three rows look the same |
| M18 | `python scripts/simulate_failure.py leader-crash`, then `backup-crash`, `partition`, `all-crash` | each ends with `ok: ...` |
| M19 | While node-a runs, open `http://127.0.0.1:8001/status` | its role, epoch, leader and message numbers as JSON |
| M20 | Chat in two browser tabs, then stop alice's node: [running.md section 13](running.md#13-chat-in-the-browser-and-the-dashboard) | alice's page names the node it moved to; both tabs show the same messages and numbers |
| M21 | Keep the dashboard open while you do M20 | the stopped node turns red at once; if it led, a new leader appears after about 3 s |
| M22 | `python scripts/demo.py`, guided demo **Browser moves**, with the chat window next to it | all 5 steps get a tick, and the chat window says that it was moved |

## 5. Not testable yet

- The browser tests only use Chromium. Firefox and Safari have not been tried.
- Nothing has been tried on two physical laptops yet, including a real network
  split between them (phase 7).
