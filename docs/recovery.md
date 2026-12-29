# How the group recovers from crashes and network splits

This page explains phase 5 in simple words. The code is in
`src/dchat/replication/recovery.py` and `primary_backup.py`. To watch it live, run
`python scripts/demo.py` ([running.md, section 12](running.md#12-the-browser-demo-kill-restart-and-cut-off-nodes)).

## The one idea behind everything: majorities overlap

A message is **committed** when a majority of the group has saved it, and only then do
users see it. In a group of three, a majority is two nodes.

Take any two majorities of the same group: they always share at least one node.
So if a message was committed, **every later majority contains a node that has it**.
All rules below use this.

Crashed nodes still count as members. The group is still three when one is down,
so the majority stays two.

## 1. The leader crashes

| Time | What happens |
| --- | --- |
| 0 s | node-c, the leader, is killed. Its heartbeats stop |
| about 2 s | node-a and node-b suspect it and start a Bully election |
| about 3 s | node-b has the highest rank left. It wins and takes the next epoch number |
| right after | node-b **collects state**, then starts to number messages |

**Why collect state?** node-c may have crashed in the middle of a message. Example:

1. node-c gives a message number 105, saves it and sends it out.
2. node-a saves it. That makes two of three, so 105 is committed and users see it.
3. node-c crashes before node-b has received 105.
4. node-b becomes leader. Its own database ends at 104!

If node-b trusted its own database, it would give number 105 to another message, and
users would see two different histories. So it does this first:

1. It sends **STATE_QUERY** ("what do you have from 105 on?") to everybody.
2. node-a answers with **STATE_REPORT**: "I have 105, here it is."
3. node-b now has reports from two of three nodes, itself included. That is a majority, so no
   committed message can be missing.
4. It saves 105, sends it to everybody **with the same number**, and goes on with 106.

**What if only node-c had 105?** Then it was never committed and nobody has seen it. node-b
uses number 105 for the next message. The node where the lost message was typed still
has it in its outbox and sends it again, so it gets a new number. When node-c comes back,
its old 105 is replaced.

**What if two reports disagree about a number?** Every saved message has a **stamp**: the
epoch and rank of the leader that sent it. The newer stamp wins.

## 2. A node comes back

1. It opens its own SQLite file and knows how far it got, for example up to 5.
2. It finds the group and follows the current leader.
3. The leader's heartbeat says "committed up to 15".
4. It sends **SYNC_REQUEST** ("I have everything up to 5") and gets **SYNC_RESPONSE** with
   6 to 15. Many messages come in batches of up to 200.
5. If it has a higher rank than the leader, it takes over now. Never before step 4.

NACK does a different job: it asks for single messages that got lost while the node was running.

## 3. The network splits

Nothing crashes, but node-c cannot reach node-a and node-b any more.

| | node-c alone | node-a and node-b |
| --- | --- | --- |
| Leader | node-c still thinks it leads | node-b is elected, with a newer epoch |
| Who answers it | nobody: 1 of 3, no majority | node-a: 2 of 3, a majority |
| New messages | not numbered, not shown; they wait | numbered and shown as usual |

Two leaders at once is a known weakness of the Bully algorithm. It does no harm here,
because of two rules:

- a new leader may number messages only after a majority has reported to it;
- a leader that gets no answers from a majority for 2 s stops numbering.

At most one side can have a majority, so at most one side can go on. In a 2 + 2 split
of four nodes, neither side can, and everything waits.

**After the repair,** node-c hears from a leader with a newer epoch. It steps down, fetches
what it missed, and takes over again because of its rank. The message that waited on
it now gets a number and appears everywhere.

## 4. All nodes crash

Every node saves a message to disk before it confirms it, so the history is still
there. A node also saves **who belongs to the group**. If node-c starts first, it knows that
it is one of three. It may win its election, but it numbers nothing until a second node
reports. If that one knows more messages, node-c learns them first.

## Questions the professor may ask

**Can a message that a user has seen disappear or change its number?**
Not as long as the disks survive. It was on a majority, and every later leader asks a majority.

**What does it cost?** While fewer than a majority are running, nobody can send
messages. We choose a correct history over always being available.

**Why is an old leader harmless when it wakes up?** Its messages carry an old epoch. The
others ignore them, so it never gets a majority of confirmations.

**Is this Raft?** No. The leader is chosen by the Bully algorithm: the highest rank wins, not a
vote and not the longest log. The safety comes from collecting state after the election.
Like Raft and Paxos, it relies on overlapping majorities.

**What do you not handle?** Nodes that lie (Byzantine faults), lost disks, and
a brand-new node that starts while cut off: it does not know the others yet and forms its own
group. The full list is in [progress.md](progress.md#phase-5-report).
