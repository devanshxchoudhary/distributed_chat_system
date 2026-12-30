# The web pages: chat, dashboard, and browsers that move

How phase 6 works, in simple words. How to start it: [running.md](running.md), sections 12 and 13.

## Who talks to whom

```
 browser (React page)            node-a ─┐
      │  WebSocket /ws             │     │  our own TCP protocol
      └───────────────────────>  node-b ─┤  (election, multicast, recovery)
                                   │     │
                                 node-c ─┘
```

- A browser is connected to **one** node, client to server. Any node will do.
- The nodes talk to each other only through our own TCP protocol.
- The React page shows and sends messages. It takes no part in the election, the ordering or
  the copying. It does decide one thing: which node to try next when its own is gone.

Every node serves the page itself, from the built files in `web/dist`. FastAPI and Uvicorn
carry web pages and JSON; they solve none of our requirements.

## What browser and node say to each other

JSON text over a WebSocket. Code: `src/dchat/api/websocket.py` and `web/src/lib/chatClient.js`.

| Type | Direction | Meaning |
| --- | --- | --- |
| `CLIENT_HELLO` | browser to node | "I am alice, and the last number I saw is 41." Always first |
| `WELCOME` | node to browser | "I am node-a", plus everything in `CLIENT_STATUS` |
| `CLIENT_MESSAGE` | browser to node | A new message. The browser picks its `message_id` |
| `CLIENT_ACK` | node to browser | What the leader said: `accepted`, `duplicate` or `no_majority` |
| `MESSAGE_DELIVER` | node to browser | A delivered message with its number |
| `CLIENT_STATUS` | node to browser, every second | Leader, epoch, majority or not, all nodes, who is online |
| `ERROR` | node to browser | The message was refused, and why |

A browser never gets a message before a majority of the nodes has stored it.

## When the node of a browser dies

The page notices in one of two ways: the connection closes (a crash), or nothing has come for
3 seconds (a frozen node; normally there is a `CLIENT_STATUS` every second). It then tries the
other nodes, one after the other, until one says `WELCOME`. It knows them from `CLIENT_STATUS`.

Three rules make sure that nothing is lost and nothing comes twice:

1. **The page remembers the last number it saw.** It tells the new node, and the node sends
   everything after that number, in order. This is the only way a node ever sends messages, so
   missed messages and new ones cannot get mixed up.
2. **The page keeps what the user wrote until it comes back as `MESSAGE_DELIVER`.** A
   `CLIENT_ACK` is not enough: the leader that sent it can crash before a majority has the message.
3. **After a move the page sends all kept messages again, with the same `message_id`.** The
   leader gives each id only one number, so a message that did get through is not doubled.

Example: alice is on node-a, has seen message 41, and writes "hello".

| Step | What happens |
| --- | --- |
| 1 | node-a sends "hello" to the leader, which numbers it 42 |
| 2 | node-a is killed before it can tell alice |
| 3 | Her page connects to node-b: "last number 41", and sends "hello" again |
| 4 | node-b sends her everything after 41. That includes 42, "hello" |
| 5 | The second "hello" has a known id: duplicate, no new number |

Alice sees "hello" once, with number 42, like everybody else.

If her node is alive but cut off from the majority, the page stays there and says that messages
wait. The user can click another server in the list. That is safe for the same three reasons.

## Who is online

Each node knows its own browsers. Members put their users' names into `HEARTBEAT_ACK`, and the
leader sends the full list back in `HEARTBEAT`. The list is only shown. No algorithm uses it,
and it is not saved.

## The dashboard

The dashboard page asks **every node by itself**, twice a second:

- `GET /status`: role, epoch, group view, message numbers, users, repair counters;
- `GET /events?after=N`: what happened on this node since event N. These are the node's own log
  lines. `run` changes when the node restarts, and the page then starts again at 0.

So each card shows what that node says about itself. A node that does not answer gets a red card
at once, with the values it reported last. The other nodes need about 3 s to elect a new leader.
"node-c sees it as ..." on a card is the leader's own judgment from its heartbeats.

## Which pages may connect

A page loaded from node-a may talk to node-b, because node-b knows node-a from the group view.
Other web sites are refused: the browser names the page's address in the `Origin` header, and
the node checks it (`api/origins.py`). This is not a login. Anyone who can reach a node can chat
under any name.

## Limits

- **Reloading the page needs the node in the address bar to be alive.** A page that is already
  open moves by itself, but a dead node cannot serve a page. Open another node's address instead.
- Messages that wait are kept in the browser tab. They survive a reload, but not closing the tab.
- After a node on another laptop loses power, nothing closes the connection. The page then needs
  the full 3 s to notice.
- The whole history is sent when a page is opened. For a very long history this takes a while.
- No login, no private messages, no encryption.
