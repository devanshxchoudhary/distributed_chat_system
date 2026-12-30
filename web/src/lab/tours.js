// The guided demos. Each step has a text, maybe a button, and a check that looks at
// what the nodes really report. A step is ticked only when its check becomes true.
import { NAMES, USERS, actions, chatUrl, lastNumber, leaderOf, sameHistory } from "./cluster.js";

const AB = ["node-a", "node-b"];
const everyoneHas = (state, names, count) => names.every((n) => lastNumber(state, n) >= count);
const aliceIsOn = (state, names) =>
  names.some((n) => state.nodes[n].status?.users[n]?.includes("alice"));
const sayAll = async (names, text) => {
  for (const n of names) await actions.say(n, `${text} from ${USERS[n]}`);
};

export const TOURS = [
  {
    id: "leader",
    name: "Leader crash",
    ready: (s) => leaderOf(s) === "node-c",
    steps: [
      {
        text: "Three users send a message at the same time.",
        why: "Only the leader hands out numbers, so every node shows the same order.",
        button: "Send three messages",
        run: () => sayAll(NAMES, "hello"),
        done: (s, start) => sameHistory(s) && lastNumber(s, "node-a") >= start.last + 3,
      },
      {
        text: "Kill the leader. The process gets no chance to say goodbye.",
        why: "This is a real kill -9 of a real process.",
        button: "Kill node-c",
        run: () => actions.kill("node-c"),
        done: (s) => !s.nodes["node-c"].running,
      },
      {
        text: "node-a and node-b notice, and elect node-b.",
        why: "2 s without a heartbeat starts the Bully election. The highest rank still alive wins and gets a new epoch. Before it numbers anything, it asks the others what they have.",
        done: (s) => leaderOf(s, AB) === "node-b",
      },
      {
        text: "The chat goes on with two of three nodes.",
        why: "Two of three is a majority, so messages can still be stored safely.",
        button: "Send two messages",
        run: () => sayAll(AB, "still here"),
        done: (s, start) => everyoneHas(s, AB, start.last + 5),
      },
      {
        text: "Start node-c again.",
        why: "It reads its own database, fetches what it missed with SYNC_REQUEST, and only then takes over again, because it has the highest rank.",
        button: "Start node-c",
        run: () => actions.start("node-c"),
        done: (s, start) =>
          leaderOf(s) === "node-c" && sameHistory(s) && everyoneHas(s, NAMES, start.last + 5),
      },
    ],
  },
  {
    id: "browser",
    name: "Browser moves",
    ready: (s) => leaderOf(s) === "node-c",
    steps: [
      {
        text: "Open the chat page as alice, connected to node-a.",
        why: "It opens in a second window. Put the two windows side by side.",
        button: "Open the chat",
        run: (s) => window.open(chatUrl(s.nodes["node-a"]), "_blank"),
        done: (s) => aliceIsOn(s, ["node-a"]),
      },
      {
        text: "Bob, on node-b, says hello to her.",
        why: "Her message list and the one on node-b show the same number for it.",
        button: "Send as bob",
        run: () => actions.say("node-b", "hello alice"),
        done: (s, start) => everyoneHas(s, NAMES, start.last + 1),
      },
      {
        text: "Kill node-a, the node alice is connected to.",
        why: "Her page notices that the connection is gone and tries the next node it knows.",
        button: "Kill node-a",
        run: () => actions.kill("node-a"),
        done: (s) => !s.nodes["node-a"].running && aliceIsOn(s, ["node-b", "node-c"]),
      },
      {
        text: "Write something in her window, and let bob answer.",
        why: "Her page told the new node which number it saw last. So she misses nothing and sees nothing twice.",
        button: "Answer as bob",
        run: () => actions.say("node-b", "you are still here!"),
        done: (s, start) => everyoneHas(s, ["node-b", "node-c"], start.last + 2),
      },
      {
        text: "Start node-a again.",
        why: "It catches up from the others. Alice stays where she is, but she can click node-a to go back.",
        button: "Start node-a",
        run: () => actions.start("node-a"),
        done: (s) => leaderOf(s) === "node-c" && sameHistory(s),
      },
    ],
  },
  {
    id: "backup",
    name: "Missed messages",
    ready: (s) => leaderOf(s) === "node-c",
    steps: [
      {
        text: "Kill a backup, node-a.",
        why: "No election is needed, because the leader is still there.",
        button: "Kill node-a",
        run: () => actions.kill("node-a"),
        done: (s) => !s.nodes["node-a"].running,
      },
      {
        text: "The others write ten messages without it.",
        why: "Watch the history above: the row of node-a stops, the other two go on.",
        button: "Send ten messages",
        run: async () => {
          for (let i = 1; i <= 10; i += 1) await actions.say(i % 2 ? "node-b" : "node-c", `news ${i}`);
        },
        done: (s, start) => everyoneHas(s, ["node-b", "node-c"], start.last + 10),
      },
      {
        text: "Start node-a again and watch its row fill up.",
        why: "It knows from its database how far it got, and asks the leader for everything after that in one batch.",
        button: "Start node-a",
        run: () => actions.start("node-a"),
        done: (s, start) =>
          leaderOf(s) === "node-c" && sameHistory(s) && everyoneHas(s, NAMES, start.last + 10),
      },
    ],
  },
  {
    id: "split",
    name: "Network split",
    ready: (s) => leaderOf(s) === "node-c" && s.sides.length === 0,
    steps: [
      {
        text: "Cut the leader off from the other two.",
        why: "Nothing crashes. node-c just cannot reach the others, like with a pulled cable.",
        button: "Cut off node-c",
        run: () => actions.cutOff("node-c"),
        done: (s) => s.sides.length > 0,
      },
      {
        text: "Now there are two leaders, but only one may work.",
        why: "Bully alone cannot prevent two leaders. Our majority rule can: node-c hears from 1 of 3 nodes and stops numbering, node-b hears from 2 of 3 and goes on.",
        done: (s) =>
          leaderOf(s, AB) === "node-b" && s.nodes["node-c"].status?.majority === false,
      },
      {
        text: "Send a message on each side.",
        why: "Only the big side shows its message. The one on node-c waits and is not lost.",
        button: "Send on both sides",
        run: async () => {
          await actions.say("node-c", "sent on the small side");
          await actions.say("node-a", "sent on the big side");
        },
        done: (s, start) =>
          everyoneHas(s, AB, start.last + 1) &&
          s.nodes["node-c"].status?.waiting_messages > 0 &&
          lastNumber(s, "node-c") === start.last,
      },
      {
        text: "Repair the network.",
        why: "The newer epoch wins, so node-c steps down, catches up, and then takes over. Its waiting message now gets a number too.",
        button: "Repair the network",
        run: () => actions.heal(),
        done: (s, start) =>
          s.sides.length === 0 &&
          leaderOf(s) === "node-c" &&
          sameHistory(s) &&
          everyoneHas(s, NAMES, start.last + 2),
      },
    ],
  },
];
