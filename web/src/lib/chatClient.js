// The browser's side of the chat (R19, R20): one WebSocket to ONE node, and what to do when
// that node dies. No React in here, and no distributed algorithm: ordering, copying and
// elections all happen between the nodes.
//
// Three rules make moving to another node safe:
//   1. We remember the number of the last message we got. The next node starts after it,
//      so nothing is missed and nothing comes twice.
//   2. We keep what the user wrote until it comes back to us as MESSAGE_DELIVER. A
//      CLIENT_ACK is not enough: the leader that sent it may crash.
//   3. After a move we send everything still kept again, with its old message_id. The
//      leader knows the id and gives the message a number only once.
import { newId } from "./ids.js";

const SILENCE_MS = 3000; // the node sends CLIENT_STATUS every second, so 3 s means it hangs
const CONNECT_MS = 2000; // how long one node may take to say WELCOME
const NEXT_ROUND_MS = 700; // pause after no node at all answered

export class ChatClient {
  // storage: { load(), save(change) } keeps `pending`, `nodes` and `node` over a page reload.
  constructor({ url, clientId, username, storage }) {
    this.clientId = clientId;
    this.username = username;
    this.storage = storage;
    const saved = storage.load();
    this.nodes = saved.nodes ?? []; // from the last WELCOME or CLIENT_STATUS
    this.lastNode = saved.node;
    this.firstUrl = url; // the node this page came from
    this.listeners = new Set();
    this.lastSeq = 0;
    this.socket = null;
    this.timers = new Set();
    this.lostAt = null;
    this.round = 0; // how many tries since the last WELCOME
    this.state = {
      phase: "connecting", // connecting, online, searching
      node: null, // the node we are connected to, or were until a moment ago
      trying: null,
      status: null, // the last CLIENT_STATUS
      messages: [], // delivered, in number order, with "moved" notes in between
      pending: saved.pending ?? [], // written here, not delivered yet
      error: null,
    };
  }

  // -- for React (useSyncExternalStore) -------------------------------------------------------
  subscribe = (listener) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };
  snapshot = () => this.state;
  set(change) {
    this.state = { ...this.state, ...change };
    if ("pending" in change) this.storage.save({ pending: this.state.pending });
    this.listeners.forEach((listener) => listener());
  }

  // -- start and stop -------------------------------------------------------------------------
  start() {
    this.stopped = false;
    const last = this.nodes.find((n) => n.node_id === this.lastNode);
    this.open(last ? this.address(last) : { node_id: null, url: this.firstUrl });
  }
  stop() {
    this.stopped = true;
    this.drop();
  }
  drop() {
    this.timers.forEach(clearTimeout);
    this.timers.clear();
    const socket = this.socket;
    this.socket = null; // from now on its events are ignored
    socket?.close();
  }
  later(ms, action) {
    const timer = setTimeout(() => {
      this.timers.delete(timer);
      action();
    }, ms);
    this.timers.add(timer);
    return timer;
  }

  // -- one connection -------------------------------------------------------------------------
  open(target) {
    this.drop();
    this.set({ trying: target.node_id });
    const socket = new WebSocket(target.url);
    this.socket = socket;
    let quiet = null;
    const expectSomethingWithin = (ms) => {
      clearTimeout(quiet);
      this.timers.delete(quiet);
      quiet = this.later(ms, () => this.lost(target));
    };
    expectSomethingWithin(CONNECT_MS);
    socket.onopen = () =>
      this.send({
        type: "CLIENT_HELLO",
        client_id: this.clientId,
        username: this.username,
        last_seen_seq: this.lastSeq,
      });
    socket.onmessage = (event) => {
      if (this.socket !== socket) return;
      expectSomethingWithin(SILENCE_MS);
      this.receive(JSON.parse(event.data));
    };
    socket.onclose = () => {
      if (this.socket === socket) this.lost(target);
    };
  }

  send(frame) {
    if (this.socket?.readyState === WebSocket.OPEN) this.socket.send(JSON.stringify(frame));
  }

  receive(frame) {
    switch (frame.type) {
      case "WELCOME":
        this.welcome(frame);
        break;
      case "CLIENT_STATUS":
        this.nodes = frame.nodes;
        this.set({ status: frame });
        break;
      case "MESSAGE_DELIVER":
        this.deliver(frame);
        break;
      case "CLIENT_ACK":
        this.set({
          pending: this.state.pending.map((m) =>
            m.message_id === frame.message_id ? { ...m, status: frame.status } : m,
          ),
        });
        break;
      case "ERROR":
        this.set({ error: frame.detail });
        break;
      default: // a newer node may know more types than this page
    }
  }

  welcome(frame) {
    const from = this.state.node;
    const change = { phase: "online", node: frame.node_id, trying: null, status: frame };
    if (from && from !== frame.node_id) {
      const note = {
        note: newId(),
        from,
        to: frame.node_id,
        chosen: this.lostAt === null, // the user asked for it
        ms: this.lostAt === null ? 0 : Date.now() - this.lostAt,
        ts: Date.now() / 1000,
      };
      change.messages = [...this.state.messages, note];
    }
    this.lostAt = null;
    this.round = 0;
    this.nodes = frame.nodes;
    this.storage.save({ nodes: frame.nodes, node: frame.node_id });
    this.set(change);
    this.state.pending.forEach((m) => this.sendMessage(m)); // rule 3
  }

  deliver(frame) {
    if (frame.seq <= this.lastSeq) return;
    this.lastSeq = frame.seq; // rule 1
    const change = { messages: [...this.state.messages, frame] };
    if (this.state.pending.some((m) => m.message_id === frame.message_id)) {
      change.pending = this.state.pending.filter((m) => m.message_id !== frame.message_id);
    }
    this.set(change);
  }

  // -- the node is gone: try the others, one after the other --------------------------------------
  lost(target) {
    if (this.stopped) return;
    this.drop();
    this.lostAt ??= Date.now();
    this.set({ phase: this.state.node ? "searching" : "connecting" });
    const next = this.after(target.url);
    this.round += 1;
    // Go on at once, but take a breath each time we have asked everybody.
    const wait = this.round % (this.nodes.length + 1) === 0 ? NEXT_ROUND_MS : 0;
    this.later(wait, () => this.open(next));
  }

  // Everybody we know in rank order, and at the end the address this page came from.
  after(url) {
    const all = this.nodes.map((n) => this.address(n));
    if (all.every((n) => n.url !== this.firstUrl)) all.push({ node_id: null, url: this.firstUrl });
    const at = all.findIndex((n) => n.url === url);
    return all[(at + 1) % all.length];
  }
  address(node) {
    return { node_id: node.node_id, url: `ws://${node.host}:${node.api_port}/ws` };
  }

  // -- what the user does ---------------------------------------------------------------------
  say(text) {
    const message = {
      message_id: newId(),
      content: text,
      client_ts: Date.now() / 1000,
      status: "sending",
    };
    this.set({ pending: [...this.state.pending, message], error: null }); // rule 2
    this.sendMessage(message);
  }
  sendMessage({ message_id, content, client_ts }) {
    this.send({ type: "CLIENT_MESSAGE", message_id, content, client_ts });
  }
  moveTo(nodeId) {
    const node = this.nodes.find((n) => n.node_id === nodeId);
    if (node && nodeId !== this.state.node) this.open(this.address(node));
  }
}
