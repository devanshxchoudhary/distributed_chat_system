// The dashboard's data (R21): asks EVERY node for /status and /events, twice a second.
// A node that does not answer stays in the list with what it said last, marked `alive: false`.
import { useEffect, useState } from "react";

const EVERY_MS = 500;
const ANSWER_MS = 1000; // a node that takes longer (frozen, cut off) counts as not answering
const KEEP_EVENTS = 400;

const originOf = (node) => `http://${node.host}:${node.api_port}`;

async function get(url) {
  const answer = await fetch(url, { signal: AbortSignal.timeout(ANSWER_MS) });
  if (!answer.ok) throw new Error(`${url}: ${answer.status}`);
  return answer.json();
}

async function look(before) {
  const { origin } = before;
  try {
    const status = await get(`${origin}/status`);
    const restarted = status.run !== before.run;
    const after = restarted ? 0 : before.lastEvent;
    const { events } = await get(`${origin}/events?after=${after}`);
    return {
      ...before,
      status,
      alive: true,
      since: before.alive ? before.since : Date.now(),
      run: status.run,
      lastEvent: events.at(-1)?.number ?? after,
      fresh: events,
    };
  } catch {
    const since = before.alive === false ? before.since : Date.now();
    return { ...before, alive: false, since, fresh: [] };
  }
}

export function useNodes() {
  const [state, setState] = useState({ nodes: [], events: [] });
  useEffect(() => {
    let stopped = false;
    let timer;
    let nodes = new Map(); // node_id -> what we know. "?" = the node this page came from
    nodes.set("?", { origin: window.location.origin, rank: 0 });
    let events = [];
    const round = async () => {
      const looks = await Promise.all([...nodes.values()].map(look));
      if (stopped) return;
      const next = new Map();
      for (const seen of looks) {
        const id = seen.status?.node_id ?? seen.node_id ?? "?";
        const { fresh = [], ...rest } = seen;
        next.set(id, { ...rest, node_id: id, rank: seen.status?.rank ?? seen.rank });
        for (const e of fresh) events.push({ ...e, node: id, key: `${id} ${seen.run} ${e.number}` });
      }
      for (const { status, alive } of looks) {
        for (const n of (alive && status.nodes) || []) {
          if (!next.has(n.node_id)) {
            next.set(n.node_id, { node_id: n.node_id, rank: n.rank, origin: originOf(n) });
          }
        }
      }
      if (next.size > 1) next.delete("?");
      nodes = next;
      events = events.sort((a, b) => a.ts - b.ts).slice(-KEEP_EVENTS);
      setState({
        nodes: [...nodes.values()].filter((n) => n.alive !== undefined).sort((a, b) => a.rank - b.rank),
        events: [...events],
      });
      timer = setTimeout(round, EVERY_MS);
    };
    round();
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }, []);
  return state;
}
