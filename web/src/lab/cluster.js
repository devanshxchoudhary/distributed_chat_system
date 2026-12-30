// Talks to scripts/demo.py and turns its answers into what the page needs.
// No distributed logic here: the page only shows what the nodes report.
import { useCallback, useEffect, useRef, useState } from "react";

export const NAMES = ["node-a", "node-b", "node-c"];
export const USERS = { "node-a": "alice", "node-b": "bob", "node-c": "carol" };

async function post(path, body) {
  const answer = await fetch(`/demo/${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json", "X-Demo": "1" },
    body: body ? JSON.stringify(body) : undefined,
  });
  if (!answer.ok) throw new Error(`${path}: ${answer.status}`);
}

export const actions = {
  kill: (node) => post(`nodes/${node}/kill`),
  start: (node) => post(`nodes/${node}/start`),
  cutOff: (node) => post(`split/${node}`),
  heal: () => post("heal"),
  say: (node, content) => post(`nodes/${node}/say`, { username: USERS[node], content }),
};

// The real chat page of a node, already joined as the user of that node.
export const chatUrl = (node) => `${node.url}/?name=${USERS[node.name]}`;

// Ask four times a second. A crashed node cannot answer, so we keep showing what it had.
export function useCluster() {
  const [state, setState] = useState(null);
  const [lost, setLost] = useState(false);
  const log = useRef([]);
  const known = useRef({});

  const refresh = useCallback(async () => {
    try {
      const after = log.current.at(-1)?.id ?? 0;
      const answer = await fetch(`/demo/state?after=${after}`);
      if (!answer.ok) throw new Error(answer.status);
      const data = await answer.json();
      log.current = [...log.current, ...data.log].slice(-400);
      const nodes = {};
      for (const name of NAMES) {
        const node = data.nodes[name];
        if (node.status) known.current[name] = node.messages;
        nodes[name] = { ...node, name, messages: known.current[name] ?? [] };
      }
      setState({ nodes, sides: data.sides, log: log.current });
      setLost(false);
    } catch {
      setLost(true);
    }
  }, []);

  useEffect(() => {
    let timer;
    let stopped = false;
    const loop = async () => {
      await refresh();
      if (!stopped) timer = setTimeout(loop, 250);
    };
    loop();
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }, [refresh]);

  return { state, lost };
}

// The leader these nodes agree on, if it has a majority. Otherwise null.
export function leaderOf(state, among = NAMES) {
  const all = among.map((n) => state.nodes[n].status);
  if (all.some((s) => !s || !["leader", "backup"].includes(s.role) || !s.majority)) return null;
  return all.every((s) => s.leader === all[0].leader) ? all[0].leader : null;
}

export const lastNumber = (state, name) => state.nodes[name].messages.at(-1)?.seq ?? 0;

export function sameHistory(state, among = NAMES) {
  return among.every(
    (n) => state.nodes[n].status && lastNumber(state, n) === lastNumber(state, among[0]),
  );
}
