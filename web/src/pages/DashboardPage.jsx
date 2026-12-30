import { useState } from "react";
import { useNodes } from "../hooks/useNodes.js";
import { condition } from "../lib/condition.js";

const DEAD = { word: "Not answering", tone: "dead" };
const look = (node) => (node.alive ? condition(node.status) : DEAD);

export default function DashboardPage() {
  const { nodes, events } = useNodes();
  // During a split two nodes can say they lead. The one with a majority counts.
  const leader = nodes.find((n) => n.alive && n.status.role === "leader" && n.status.majority);
  const top = Math.max(0, ...nodes.map((n) => n.status?.delivered_seq ?? 0));
  return (
    <div className="dashboard">
      <header>
        <h1>Dashboard</h1>
        <Summary nodes={nodes} leader={leader} />
        <a href="#">Back to the chat</a>
      </header>
      <div className="overview">
        <Group nodes={nodes} leader={leader} />
        <section className="cards" aria-label="Nodes">
          {nodes.map((n) => (
            <Card key={n.node_id} node={n} leader={leader} top={top} />
          ))}
        </section>
      </div>
      <div className="lower">
        <Events nodes={nodes} events={events} />
        <Repairs nodes={nodes} />
      </div>
    </div>
  );
}

function Summary({ nodes, leader }) {
  if (nodes.length === 0) return <p className="summary">Asking the nodes</p>;
  if (!leader) {
    return (
      <p className="summary bad" role="status">
        No leader with a majority. New messages wait.
      </p>
    );
  }
  const members = Object.values(leader.status.members);
  const healthy = members.filter((s) => s === "healthy").length;
  return (
    <p className="summary good" role="status">
      {leader.node_id} leads in epoch {leader.status.epoch}. {healthy} of {members.length} members
      are healthy.
    </p>
  );
}

// -- the group as a picture: a line for every member the leader hears from -------------------------
function Group({ nodes, leader }) {
  const place = (i) => {
    const angle = (i / nodes.length) * 2 * Math.PI - Math.PI / 2;
    return { x: 160 + 95 * Math.cos(angle), y: 140 + 90 * Math.sin(angle) };
  };
  const at = new Map(nodes.map((n, i) => [n.node_id, place(i)]));
  const from = leader && at.get(leader.node_id);
  return (
    <figure className="group">
      <svg viewBox="0 0 320 290" role="img" aria-label="Who the leader is connected to">
        {from &&
          nodes
            .filter((n) => n !== leader)
            .map((n) => {
              const to = at.get(n.node_id);
              const health = leader.status.members[n.node_id] ?? "offline";
              return (
                <line
                  key={n.node_id}
                  className={`link ${health}`}
                  x1={from.x}
                  y1={from.y}
                  x2={to.x}
                  y2={to.y}
                />
              );
            })}
        {nodes.map((n) => {
          const { x, y } = at.get(n.node_id);
          return (
            <g key={n.node_id} className={`spot ${look(n).tone}`}>
              <circle cx={x} cy={y} r="31" />
              <text x={x} y={y + 5}>
                {n.node_id.replace("node-", "")}
              </text>
            </g>
          );
        })}
      </svg>
      <figcaption>
        {leader
          ? `Lines go from ${leader.node_id} to the members. A broken line means it hears nothing from that node.`
          : "No lines, because nobody leads with a majority."}
      </figcaption>
    </figure>
  );
}

function Card({ node, leader, top }) {
  const { word, tone } = look(node);
  const s = node.status;
  const seen = leader && leader !== node ? leader.status.members[node.node_id] : null;
  const behind = s ? top - s.delivered_seq : 0;
  const users = s?.users[node.node_id] ?? [];
  return (
    <article className={`card ${tone}`} data-node={node.node_id} data-alive={node.alive}>
      <div className="card-head">
        <h2>{node.node_id}</h2>
        <span className="condition">{word}</span>
      </div>
      {s ? (
        <>
          <p className="big">
            <strong>{s.delivered_seq}</strong> messages delivered
          </p>
          <div className="meter" aria-hidden="true">
            <i style={{ width: `${top ? (100 * s.delivered_seq) / top : 0}%` }} />
          </div>
          <p className="behind">
            {behind > 0
              ? `${behind} behind`
              : s.waiting_messages
                ? `${s.waiting_messages} of its own messages waiting`
                : "Up to date"}
          </p>
          <dl>
            <Fact name="Rank" value={s.rank} />
            <Fact name="Epoch" value={s.epoch} />
            <Fact name="Group view" value={s.view_id} />
            <Fact name="Stored" value={s.stored_seq} />
          </dl>
          <p className="card-foot">
            {node.alive
              ? users.length
                ? `Users here: ${users.join(", ")}`
                : "No users here"
              : "What it said last"}
            {seen && <span>{`${leader.node_id} sees it as ${seen}`}</span>}
          </p>
        </>
      ) : (
        <p className="card-foot">It has not answered yet.</p>
      )}
    </article>
  );
}

const Fact = ({ name, value }) => (
  <div>
    <dt>{name}</dt>
    <dd>{value}</dd>
  </div>
);

// -- what happened ------------------------------------------------------------------------------
const NOISE = new Set(["discover_received", "discover_reply", "hello_accepted", "database_opened"]);

function Events({ nodes, events }) {
  const [only, setOnly] = useState(null);
  const shown = events
    .filter((e) => !NOISE.has(e.kind) && (!only || e.node === only))
    .slice(-150)
    .reverse();
  return (
    <section className="events" aria-labelledby="events-title">
      <div className="events-head">
        <h2 id="events-title">What happened, newest first</h2>
        <div className="filter" role="group" aria-label="Show events of">
          {[null, ...nodes.map((n) => n.node_id)].map((id) => (
            <button key={id ?? "all"} aria-pressed={only === id} onClick={() => setOnly(id)}>
              {id ?? "All"}
            </button>
          ))}
        </div>
      </div>
      <ol tabIndex={0} aria-label="Events">
        {shown.map((e) => (
          <li key={e.key} className={e.detail.level?.toLowerCase()}>
            <time>{new Date(e.ts * 1000).toLocaleTimeString("en-GB")}</time>
            <span className="from">{e.node}</span>
            <span>{e.detail.text}</span>
          </li>
        ))}
      </ol>
    </section>
  );
}

// -- how often the algorithms had to repair something -------------------------------------------
const REPAIRS = [
  ["retransmitted", "Sent again to a member that did not confirm"],
  ["nacks_sent", "Gaps reported to the leader (NACK)"],
  ["synced_by_batch", "Fetched after coming back (SYNC)"],
  ["duplicates_ignored", "Duplicates ignored"],
  ["old_epoch_ignored", "Messages from an old leader ignored"],
  ["conflicts", "Conflicts (must stay 0)"],
];

function Repairs({ nodes }) {
  const known = nodes.filter((n) => n.status);
  return (
    <section className="repairs" aria-labelledby="repairs-title">
      <h2 id="repairs-title">Repairs since each node started</h2>
      <table>
        <thead>
          <tr>
            <th />
            {known.map((n) => (
              <th key={n.node_id} scope="col">
                {n.node_id}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {REPAIRS.map(([key, words]) => (
            <tr key={key}>
              <th scope="row">{words}</th>
              {known.map((n) => (
                <td key={n.node_id} className={n.status.counters[key] ? "" : "zero"}>
                  {n.status.counters[key]}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  );
}
