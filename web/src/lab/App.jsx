import { useEffect, useRef, useState } from "react";
import { condition } from "../lib/condition.js";
import { NAMES, USERS, actions, chatUrl, lastNumber, useCluster } from "./cluster.js";
import { TOURS } from "./tours.js";

const COLUMNS = 24;

// Somebody with another name can join on a chat page; they are drawn in grey.
const tint = (username) => (Object.values(USERS).includes(username) ? username : "other");

// "node-b" must not break at its hyphen at the end of a line.
const keepNames = (text) =>
  text.split(/(node-[abc])/).map((part, i) => (i % 2 ? <span key={i} className="name">{part}</span> : part));

export default function App() {
  const { state, lost } = useCluster();
  if (!state) {
    return (
      <p className="loading">
        {lost ? "The demo program does not answer. Start it with: python scripts/demo.py" : "Loading"}
      </p>
    );
  }
  return (
    <div className="page">
      <Header state={state} lost={lost} />
      <main>
        <History state={state} />
        <section className="nodes" aria-label="Nodes">
          {NAMES.map((name) => (
            <Node key={name} node={state.nodes[name]} sides={state.sides} />
          ))}
        </section>
        <Log lines={state.log} />
      </main>
      <aside>
        <Tour state={state} />
      </aside>
    </div>
  );
}

function Header({ state, lost }) {
  const running = NAMES.filter((n) => state.nodes[n].running);
  // During a split two nodes can say they lead, but only one of them has a majority.
  const leader = running.find((n) => {
    const s = state.nodes[n].status;
    return s?.role === "leader" && s.majority;
  });
  let text = "No leader with a majority right now, so no message is delivered";
  if (lost) text = "The demo program does not answer";
  else if (leader) text = `${leader} leads in epoch ${state.nodes[leader].status.epoch}`;
  return (
    <header>
      <h1>Distributed chat: crash lab</h1>
      <p className={leader && !lost ? "summary good" : "summary bad"} role="status">
        {text}
      </p>
      <p className="count">
        {running.length} of 3 nodes running{state.sides.length ? ", network split" : ""}
        {running.length > 0 && (
          <>
            {" · "}
            <a href={`${state.nodes[running[0]].url}/#dashboard`} target="_blank" rel="noreferrer">
              Open the dashboard
            </a>
          </>
        )}
      </p>
    </header>
  );
}

// One row per node, one column per message number. Equal columns = equal order.
function History({ state }) {
  const top = Math.max(COLUMNS, ...NAMES.map((n) => lastNumber(state, n)));
  const numbers = Array.from({ length: COLUMNS }, (_, i) => top - COLUMNS + 1 + i);
  return (
    <section className="history" aria-labelledby="history-title">
      <div className="history-head">
        <h2 id="history-title">What each node has delivered</h2>
        <ul className="legend">
          {NAMES.map((n) => (
            <li key={n}>
              <i className={`cell by-${USERS[n]}`} /> {USERS[n]}, on {n}
            </li>
          ))}
        </ul>
      </div>
      <div className="grid" style={{ "--columns": COLUMNS }}>
        {NAMES.map((name) => {
          const bySeq = new Map(state.nodes[name].messages.map((m) => [m.seq, m]));
          return (
            <div className={state.nodes[name].running ? "row" : "row off"} key={name}>
              <span className="row-name">{name}</span>
              {numbers.map((seq) => {
                const m = bySeq.get(seq);
                return (
                  <span
                    key={seq}
                    className={m ? `cell by-${tint(m.username)}` : "cell"}
                    title={m ? `#${seq} ${m.username}: ${m.content}` : `#${seq} not here`}
                  />
                );
              })}
            </div>
          );
        })}
        <div className="row axis" aria-hidden="true">
          <span className="row-name">number</span>
          {numbers.map((seq) => (
            <span key={seq}>{seq}</span>
          ))}
        </div>
      </div>
    </section>
  );
}

function Node({ node, sides }) {
  const [text, setText] = useState("");
  const list = useRef(null);
  const { word, tone } = !node.running
    ? { word: "Crashed", tone: "dead" }
    : node.status
      ? condition(node.status)
      : { word: "Starting", tone: "busy" };
  const s = node.status;
  const user = USERS[node.name];
  const alone = sides.some((side) => side.length === 1 && side[0] === node.name);
  const last = node.messages.at(-1)?.seq;
  useEffect(() => {
    list.current.scrollTop = list.current.scrollHeight;
  }, [last]);

  const send = (event) => {
    event.preventDefault();
    if (!text.trim()) return;
    actions.say(node.name, text.trim());
    setText("");
  };
  return (
    <article className={`node ${tone}`}>
      <div className="node-head">
        <h2>{node.name}</h2>
        <span className="condition">{word}</span>
      </div>
      <dl>
        <div>
          <dt>Epoch</dt>
          <dd>{s?.epoch ?? "–"}</dd>
        </div>
        <div>
          <dt>Stored</dt>
          <dd>{s ? s.stored_seq : "–"}</dd>
        </div>
        <div>
          <dt>Delivered</dt>
          <dd>{s ? s.delivered_seq : "–"}</dd>
        </div>
        <div className={s?.waiting_messages ? "attention" : ""}>
          <dt>Waiting</dt>
          <dd>{s?.waiting_messages ?? "–"}</dd>
        </div>
      </dl>
      <ol className="chat" ref={list} aria-label={`Messages on ${node.name}`}>
        {node.messages.map((m) => (
          <li key={m.seq}>
            <span className="number">{m.seq}</span>
            <span className={`who by-${tint(m.username)}`}>{m.username}</span>
            <span>{m.content}</span>
          </li>
        ))}
        {!node.messages.length && <li className="empty">No messages yet</li>}
      </ol>
      <form onSubmit={send}>
        <input
          value={text}
          onChange={(e) => setText(e.target.value)}
          placeholder={`Write as ${user}`}
          aria-label={`Message from ${user} on ${node.name}`}
          disabled={!s}
          maxLength={500}
        />
        <button type="submit" disabled={!s || !text.trim()}>
          Send
        </button>
      </form>
      <div className="faults">
        {node.running ? (
          <a className="button" title={`Open the chat page of ${node.name} as ${user}`} href={chatUrl(node)} target="_blank" rel="noreferrer">
            Chat
          </a>
        ) : null}
        {node.running ? (
          <button className="danger" onClick={() => actions.kill(node.name)}>
            Kill
          </button>
        ) : (
          <button onClick={() => actions.start(node.name)}>Start</button>
        )}
        {alone ? (
          <button onClick={() => actions.heal()}>Reconnect</button>
        ) : (
          <button onClick={() => actions.cutOff(node.name)} disabled={sides.length > 0}>
            Cut off
          </button>
        )}
      </div>
    </article>
  );
}

function Tour({ state }) {
  const [which, setWhich] = useState(0);
  const [step, setStep] = useState(0);
  const [pressed, setPressed] = useState(false);
  const start = useRef(null);
  const tour = TOURS[which];
  const finished = step >= tour.steps.length;
  const ready = step > 0 || pressed || tour.ready(state);
  const current = tour.steps[step];
  const last = Math.max(...NAMES.map((n) => lastNumber(state, n)));

  useEffect(() => {
    if (!current || !start.current) return;
    if ((pressed || !current.button) && current.done(state, start.current)) {
      setStep(step + 1);
      setPressed(false);
    }
  }, [state, current, pressed, step]);

  const choose = (index) => {
    setWhich(index);
    setStep(0);
    setPressed(false);
    start.current = null;
  };
  const press = async () => {
    if (step === 0) start.current = { last };
    setPressed(true);
    try {
      await current.run(state);
    } catch {
      setPressed(false); // the node was not there; the button can be pressed again
    }
  };
  return (
    <section className="tour" aria-labelledby="tour-title">
      <h2 id="tour-title">Guided demo</h2>
      <div className="tabs">
        {TOURS.map((t, i) => (
          <button key={t.id} aria-pressed={i === which} onClick={() => choose(i)}>
            {t.name}
          </button>
        ))}
      </div>
      <ol className="steps">
        {tour.steps.map((s, i) => (
          <li key={s.text} className={i < step ? "done" : i === step ? "now" : "later"}>
            <p>{keepNames(s.text)}</p>
            {i <= step && <p className="why">{keepNames(s.why)}</p>}
            {i === step && s.button && (
              <button className="go" onClick={press} disabled={pressed || !ready}>
                {pressed ? "Waiting for the nodes" : s.button}
              </button>
            )}
            {i === step && !s.button && <p className="watch">Watching the nodes</p>}
          </li>
        ))}
      </ol>
      {!ready && <p className="hint">Waiting until all three nodes run and node-c leads.</p>}
      {finished && (
        <p className="result">
          Done. All three nodes hold the same {last} messages in the same order.{" "}
          <button className="link" onClick={() => choose((which + 1) % TOURS.length)}>
            Next: {TOURS[(which + 1) % TOURS.length].name}
          </button>
        </p>
      )}
    </section>
  );
}

function Log({ lines }) {
  const newest = lines.slice(-60).reverse();
  return (
    <section className="log" aria-labelledby="log-title">
      <h2 id="log-title">What the nodes say, newest first</h2>
      <ol>
        {newest.map((line) => (
          <li key={line.id} className={`${line.node} ${line.event}`}>
            <span className="time">{new Date(line.ts * 1000).toLocaleTimeString("en-GB")}</span>
            <span className="node-tag">{line.node}</span>
            <span>{line.msg}</span>
          </li>
        ))}
      </ol>
    </section>
  );
}
