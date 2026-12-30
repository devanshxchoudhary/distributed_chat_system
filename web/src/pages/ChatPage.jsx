import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { session, useChatSocket } from "../hooks/useChatSocket.js";

const SHOWN = 300; // more rows only when asked for, so that a long history stays fast

export default function ChatPage() {
  const [username, setUsername] = useState(() => session.username() || null);
  if (!username) {
    return (
      <Join
        onJoin={(name) => {
          session.join(name);
          setUsername(name);
        }}
      />
    );
  }
  return (
    <Chat
      key={username}
      username={username}
      onLeave={() => {
        session.leave();
        setUsername(null);
      }}
    />
  );
}

function Join({ onJoin }) {
  const [name, setName] = useState("");
  const submit = (event) => {
    event.preventDefault();
    if (name.trim()) onJoin(name.trim());
  };
  return (
    <main className="join">
      <form onSubmit={submit}>
        <h1>Distributed chat</h1>
        <p>Several servers, one conversation. If yours goes down, you move to the next one.</p>
        <label htmlFor="name">Your name</label>
        <div className="join-row">
          <input
            id="name"
            value={name}
            onChange={(e) => setName(e.target.value)}
            maxLength={40}
            autoComplete="off"
            autoFocus
          />
          <button className="primary" disabled={!name.trim()}>
            Join the chat
          </button>
        </div>
        <a href="#dashboard">Open the dashboard</a>
      </form>
    </main>
  );
}

function Chat({ username, onLeave }) {
  const [state, client] = useChatSocket(username);
  return (
    <div className="chat-page">
      <Side state={state} client={client} username={username} onLeave={onLeave} />
      <main className="conversation">
        <Condition state={state} />
        <Messages state={state} username={username} />
        <Composer onSay={(text) => client.say(text)} error={state.error} />
      </main>
    </div>
  );
}

// -- left: which node, and who is here ----------------------------------------------------------
function Side({ state, client, username, onLeave }) {
  const { status, node, phase } = state;
  const people = Object.entries(status?.users ?? {}).flatMap(([where, names]) =>
    names.map((name) => ({ name, where })),
  );
  return (
    <aside className="side">
      <h1>Distributed chat</h1>
      <section aria-labelledby="nodes-title">
        <h2 id="nodes-title">Servers</h2>
        <ul className="servers">
          {(status?.nodes ?? []).map((n) => {
            const here = n.node_id === node;
            const down = n.status === "offline" || n.status === "suspected";
            const dead = down || (here && phase !== "online");
            const words = [
              here && phase === "online" && "you are here",
              status.leader === n.node_id && !dead && "leader",
              dead && "not reachable",
            ].filter(Boolean);
            return (
              <li key={n.node_id}>
                <button
                  className={here && !dead ? "server here" : "server"}
                  onClick={() => client.moveTo(n.node_id)}
                  disabled={here || dead}
                  title={here || dead ? undefined : `Connect to ${n.node_id} instead`}
                >
                  <i className={dead ? "dot off" : "dot on"} />
                  <span className="server-name">{n.node_id}</span>
                  <span className="server-words">{words.join(", ")}</span>
                </button>
              </li>
            );
          })}
        </ul>
      </section>
      <section className="people" aria-labelledby="people-title">
        <h2 id="people-title">Online</h2>
        <ul>
          {people.map(({ name, where }) => (
            <li key={`${where} ${name}`}>
              <Avatar name={name} />
              <span className="person">{name}</span>
              <span className="where">{where}</span>
            </li>
          ))}
        </ul>
      </section>
      <footer>
        <a href="#dashboard">Dashboard</a>
        <button className="plain" onClick={onLeave}>
          Leave as {username}
        </button>
      </footer>
    </aside>
  );
}

// -- one line that says if the chat works right now ---------------------------------------------
function Condition({ state }) {
  const { phase, node, status, trying } = state;
  let tone = "good";
  let text = `Connected to ${node}. ${status?.leader} puts the messages in order.`;
  if (phase === "connecting") {
    tone = "warn";
    text = "Connecting";
  } else if (phase === "searching") {
    tone = "bad";
    text = `${node} does not answer. Trying ${trying && trying !== node ? trying : "the other servers"}`;
  } else if (!status.leader || ["electing", "waiting", "discovering"].includes(status.role)) {
    tone = "warn";
    text = "The servers are choosing a new leader. You can keep writing.";
  } else if (!status.majority) {
    tone = "warn";
    text = "Most servers are not reachable from here. New messages wait until they are back.";
  }
  return (
    <p className={`chat-condition ${tone}`} role="status">
      <i className="dot" />
      {text}
    </p>
  );
}

// -- the messages -------------------------------------------------------------------------------
function Messages({ state, username }) {
  const { messages, pending } = state;
  const [shown, setShown] = useState(SHOWN);
  const box = useRef(null);
  const atEnd = useRef(true);
  const [unseen, setUnseen] = useState(false);
  const toEnd = () => {
    box.current.scrollTop = box.current.scrollHeight;
  };
  const last = messages.at(-1);
  const count = messages.length + pending.length;

  // Follow new messages only while the reader is at the end, or wrote one.
  useLayoutEffect(() => {
    if (atEnd.current) toEnd();
    else if (last) setUnseen(true);
  }, [count, last]);
  useEffect(() => {
    if (pending.length) toEnd();
  }, [pending.length]);

  const rows = messages.slice(-shown);
  return (
    <div className="messages-frame">
      <div
        className="messages"
        ref={box}
        tabIndex={0}
        aria-label="Messages"
        onScroll={() => {
          const { scrollHeight, scrollTop, clientHeight } = box.current;
          atEnd.current = scrollHeight - scrollTop - clientHeight < 40;
          if (atEnd.current) setUnseen(false);
        }}
      >
        {messages.length > shown && (
          <button className="earlier" onClick={() => setShown(shown + SHOWN)}>
            Show earlier messages
          </button>
        )}
        {count === 0 && (
          <p className="empty">
            No messages yet. Every message gets one number, and everybody sees the same order.
          </p>
        )}
        <ol role="log">
          {rows.map((m, i) =>
            m.note ? (
              <Moved key={m.note} note={m} />
            ) : (
              <Message key={m.seq} m={m} follows={sameWriter(rows[i - 1], m)} />
            ),
          )}
          {pending.map((m, i) => (
            <Message
              key={m.message_id}
              m={{ ...m, username, mine: true }}
              follows={i > 0 || sameWriter(rows.at(-1), { username })}
            />
          ))}
        </ol>
      </div>
      {unseen && (
        <button className="unseen" onClick={toEnd}>
          New messages
        </button>
      )}
    </div>
  );
}

const sameWriter = (before, m) => before && !before.note && before.username === m.username;
const time = (ts) =>
  ts ? new Date(ts * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }) : "";

const WAITING = {
  sending: "Sending",
  accepted: "Being copied to the other servers",
  duplicate: "Being copied to the other servers",
  no_majority: "Waiting until most servers are reachable",
};

function Message({ m, follows }) {
  const waiting = m.seq === undefined;
  return (
    <li
      className={["message", m.mine && "mine", follows && "follows", waiting && "waiting"]
        .filter(Boolean)
        .join(" ")}
      data-seq={m.seq}
    >
      {follows ? <span /> : <Avatar name={m.username} />}
      <div className="message-body">
        {!follows && (
          <p className="message-head">
            <span className="person">{m.username}</span>
            <time>{time(m.client_ts)}</time>
          </p>
        )}
        <p className="text">{m.content}</p>
        {waiting && <p className="wait-reason">{WAITING[m.status]}</p>}
      </div>
      <span className="seq" title={waiting ? "No number yet" : `Message number ${m.seq}, the same for everybody`}>
        {waiting ? "·" : m.seq}
      </span>
    </li>
  );
}

const after = (ms) => (ms < 100 ? " at once" : ` after ${(ms / 1000).toFixed(1)} s`);

function Moved({ note }) {
  return (
    <li className="moved">
      {note.chosen
        ? `You moved from ${note.from} to ${note.to}.`
        : `${note.from} stopped answering. You were moved to ${note.to}${after(note.ms)}.`}
    </li>
  );
}

// The same name has the same colour for everybody.
function Avatar({ name }) {
  let hash = 0;
  for (const letter of name) hash = (hash * 31 + letter.codePointAt(0)) % 997;
  return (
    <span className={`avatar tint-${hash % 6}`} aria-hidden="true">
      {[...name][0].toUpperCase()}
    </span>
  );
}

// -- writing ------------------------------------------------------------------------------------
function Composer({ onSay, error }) {
  const [text, setText] = useState("");
  const say = () => {
    if (!text.trim()) return;
    onSay(text.trim());
    setText("");
  };
  return (
    <form
      className="composer"
      onSubmit={(event) => {
        event.preventDefault();
        say();
      }}
    >
      {error && <p className="error">The server refused the last message: {error}</p>}
      <textarea
        value={text}
        rows={Math.min(5, text.split("\n").length)}
        maxLength={2000}
        placeholder="Write a message"
        aria-label="Message"
        autoFocus
        onChange={(e) => setText(e.target.value)}
        onKeyDown={(e) => {
          if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) {
            e.preventDefault();
            say();
          }
        }}
      />
      <button className="primary" disabled={!text.trim()}>
        Send
      </button>
    </form>
  );
}
