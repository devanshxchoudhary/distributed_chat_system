// Connects the chat page to a ChatClient (lib/chatClient.js).
import { useEffect, useMemo, useSyncExternalStore } from "react";
import { ChatClient } from "../lib/chatClient.js";
import { newId } from "../lib/ids.js";

// sessionStorage belongs to one tab, so two tabs in one browser can be two different users.
const KEY = "dchat";

function read() {
  try {
    return JSON.parse(sessionStorage.getItem(KEY)) ?? {};
  } catch {
    return {};
  }
}
const write = (change) => sessionStorage.setItem(KEY, JSON.stringify({ ...read(), ...change }));

export const session = {
  // The name from the last visit of this tab, or from a link like /?name=alice
  username: () =>
    read().username ?? new URLSearchParams(window.location.search).get("name")?.trim().slice(0, 40),
  join: (username) => write({ username, clientId: newId(), pending: [] }),
  leave: () => {
    sessionStorage.removeItem(KEY);
    window.history.replaceState(null, "", window.location.pathname); // forget ?name= too
  },
};

export function useChatSocket(username) {
  const client = useMemo(() => {
    if (read().username !== username) session.join(username);
    return new ChatClient({
      url: `ws://${window.location.host}/ws`,
      clientId: read().clientId,
      username,
      storage: {
        load: read,
        save: (change) => {
          if (read().username === username) write(change);
        },
      },
    });
  }, [username]);
  useEffect(() => {
    client.start();
    return () => client.stop();
  }, [client]);
  return [useSyncExternalStore(client.subscribe, client.snapshot), client];
}
