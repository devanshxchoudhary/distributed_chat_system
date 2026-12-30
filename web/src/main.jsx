import "@fontsource-variable/geist";
import "@fontsource-variable/geist-mono";
import { useSyncExternalStore } from "react";
import { createRoot } from "react-dom/client";
import ChatPage from "./pages/ChatPage.jsx";
import DashboardPage from "./pages/DashboardPage.jsx";
import "./theme.css";
import "./app.css";

const onHash = (changed) => {
  window.addEventListener("hashchange", changed);
  return () => window.removeEventListener("hashchange", changed);
};

// Two pages, chosen by the part of the address after #. Leaving the chat page for the
// dashboard closes its WebSocket; what was not delivered yet is kept (lib/chatClient.js).
function App() {
  const hash = useSyncExternalStore(onHash, () => window.location.hash);
  return hash === "#dashboard" ? <DashboardPage /> : <ChatPage />;
}

createRoot(document.getElementById("root")).render(<App />);
