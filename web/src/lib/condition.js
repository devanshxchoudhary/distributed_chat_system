// One word for the state of a node, and how it should look.
export function condition(s) {
  if (s.role === "leader") {
    if (s.majority) return { word: "Leader", tone: "leader" };
    return { word: s.collecting_state ? "Leader, collecting" : "Leader, no majority", tone: "warn" };
  }
  const words = {
    backup: ["Backup", "ok"],
    syncing: ["Catching up", "busy"],
    discovering: ["Looking for the group", "busy"],
    electing: ["Holding an election", "busy"],
    waiting: ["Waiting for the winner", "busy"],
  };
  const [word, tone] = words[s.role];
  return { word, tone };
}
