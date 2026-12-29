import "@fontsource-variable/geist";
import "@fontsource-variable/geist-mono";
import { createRoot } from "react-dom/client";
import App from "./App.jsx";
import "../theme.css";
import "./lab.css";

createRoot(document.getElementById("root")).render(<App />);
