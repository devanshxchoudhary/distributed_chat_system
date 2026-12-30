import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// `npm run build` writes web/dist, which every node serves. Node.js is only a build tool.
//   index.html  the app: chat page and dashboard
//   lab.html    the crash lab of scripts/demo.py
export default defineConfig({
  plugins: [react()],
  build: { rollupOptions: { input: ["index.html", "lab.html"] } },
});
