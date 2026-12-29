import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// `npm run build` writes web/dist, which Python serves. Node.js is only a build tool here.
// `npm run dev` serves the page itself and passes /demo calls on to scripts/demo.py.
export default defineConfig({
  plugins: [react()],
  server: { proxy: { "/demo": "http://127.0.0.1:8000" } },
});
