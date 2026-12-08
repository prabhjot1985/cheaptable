import { resolve } from "node:path";
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// Two pages, one bundle of shared code: /cheaptable/ (tenants) and /ops/ (operators).
// `npm run dev` proxies /api to a running cheaptable-portal (default 127.0.0.1:8090).
export default defineConfig({
  plugins: [react()],
  build: {
    outDir: "dist",
    emptyOutDir: true,
    rollupOptions: {
      input: {
        cheaptable: resolve(__dirname, "cheaptable/index.html"),
        ops: resolve(__dirname, "ops/index.html"),
      },
    },
  },
  server: {
    port: 5173,
    proxy: { "/api": process.env.PORTAL_API ?? "http://127.0.0.1:8090" },
  },
});
