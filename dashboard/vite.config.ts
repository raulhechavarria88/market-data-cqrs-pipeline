import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig({
  plugins: [react()],
  server: {
    // Everything goes through the gateway, never straight to a service.
    proxy: { "/api": "http://localhost:8080" },
  },
});
