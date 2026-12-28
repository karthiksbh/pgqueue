import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// Builds into the Django app's static folder with fixed names, so
// templates/pgqueue/dashboard.html can reference them and pip users never need Node.
export default defineConfig({
  plugins: [react()],
  build: {
    outDir: "../pgqueue/static/pgqueue/dashboard",
    emptyOutDir: true,
    rollupOptions: {
      input: "src/main.tsx",
      output: {
        entryFileNames: "dashboard.js",
        assetFileNames: "dashboard[extname]",
      },
    },
  },
});
