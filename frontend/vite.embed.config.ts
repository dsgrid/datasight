import path from "node:path";
import { defineConfig } from "vite";
import { svelte } from "@sveltejs/vite-plugin-svelte";
import tailwindcss from "@tailwindcss/vite";

/**
 * Builds the custom elements that other applications embed, in a directory that can be
 * served at any path. Plotly and the map libraries are chunks that load on first use.
 */
export default defineConfig({
  // Styles of a component must be in the script, which adds them to the shadow root.
  plugins: [svelte({ emitCss: false }), tailwindcss()],
  base: "./",
  publicDir: false,
  resolve: {
    alias: [
      { find: "$lib", replacement: path.resolve(__dirname, "src/lib") },
      // The app adds this to the page. The elements have it in their shadow root.
      {
        find: /^maplibre-gl\/dist\/maplibre-gl\.css$/,
        replacement: path.resolve(__dirname, "src/embed/empty.ts"),
      },
    ],
  },
  build: {
    outDir: "dist-embed",
    emptyOutDir: true,
    chunkSizeWarningLimit: 5000,
    rolldownOptions: {
      input: path.resolve(__dirname, "src/embed/elements.svelte.ts"),
      preserveEntrySignatures: "strict",
      output: {
        entryFileNames: "datasight-embed.js",
        chunkFileNames: "chunks/[name]-[hash].js",
        assetFileNames: "chunks/[name]-[hash][extname]",
      },
    },
  },
});
