import path from "node:path";
import { defineConfig, mergeConfig } from "vite";
import embed from "./vite.embed.config";

/**
 * Builds the script of an exported dashboard beside the custom elements: one file, because
 * a browser loads no modules from a page that is opened as a file.
 */
export default mergeConfig(
  { ...embed, build: {} },
  defineConfig({
    build: {
      outDir: "dist-embed",
      emptyOutDir: false,
      chunkSizeWarningLimit: 20000,
      // The worker of the maps too
      assetsInlineLimit: Number.MAX_SAFE_INTEGER,
      rolldownOptions: {
        input: path.resolve(__dirname, "src/embed/page.ts"),
        output: { codeSplitting: false, entryFileNames: "datasight-page.js" },
      },
    },
  }),
);
