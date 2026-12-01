import path from "node:path";
import { defineConfig } from "vite";

/**
 * Builds the scripts that exported HTML pages inline. This is separate from the
 * app build so that each entry is one self-contained file with a fixed name.
 */
export default defineConfig({
  publicDir: false,
  resolve: {
    alias: {
      $lib: path.resolve(__dirname, "src/lib"),
    },
  },
  build: {
    outDir: "dist/assets",
    emptyOutDir: false,
    lib: {
      // Entries must not share runtime imports: a shared chunk could not be inlined.
      entry: {
        renderDeckMap: path.resolve(__dirname, "src/export/renderDeckMap.ts"),
        interactiveSession: path.resolve(__dirname, "src/export/interactiveSession.ts"),
      },
      formats: ["es"],
      fileName: (_format, name) => `${name}.js`,
    },
  },
});
