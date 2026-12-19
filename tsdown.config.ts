import type { UserConfig } from "tsdown";

const config: UserConfig = {
  entry: {
    index: "src/index.ts",
    native: "src/native.ts",
    projcache: "src/projcache.ts",
    persistence: "src/persistence.ts",
    query: "src/query.ts",
    history: "src/history.ts",
  },
  outDir: "lib",
  format: "esm",
  platform: "node",
  dts: false,
  sourcemap: true,
  clean: false,
  deps: {
    neverBundle: [
      /^node:/,
      "cordis",
      /^@deepseek-ai\/(?!dsh-deque(?:\/|$))(?!.*\/src\/)/,
      /^zod(?:\/|$)/,
    ],
    alwaysBundle: [/^@deepseek-ai\/.*\/src\//, "@deepseek-ai/dsh-deque"],
    onlyBundle: false,
  },
  outputOptions: {
    entryFileNames: "[name].js",
  },
};

export default config;
