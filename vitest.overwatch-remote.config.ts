// File UUID: 2b8f6d13-9a4e-4c71-8e05-d63a1f9c4b27
// Standalone config for the Overwatch remote-inference tests: runs them under Node with
// the workspace's tsconfig path aliases, without the full monorepo test harness.
import { readFileSync } from "node:fs";
import path from "node:path";
import { defineConfig } from "vitest/config";

const root = import.meta.dirname;
const tsconfig = JSON.parse(
  readFileSync(path.join(root, "tsconfig.json"), "utf8").replace(/^\s*\/\/.*$/gm, ""),
) as { compilerOptions: { paths: Record<string, string[]> } };
const escape = (s: string) => s.replace(/[.*+?^${}()|[\]\\/]/g, "\\$&");
const alias = Object.entries(tsconfig.compilerOptions.paths)
  .filter(([, targets]) => targets[0])
  .map(([key, [target]]) =>
    key.endsWith("/*")
      ? {
          find: new RegExp(`^${escape(key.slice(0, -2))}/(.*)$`),
          replacement:
            path.join(root, target!.replace(/\*.*$/, "")) +
            "$1" +
            (target!.endsWith(".ts") ? ".ts" : ""),
        }
      : { find: new RegExp(`^${escape(key)}$`), replacement: path.join(root, target!) },
  );

export default defineConfig({
  resolve: { alias },
  test: { include: ["packages/ai/src/remote/**/*.test.ts"], environment: "node", pool: "forks" },
});
