// ex. scripts/build_npm.ts
import { build, emptyDir } from "@deno/dnt"
import denoJson from "../deno.json" with { type: "json" }
await emptyDir("./npm")

// JSR resolves both Zod generations. dnt needs one range per npm package,
// so build against the subpaths of the same peer used by the npm consumer.
const imports = Object.fromEntries(
  Object.entries(denoJson.imports).map(([key, value]) => [
    key,
    key.startsWith("zod/") ? denoJson.imports.zod + key.slice("zod".length) : value,
  ]),
)
const importMap = await Deno.makeTempFile({ suffix: ".json" })
await Deno.writeTextFile(importMap, JSON.stringify({ imports }))

await build({
  entryPoints: ["./src/mod.ts"],
  test: false,
  outDir: "./npm",
  importMap,
  shims: {
    // see JS docs for overview and more options
    deno: true,
    webSocket: true,
  },
  package: {
    name: denoJson.name,
    description: denoJson.description,
    keywords: [
      "typescript",
      "event-sourcing",
      "cqrs",
      "event-store",
      "event-replay",
      "projections",
      "flowcore",
    ],
    version: denoJson.version,
    license: denoJson.license,
    homepage: "https://github.com/flowcore-io/flowcore-pathways#readme",
    repository: {
      type: "git",
      url: "git+https://github.com/flowcore-io/flowcore-pathways.git",
    },
    bugs: {
      url: "https://github.com/flowcore-io/flowcore-pathways/issues",
    },
    optionalDependencies: {
      "bun-sqlite-key-value": "1.13.1",
    },
    dependencies: {
      "bun-sqlite-key-value": undefined as unknown as string,
      "ws": "^8.18.0",
      "zod": undefined as unknown as string,
      // date-fns 4.2.0 dropped the top-level `types` field; TS 5.x (via dnt 0.41.3) can't
      // resolve type defs through its exports map, so pin to the last known-good version.
      "date-fns": "4.1.0",
    },
    devDependencies: {
      "@types/ws": "^8.5.10",
    },
    peerDependencies: {
      "zod": "^3.25.63 || ^4.6.6",
    },
  },
  postBuild() {
    // steps to run after building and before running the tests
    // Deno.copyFileSync("LICENSE", "npm/LICENSE")
    Deno.copyFileSync("README.md", "npm/README.md")

    // Only copy CHANGELOG.md if it exists
    try {
      const changelogStat = Deno.statSync("CHANGELOG.md")
      if (changelogStat.isFile) {
        Deno.copyFileSync("CHANGELOG.md", "npm/CHANGELOG.md")
      }
    } catch (error) {
      if (!(error instanceof Deno.errors.NotFound)) {
        throw error // Rethrow if it's not a "file not found" error
      }
      console.log("CHANGELOG.md not found, skipping copy")
    }
  },
}).finally(() => Deno.remove(importMap))
