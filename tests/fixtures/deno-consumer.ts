// Check a Deno app that imports Zod directly, outside the SDK's aliases.
// Zod 3's bundled v4 types can differ from the installed Zod 4 package.
import { z as v3 } from "npm:zod@^3.25.63"
import { z as v4 } from "npm:zod@^4.6.6"
import * as mini from "npm:zod@^4.6.6/v4/mini"
import type { PathwaysBuilder } from "../../src/mod.ts"

function register(builder: PathwaysBuilder) {
  const app = builder
    .register({ flowType: "book", eventType: "legacy", schema: v3.object({ seats: v3.number() }) })
    .register({ flowType: "book", eventType: "current", schema: v4.object({ seats: v4.number() }) })
    .register({ flowType: "book", eventType: "mini", schema: mini.object({ seats: mini.number() }) })
  const seats: number = app.get("book/current").seats
  app.write("book/mini", { data: { seats } })
  // @ts-expect-error A string must still be rejected by the current contract.
  app.write("book/current", { data: { seats: "4" } })
}
void register
