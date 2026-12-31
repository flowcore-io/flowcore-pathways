// Copied into a clean project and compiled against the packed declarations.
import assert from "node:assert/strict"
import { mock } from "node:test"
import { PathwaysBuilder } from "@flowcore/pathways"
import { z } from "zod"
import { z as v3 } from "zod/v3"
import { z as v4 } from "zod/v4"
import * as mini from "zod/v4/mini"

const legacyCalls = mock.method(v3.ZodType.prototype, "safeParse")
const schema = z.object({ count: z.string().transform(Number) })
const builder = new PathwaysBuilder({
  baseUrl: "http://localhost",
  tenant: "test",
  dataCore: "test",
  apiKey: "test",
  autoProvision: { dataCore: false, flowType: false, eventType: false, pathway: false },
})
const app = builder.register({ flowType: "book", eventType: "seats", schema })
  .register({ flowType: "book", eventType: "empty" })
  .register({ flowType: "book", eventType: "file", isFilePathway: true, schema })
const event = {
  eventId: "first",
  timeBucket: "20261201000000",
  tenant: "test",
  dataCoreId: "test",
  flowType: "book",
  eventType: "seats",
  metadata: {},
  validTime: new Date().toISOString(),
  payload: { count: "7" },
}
let observed: number | undefined
app.handle("book/seats", (data) => {
  observed = data.payload.count
})
await app.process("book/seats", event)
assert.equal(observed, 7)
await app.process("book/empty", { ...event, eventType: "empty", eventId: "empty", payload: {} })
await assert.rejects(
  // @ts-expect-error wrong batch input, rejected before any transport call
  app.write("book/seats", { batch: true, data: [{ count: 4 }] }),
  /0.count:/,
)
await assert.rejects(
  // @ts-expect-error missing file fields
  app.write("book/file", { data: { count: "1" } }),
  /fileId:/,
)
if ("_zod" in schema) assert.equal(legacyCalls.mock.callCount(), 0)
else assert(legacyCalls.mock.callCount() > 0)
mock.restoreAll()

// Compile-only checks for applications mixing generations and deriving types.
function checkTypes<S extends v3.AnyZodObject>(legacy: S, input: v3.input<S>) {
  const contract: Parameters<PathwaysBuilder["register"]>[0] = { flowType: "f", eventType: "e", schema: legacy }
  builder.register(contract)
  const mixed = builder.register({ flowType: "f", eventType: "v3", schema: legacy })
    .register({ flowType: "f", eventType: "v4", schema: v4.object({ id: v4.string() }) })
    .register({ flowType: "f", eventType: "mini", schema: mini.object({ id: mini.number() }), writable: false })
  mixed.write("f/v3", { data: input })
  mixed.write("f/v4", { data: { id: "x" } })
  // @ts-expect-error read-only pathway
  mixed.write("f/mini", { data: { id: 1 } })
  const value: v3.infer<S> = mixed.get("f/v3")
  const id: number = mixed.get("f/mini").id
  return { value, id }
}
void checkTypes
