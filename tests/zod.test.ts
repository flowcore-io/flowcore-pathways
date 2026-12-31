import { assert, assertEquals, assertRejects, assertThrows } from "https://deno.land/std@0.224.0/assert/mod.ts"
import { Buffer } from "node:buffer"
import { z as installed } from "zod"
import { z as v3 } from "zod/v3"
import { z as v4 } from "zod/v4"
import * as mini from "zod/v4/mini"
import { type FlowcoreEvent, PathwaysBuilder } from "../src/mod.ts"
import { parsePayload, validators } from "../src/pathways/validation.ts"

function builder() {
  return new PathwaysBuilder({
    baseUrl: "http://localhost",
    tenant: "test",
    dataCore: "test",
    apiKey: "test",
    autoProvision: { dataCore: false, flowType: false, eventType: false, pathway: false },
  })
}

// Type-only regression tests. Inference must work for generic v3 helpers, too.
function contracts<S extends v3.AnyZodObject>(schema: S, input: v3.input<S>) {
  const legacy = builder().register({ flowType: "a", eventType: "b", schema })
  const output: v3.infer<S> = legacy.get("a/b")
  legacy.write("a/b", { data: input })
  const contract: Parameters<PathwaysBuilder["register"]>[0] = { flowType: "a", eventType: "c", schema }
  builder().register(contract)

  const event = v4.object({ count: v4.string().transform(Number) })
  const current = legacy.register({ flowType: "a", eventType: "d", schema: event })
  const count: number = current.get("a/d").count
  current.write("a/d", { data: { count: "4" } })
  // @ts-expect-error The input is a string even when output is numeric.
  current.write("a/d", { data: { count: 4 } })
  // @ts-expect-error Unknown keys should not become writable paths.
  current.write("a/other", { data: {} })
  const readOnly = current.register({ flowType: "a", eventType: "r", schema: event, writable: false })
  // @ts-expect-error The consumer cannot publish to a read-only path.
  readOnly.write("a/r", { data: { count: "4" } })
  builder().register({ flowType: "a", eventType: "e" }).write("a/e", { data: { any: true } })
  return { output, count }
}
void contracts

Deno.test("one builder accepts v3, v4 Classic and Mini contracts without mixing array validators", async () => {
  const pathways = builder()
    .register({ flowType: "book", eventType: "old", schema: v3.object({ count: v3.string().transform(Number) }) })
    .register({ flowType: "book", eventType: "new", schema: v4.object({ count: v4.string().transform(Number) }) })
    .register({ flowType: "book", eventType: "mini", schema: mini.object({ count: mini.number() }) })
  const seen: number[] = []
  for (const path of ["book/old", "book/new", "book/mini"] as const) {
    const eventType = path.split("/")[1]
    pathways.handle(path, ({ payload }) => {
      seen.push(payload.count)
    })
    const event: FlowcoreEvent = {
      eventId: crypto.randomUUID(),
      timeBucket: "20261201000000",
      tenant: "test",
      dataCoreId: "test",
      flowType: "book",
      eventType,
      metadata: {},
      validTime: new Date().toISOString(),
      payload: { count: eventType === "mini" ? 4 : "4" },
    }
    await pathways.process(path, event)
    await assertRejects(
      // @ts-expect-error Simulate invalid input. Validation must happen before sending.
      () => pathways.write(path, { batch: true, data: [{ count: false }] }),
      Error,
      "0.count:",
    )
    await assertRejects(
      () => pathways.process(path, { ...event, eventId: crypto.randomUUID(), payload: {} }),
      Error,
      "count:",
    )
  }
  assertEquals(seen, [4, 4, 4])
})

Deno.test("file fields merge lazily, take precedence and distinguish input from delivery", () => {
  const schema = v4.object({
    fileId: v4.number(),
    get tag() {
      return later
    },
  })
  const file = validators(schema, true)
  const later = v4.string()
  const fields = { fileId: "id", fileName: "photo", tag: "test" }
  const upload = { ...fields, fileContent: Buffer.from([1]) }
  const delivery = {
    ...fields,
    fileType: "test",
    fileSize: 1,
    data: "x",
    part: 1,
    totalParts: 1,
    checksum: "a",
    hashType: "b",
  }
  for (const pair of [file, validators(mini.object({ tag: mini.string() }), true)]) {
    assert(parsePayload(pair.input, upload).success)
    assert(!parsePayload(pair.input, delivery).success)
    assert(parsePayload(pair.event, delivery).success)
    assert(!parsePayload(pair.event, upload).success)
    assert(!parsePayload(pair.input, { ...upload, tag: 42 }).success)
  }
})

Deno.test("reject a refined file object before changing the builder", () => {
  const instance = builder()
  const schema = v4.object({ count: v4.number() }).refine((data) => data.count > 0)
  assertThrows(
    () => instance.register({ flowType: "f", eventType: "e", schema, isFilePathway: true }),
    Error,
    "refined",
  )
  assertEquals(Object.keys(instance["pathways"]), [])
  assert(!parsePayload(validators(schema).input, { count: -1 }).success)
})

Deno.test("schemaless validators follow the installed major", () => {
  for (const file of [false, true]) {
    const pair = validators(undefined, file)
    assertEquals("_zod" in pair.input, "_zod" in installed.object({}))
    assertEquals("_zod" in pair.event, "_zod" in installed.object({}))
  }
})
