import { assertEquals } from "https://deno.land/std@0.224.0/assert/mod.ts"
import { TimeUuid } from "@flowcore/time-uuid"
import { z } from "zod"
import { PathwaysBuilder } from "../src/mod.ts"
import { CommandPoller, type PendingCommand } from "../src/pathways/command-poller.ts"
import { NoopLogger } from "../src/pathways/logger.ts"

const ids = [0, 2].map((i) => TimeUuid.fromDate(new Date(Date.UTC(2026, 11, 15, 12, 30, i))).toString())
const core = {
  id: crypto.randomUUID(),
  tenant: "local",
  name: "shop",
  tenantId: crypto.randomUUID(),
  description: "",
  accessControl: "private",
  deleteProtection: false,
  isDeleting: false,
  isFlowcoreManaged: false,
}

async function execute(mode: string) {
  const saved = globalThis.fetch
  const phases: string[] = []
  const outcomes: unknown[] = []
  const attempts: string[] = []
  const handled: string[] = []
  const reads: string[] = []
  const tenant = core.tenant
  const pathwayId = crypto.randomUUID()
  const config = {
    tenant,
    dataCoreId: core.id,
    eventTypeId: crypto.randomUUID(),
    flowType: "orders.0",
    eventType: "placed.0",
    eventIds: mode === "duplicate" ? [ids[0], ids[0]] : ids,
  }
  const command = {
    id: crypto.randomUUID(),
    type: "redeliverEvents",
    config,
    pathwayId,
    createdAt: new Date(Date.now() - (mode === "queued" ? 180000 : 0)).toISOString(),
    timeoutMs: mode === "queued" ? 1500000 : ["stalled", "handler-stalled", "ack-late"].includes(mode) ? 150 : 120000,
  }
  const builder = new PathwaysBuilder({
    baseUrl: "http://localhost",
    tenant,
    dataCore: core.name,
    apiKey: "fc_test_fixture",
    pathwayTimeoutMs: 2000,
  })
    .register({
      flowType: config.flowType,
      eventType: config.eventType,
      schema: z.object({ order: z.number() }),
      subscribe: mode !== "write-only",
    })
  builder.handle("orders.0/placed.0", (event) => {
    handled.push(event.eventId)
    if (mode === "pause-after-first") paused = true
    if (mode === "receiver" && event.eventId === ids[0]) return Promise.reject(new Error("private receiver error"))
    if (mode === "handler-stalled") return new Promise<void>(() => {})
    return Promise.resolve()
  })
  let paused = mode === "paused"
  const local = builder as unknown as {
    pathwayPump: unknown
    executePathwayCommand(c: PendingCommand): Promise<unknown>
  }
  local.pathwayPump = { isRunning: true, isPaused: () => paused }
  const poller = new CommandPoller({
    cpBaseUrl: "http://localhost",
    pathwayId,
    apiKey: "fc_test_fixture",
    intervalMs: 1000,
    logger: new NoopLogger(),
    logLevel: { pollSuccess: "debug", pollFailure: "warn" },
    onCommand: (c) =>
      local.executePathwayCommand(c) as ReturnType<
        import("../src/pathways/command-poller.ts").CommandPollerOptions["onCommand"]
      >,
  })
  try {
    globalThis.fetch = async (input, init) => {
      const url = new URL(input instanceof Request ? input.url : input)
      if (url.pathname.endsWith("/pending")) return Response.json({ commands: [command] })
      if (url.pathname.endsWith("/verify-claim")) {
        attempts.push(JSON.parse(String(init?.body)).attemptId)
        if (mode === "ack-uncertain") return new Response(null, { status: 409 })
        if (mode === "ack-late") await new Promise((resolve) => setTimeout(resolve, 180))
        return Response.json({
          commandId: mode === "ack-wrong" ? crypto.randomUUID() : command.id,
          phase: mode === "ack-owned" && attempts.length === 2 ? "dispatched" : "acknowledged",
        })
      }
      if (url.pathname.endsWith("/status")) {
        const { phase, details } = JSON.parse(String(init?.body))
        if (details) outcomes.push(JSON.parse(details))
        phases.push(phase)
        if (phase === "acknowledged") attempts.push(JSON.parse(String(init?.body)).attemptId)
        if (mode.startsWith("ack-") && phase === "acknowledged") throw new Error("ACK response lost")
        if (mode === "terminal-uncertain" && phase !== "acknowledged") throw new Error("terminal response lost")
        return Response.json({ phase, commandId: command.id }, { status: mode === "conflict" ? 409 : 200 })
      }
      if (url.pathname.endsWith("/instance")) return Response.json({ isDedicated: false, instance: null })
      if (url.pathname.endsWith("/data-cores")) return Response.json([core])
      if (url.pathname.endsWith("/events")) {
        if (mode === "stalled") return await new Promise<Response>(() => {})
        assertEquals(url.searchParams.get("pageSize"), "1")
        assertEquals(url.searchParams.get("timeBucket"), "20261215120000")
        assertEquals(url.searchParams.has("toEventId"), false)
        const id = url.searchParams.get("fromEventId")!
        reads.push(id)
        const event = {
          eventId: mode === "missing" && id === ids[1] ? ids[0] : id,
          tenant,
          dataCoreId: core.id,
          flowType: config.flowType,
          eventType: config.eventType,
          validTime: new Date().toISOString(),
          timeBucket: "20261215120000",
          payload: { order: mode === "invalid-payload" && id === ids[0] ? "invalid" : 123 },
          metadata: mode === "chunk" ? { "pathways/chunked": "true" } : {},
        }
        return Response.json({ events: [event] })
      }
      throw new Error("Unexpected request")
    }
    const consumer = poller as unknown as { poll(): Promise<unknown> }
    await consumer.poll()
    await consumer.poll()
    return { phases, handled, reads, outcomes, attempts }
  } finally {
    globalThis.fetch = saved
  }
}

Deno.test("queued bulk work can start after two minutes within its job deadline", async () => {
  const result = await execute("queued")
  assertEquals(result.phases, ["acknowledged", "running"])
  assertEquals(result.handled, ids)
})

Deno.test("redelivery uses the local handler once per exact ID, even under a stale repoll", async () => {
  const result = await execute("ok")
  assertEquals(result.phases, ["acknowledged", "running"])
  assertEquals(result.handled, ids)
  assertEquals(result.reads, ids)
  assertEquals(result.outcomes, [{ results: ids.map((eventId) => ({ eventId, status: "delivered" })) }])
})
for (const mode of ["paused", "write-only", "duplicate", "chunk", "stalled", "conflict"]) {
  Deno.test(`redelivery fails closed for ${mode}`, async () => {
    const result = await execute(mode)
    assertEquals(result.handled, [])
    assertEquals(result.phases, mode === "conflict" ? ["acknowledged"] : ["acknowledged", "failed"])
  })
}

Deno.test("missing source does not block an eligible event", async () => {
  const result = await execute("missing")
  assertEquals(result.handled, [ids[0]])
  assertEquals(result.phases, ["acknowledged", "failed"])
  assertEquals(result.outcomes, [{
    results: [
      { eventId: ids[0], status: "delivered" },
      { eventId: ids[1], status: "failed", reason: "source" },
    ],
  }])
})
Deno.test("receiver failure is uncertain, never retried, and later events progress", async () => {
  const result = await execute("receiver")
  assertEquals(result.handled, ids)
  assertEquals(result.phases, ["acknowledged", "failed"])
  assertEquals(result.outcomes, [{
    results: [
      { eventId: ids[0], status: "unknown", reason: "receiver" },
      { eventId: ids[1], status: "delivered" },
    ],
  }])
})
Deno.test("stalled receiver expires without retry or late handler dispatch", async () => {
  const result = await execute("handler-stalled")
  assertEquals(result.handled, [ids[0]])
  assertEquals(result.phases, ["acknowledged", "failed"])
  assertEquals(result.outcomes, [{
    results: [
      { eventId: ids[0], status: "unknown", reason: "interrupted" },
      { eventId: ids[1], status: "failed", reason: "inactive" },
    ],
  }])
})

Deno.test("pause after first delivery prevents later side effects", async () => {
  const result = await execute("pause-after-first")
  assertEquals(result.handled, [ids[0]])
  assertEquals(result.outcomes, [{
    results: [
      { eventId: ids[0], status: "delivered" },
      { eventId: ids[1], status: "failed", reason: "inactive" },
    ],
  }])
})
Deno.test("payload rejection before handler is definitive and later events progress", async () => {
  const result = await execute("invalid-payload")
  assertEquals(result.handled, [ids[1]])
  assertEquals(result.outcomes, [{
    results: [
      { eventId: ids[0], status: "failed", reason: "receiver" },
      { eventId: ids[1], status: "delivered" },
    ],
  }])
})

Deno.test("uncertain ACK never authorizes side effects", async () => {
  const result = await execute("ack-uncertain")
  assertEquals(result.handled, [])
  assertEquals(result.phases, ["acknowledged"])
})
Deno.test("lost terminal response never repeats side effects", async () => {
  const result = await execute("terminal-uncertain")
  assertEquals(result.handled, ids)
  assertEquals(result.phases, ["acknowledged", "running"])
})

Deno.test("lost ACK uses read-only ownership verification after delayed projection", async () => {
  const r = await execute("ack-owned")
  assertEquals(r.phases, ["acknowledged", "running"])
  assertEquals(typeof r.attempts[0], "string")
  assertEquals(r.attempts, Array(3).fill(r.attempts[0]))
  assertEquals(r.handled, ids)
})
for (const mode of ["ack-late", "ack-wrong"]) {
  Deno.test(mode + " proof cannot authorize delivery", async () => {
    const r = await execute(mode)
    assertEquals(r.handled, [])
    assertEquals(r.reads, [])
    assertEquals(r.phases, ["acknowledged"])
  })
}
