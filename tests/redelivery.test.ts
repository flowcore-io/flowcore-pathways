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
    createdAt: new Date().toISOString(),
    timeoutMs: mode === "stalled" ? 150 : 120000,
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
    return Promise.resolve()
  })
  const local = builder as unknown as { pathwayPump: unknown; executePathwayCommand(c: PendingCommand): Promise<void> }
  local.pathwayPump = { isRunning: true, isPaused: () => mode === "paused" }
  const poller = new CommandPoller({
    cpBaseUrl: "http://localhost",
    pathwayId,
    apiKey: "fc_test_fixture",
    intervalMs: 1000,
    logger: new NoopLogger(),
    logLevel: { pollSuccess: "debug", pollFailure: "warn" },
    onCommand: (c) => local.executePathwayCommand(c),
  })
  try {
    globalThis.fetch = async (input, init) => {
      const url = new URL(input instanceof Request ? input.url : input)
      if (url.pathname.endsWith("/pending")) return Response.json({ commands: [command] })
      if (url.pathname.endsWith("/status")) {
        const { phase } = JSON.parse(String(init?.body))
        phases.push(phase)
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
          payload: { order: 123 },
          metadata: mode === "chunk" ? { "pathways/chunked": "true" } : {},
        }
        return Response.json({ events: [event] })
      }
      throw new Error("Unexpected request")
    }
    const consumer = poller as unknown as { poll(): Promise<void> }
    await consumer.poll()
    await consumer.poll()
    return { phases, handled, reads }
  } finally {
    globalThis.fetch = saved
  }
}

Deno.test("redelivery uses the local handler once per exact ID, even under a stale repoll", async () => {
  assertEquals(await execute("ok"), { phases: ["acknowledged", "running"], handled: ids, reads: ids })
})
for (const mode of ["paused", "write-only", "duplicate", "missing", "chunk", "stalled", "conflict"]) {
  Deno.test(`redelivery fails closed for ${mode}`, async () => {
    const result = await execute(mode)
    assertEquals(result.handled, [])
    assertEquals(result.phases, mode === "conflict" ? ["acknowledged"] : ["acknowledged", "failed"])
  })
}
