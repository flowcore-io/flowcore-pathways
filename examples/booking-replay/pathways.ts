import process from "node:process"
import { PathwaysBuilder, type PumpState } from "@flowcore/pathways"
import { z } from "zod"
import { lastSequence } from "./fixture.ts"
import { type Change, history } from "./report.ts"

const contract = {
  flowType: "bookings.0",
  eventType: "seats-changed.0",
  schema: z.object({
    sequence: z.number().int().positive(),
    id: z.string().min(1),
    at: z.string(),
    booking: z.string().min(1),
    delta: z.number().int(),
  }).strict(),
} as const

const path = "bookings.0/seats-changed.0"

function sandbox() {
  const tenant = process.env.BOOKING_SANDBOX_TENANT
  const apiKey = process.env.BOOKING_SANDBOX_KEY
  if (!tenant || !apiKey) {
    throw new Error(
      "Set BOOKING_SANDBOX_TENANT and BOOKING_SANDBOX_KEY for a disposable sandbox.",
    )
  }
  return new PathwaysBuilder({
    tenant,
    apiKey,
    dataCore: "booking-replay-sandbox",
    baseUrl: "https://webhook.api.flowcore.io",
    runtimeEnv: "development",
    autoProvision: {
      dataCore: false,
      flowType: false,
      eventType: false,
      pathway: false,
    },
  })
}

// The only writer. Never call this from a report or a handler.
export async function seedSandbox(rows: readonly Change[]) {
  const writer = sandbox().register({ ...contract, subscribe: false })
  await writer.write(path, {
    batch: true,
    data: history(rows, lastSequence),
    options: { fireAndForget: true },
  })
}

// A dedicated five-change stream, with a fresh cursor for each read. This is not a live cutover protocol.
export async function readSandbox(timeoutMs = 30_000): Promise<Change[]> {
  const reader = sandbox().register({ ...contract, writable: false })
  const deliveries: Change[] = []
  const ids = new Set<string>()
  let cursor: PumpState = { timeBucket: "19700101000000" }
  const complete = Promise.withResolvers<void>()
  reader.handle(path, ({ payload }) => {
    deliveries.push(payload)
    ids.add(payload.id)
    if (ids.size === lastSequence) complete.resolve()
  })
  reader.onAnyError((error) => complete.reject(error))
  const timeout = setTimeout(() =>
    complete.reject(
      new Error(
        "Incomplete history. Check the sandbox, read access, retention and expected event count.",
      ),
    ), timeoutMs)
  try {
    await Promise.all([
      reader.startPump({
        stateManagerFactory: () => ({
          getState: () => cursor,
          setState: (next) => {
            cursor = next
          },
        }),
        autoProvision: false,
        concurrency: 1,
        notifier: { type: "poller", pollerIntervalMs: 1_000 },
      }),
      complete.promise,
    ])
  } finally {
    clearTimeout(timeout)
    await reader.stopPump()
  }
  return history(deliveries, lastSequence)
}
