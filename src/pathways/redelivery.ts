import { DataCoreFetchCommand, EventListCommand, FlowcoreClient } from "@flowcore/sdk"
import { TimeUuid } from "@flowcore/time-uuid"
import { z } from "zod"
import type { FlowcoreEvent } from "../contracts/event.ts"
import { CHUNK_ENVELOPE_FIELD, hasChunkedMetadata } from "./chunking.ts"

// Keep the generated declarations independent of the installed Zod major.
interface RedeliveryConfig {
  tenant: string
  dataCoreId: string
  flowType: string
  eventType: string
  eventTypeId: string
  eventIds: string[]
}

const eventId = z.string().uuid().regex(/^[\da-f]{8}-[\da-f]{4}-1/i).toLowerCase()

// The command contains references only. Validate the entire batch against the
// local subscription before allowing any handler call.
export const redeliveryConfig: {
  parse(value: unknown): RedeliveryConfig
  safeParse(value: unknown): { success: true; data: RedeliveryConfig } | { success: false }
} = z.object({
  tenant: z.string().min(1),
  dataCoreId: z.string().uuid(),
  flowType: z.string().min(1),
  eventType: z.string().min(1),
  eventTypeId: z.string().uuid(),
  eventIds: z.array(eventId).min(1).max(10).refine((ids) => new Set(ids).size === ids.length),
}).strict()

export async function readRedeliveryEvents(
  config: RedeliveryConfig,
  dataCore: string,
  apiKey: string,
  checkActive: () => void,
  deadline: number,
): Promise<(FlowcoreEvent | null)[]> {
  const client = new FlowcoreClient({ apiKey, retry: null })
  const { tenant, eventTypeId, dataCoreId, flowType, eventType } = config
  // SDK reads cannot be cancelled. Release the command poller on expiry and
  // discard a late response without invoking any handler.
  let timer: ReturnType<typeof setTimeout> | undefined
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error("Redelivery read expired")), Math.max(0, deadline - Date.now()))
  })
  try {
    const core = await Promise.race([client.execute(new DataCoreFetchCommand({ tenant, dataCore })), expired])
    if (core.id !== dataCoreId || core.tenant !== tenant || core.isDeleting) {
      throw new Error("Redelivery data core mismatch")
    }
    const events: (FlowcoreEvent | null)[] = []
    for (const id of config.eventIds) {
      try {
        checkActive()
        const date = TimeUuid.fromString(id).getDate()
        const timeBucket = date.toISOString().slice(0, 13).replace(/[-T]/g, "") + "0000"
        // fromEventId is inclusive. toEventId would exclude the requested ID.
        const result = await Promise.race([
          client.execute(
            new EventListCommand({
              tenant,
              eventTypeId,
              timeBucket,
              fromEventId: id,
              pageSize: 1,
              order: "asc",
              includeSensitiveData: false,
            }),
          ),
          expired,
        ])
        const [event] = result.events
        if (
          result.events.length !== 1 || event.eventId.toLowerCase() !== id || event.tenant !== tenant ||
          event.dataCoreId !== dataCoreId || event.flowType !== flowType || event.eventType !== eventType ||
          event.timeBucket !== timeBucket || hasChunkedMetadata(event.metadata) || CHUNK_ENVELOPE_FIELD in event.payload
        ) {
          throw new Error("Selected event missing, out of scope or part of a chunk")
        }
        events.push(event)
      } catch {
        events.push(null)
      }
    }
    return events
  } finally {
    clearTimeout(timer)
  }
}

export interface RedeliveryResult {
  eventId: string
  status: "delivered" | "failed" | "unknown"
  reason?: "source" | "inactive" | "receiver" | "interrupted"
}
export interface RedeliveryOutcome {
  results: RedeliveryResult[]
}
