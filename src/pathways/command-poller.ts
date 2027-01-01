import { redeliveryConfig, type RedeliveryOutcome } from "./redelivery.ts"
import { z } from "zod"
import type { Logger } from "./logger.ts"
import type { LogLevel } from "./builder.ts"

/**
 * One pending control-plane command.
 *
 * `sourceFlowTypes` entries are either a bare flow type (`"orders.0"`, meaning every pump
 * group on it) or a composite `"orders.0::hot"` naming exactly one pump.
 */
export interface PendingCommand {
  id: string
  type: string
  config?: unknown
  createdAt?: unknown
  timeoutMs?: unknown
  pathwayId?: unknown
  deadline?: number
  position: Record<string, unknown> | null
  sourceFlowTypes: string[] | null
  reason: string | null
  stopAt: string | null
}

/**
 * Wire schema for the pending-commands response.
 *
 * The response is validated rather than cast. A malformed command must be rejected here,
 * because everything downstream acts on a live pump: a bad `position` would reposition a
 * cursor and a bad target list would pause the wrong pathway.
 *
 * Unknown fields are allowed through unchanged, so the control plane can add fields
 * without breaking older clients.
 */
const pendingCommandSchema = z.object({
  id: z.string().min(1),
  type: z.string().min(1),
  config: z.unknown(),
  createdAt: z.unknown(),
  timeoutMs: z.unknown(),
  pathwayId: z.unknown(),
  position: z.record(z.string(), z.unknown()).nullish().transform((value) => value ?? null),
  sourceFlowTypes: z.array(z.string()).nullish().transform((value) => value ?? null),
  reason: z.string().nullish().transform((value) => value ?? null),
  stopAt: z.string().nullish().transform((value) => value ?? null),
})

const pendingCommandsResponseSchema = z.object({
  commands: z.array(pendingCommandSchema),
})

export interface CommandPollerOptions {
  cpBaseUrl: string
  pathwayId: string
  apiKey: string
  intervalMs: number
  logger: Logger
  onCommand: (command: PendingCommand) => Promise<void | RedeliveryOutcome>
  logLevel: {
    pollSuccess: LogLevel
    pollFailure: LogLevel
  }
}

function formatAuthHeader(apiKey: string): string {
  return `ApiKey ${apiKey.startsWith("fc_") ? `${apiKey.split("_")[1]}:${apiKey}` : apiKey}`
}

export class CommandPoller {
  private readonly cpBaseUrl: string
  private readonly pathwayId: string
  private readonly apiKey: string
  private readonly intervalMs: number
  private readonly logger: Logger
  private readonly onCommand: (command: PendingCommand) => Promise<void | RedeliveryOutcome>
  private readonly logLevel: { pollSuccess: LogLevel; pollFailure: LogLevel }
  private timer: ReturnType<typeof setInterval> | null = null
  private stopped = false
  private polling = false
  private readonly claims = new Map<string, number>()

  constructor(options: CommandPollerOptions) {
    this.cpBaseUrl = options.cpBaseUrl
    this.pathwayId = options.pathwayId
    this.apiKey = options.apiKey
    this.intervalMs = options.intervalMs
    this.logger = options.logger
    this.onCommand = options.onCommand
    this.logLevel = options.logLevel
  }

  start(): void {
    if (this.timer) return
    this.stopped = false

    this.logger.debug("Command poller starting", {
      pathwayId: this.pathwayId,
      intervalMs: this.intervalMs,
    })

    // Poll immediately on start, then on interval
    this.poll()
    this.timer = setInterval(() => this.poll(), this.intervalMs)
  }

  stop(): void {
    this.stopped = true
    if (this.timer) {
      clearInterval(this.timer)
      this.timer = null
    }
    this.logger.debug("Command poller stopped", { pathwayId: this.pathwayId })
  }

  private async poll(): Promise<void> {
    // Guard against overlapping polls
    if (this.polling) return
    this.polling = true

    try {
      const url = `${this.cpBaseUrl}/api/v1/pathways/${this.pathwayId}/commands/pending`
      const response = await fetch(url, {
        method: "GET",
        headers: {
          Authorization: formatAuthHeader(this.apiKey),
        },
      })

      if (!response.ok) {
        this.logger[this.logLevel.pollFailure]("Command poll failed", {
          pathwayId: this.pathwayId,
          status: response.status,
        })
        return
      }

      const parsed = pendingCommandsResponseSchema.safeParse(await response.json())

      if (!parsed.success) {
        this.logger[this.logLevel.pollFailure]("Command poll returned a malformed response", {
          pathwayId: this.pathwayId,
          issues: parsed.error.issues.map((issue) => `${issue.path.join(".")}: ${issue.message}`),
        })
        return
      }

      const body = parsed.data

      if (body.commands.length === 0) {
        this.logger[this.logLevel.pollSuccess]("Command poll: no pending commands", {
          pathwayId: this.pathwayId,
        })
        return
      }

      this.logger.info("Command poll: received commands", {
        pathwayId: this.pathwayId,
        count: body.commands.length,
      })

      for (const command of body.commands) {
        await this.handleCommand(command)
      }
    } catch (err) {
      this.logger[this.logLevel.pollFailure]("Command poll error", {
        pathwayId: this.pathwayId,
        error: err instanceof Error ? err.message : String(err),
      })
    } finally {
      this.polling = false
    }
  }

  // Write once. If the reply is lost, only a read proving this invocation's
  // ownership can authorize delivery. Include projection lag in the same budget.
  private async claim(
    commandId: string,
    deadline: number,
    statusUrl: string,
    headers: Record<string, string>,
  ): Promise<boolean> {
    const attemptId = crypto.randomUUID()
    const until = Math.min(deadline, Date.now() + 45000)
    let verify = false
    let delay = 0
    while (Date.now() < until && !this.stopped) {
      if (delay) await new Promise((resolve) => setTimeout(resolve, Math.min(delay, Math.max(0, until - Date.now()))))
      const remaining = until - Date.now()
      if (remaining <= 0 || this.stopped) return false
      const signal = AbortSignal.timeout(Math.min(remaining, verify ? 5000 : 12000))
      try {
        const response = await fetch(verify ? statusUrl.replace(/\/status$/, "/verify-claim") : statusUrl, {
          method: "POST",
          headers,
          signal,
          redirect: "error",
          body: JSON.stringify(verify ? { attemptId } : { phase: "acknowledged", attemptId }),
        })
        if (!response.ok) {
          await response.body?.cancel().catch(() => {})
          if (response.status < 500 && response.status !== 408) return false
          throw new Error("Claim response unavailable")
        }
        const reply = z.object({ commandId: z.literal(commandId), phase: z.enum(["acknowledged", "dispatched"]) })
          .safeParse(await response.json())
        if (!reply.success) return false
        if (reply.data.phase === "acknowledged") return Date.now() < until && !this.stopped
        if (!verify) return false
      } catch (error) {
        if (error instanceof SyntaxError) return false
      }
      if (verify) delay = Math.min(5000, delay ? delay * 2 : 1000)
      verify = true
    }
    return false
  }

  private async handleCommand(command: PendingCommand): Promise<void> {
    const statusUrl = `${this.cpBaseUrl}/api/v1/pathways/${this.pathwayId}/commands/${command.id}/status`
    const headers = {
      "Content-Type": "application/json",
      Authorization: formatAuthHeader(this.apiKey),
    }

    if (command.type === "redeliverEvents") {
      // A stale pending response must not run a selected event twice while
      // the acknowledgement is still being projected.
      const now = Date.now()
      for (const [id, expires] of this.claims) {
        if (expires <= now) this.claims.delete(id)
      }
      if (
        this.claims.has(command.id) || command.pathwayId !== this.pathwayId ||
        !z.string().uuid().safeParse(command.id).success ||
        typeof command.createdAt !== "string" || typeof command.timeoutMs !== "number"
      ) return
      const expires = Date.parse(command.createdAt) + Math.min(command.timeoutMs, 1500000)
      const deadline = Math.min(now + 120000, expires)
      if (!Number.isFinite(deadline) || now >= deadline) return
      this.claims.set(command.id, expires)
      const report = async (phase: string, details?: string) => {
        const response = await fetch(statusUrl, {
          method: "POST",
          headers,
          body: JSON.stringify({ phase, ...(details === undefined ? {} : { details }) }),
          signal: AbortSignal.timeout(35000),
          redirect: "error",
        })
        if (!response.ok) throw new Error("Redelivery status unavailable")
        z.object({ commandId: z.literal(command.id), phase: z.literal(phase) }).parse(await response.json())
      }
      if (!await this.claim(command.id, deadline, statusUrl, headers)) return
      let outcome: void | RedeliveryOutcome
      try {
        outcome = await this.onCommand({ ...command, deadline })
      } catch {
        const config = redeliveryConfig.safeParse(command.config)
        outcome = {
          results: config.success
            ? config.data.eventIds.map((eventId) => ({
              eventId,
              status: "failed" as const,
              reason: "inactive" as const,
            }))
            : [],
        }
      }
      await report(
        outcome?.results.length && outcome.results.every((result) => result.status === "delivered")
          ? "running"
          : "failed",
        JSON.stringify(outcome ?? { results: [] }),
      )
      return
    }

    // Acknowledge receipt
    try {
      await fetch(statusUrl, {
        method: "POST",
        headers,
        body: JSON.stringify({ phase: "acknowledged" }),
      })
    } catch {
      // Best-effort ack — continue with execution
    }

    // Execute command
    try {
      await this.onCommand(command)

      // Report success
      await fetch(statusUrl, {
        method: "POST",
        headers,
        body: JSON.stringify({ phase: "running" }),
      })

      this.logger.info("Command executed successfully", {
        commandId: command.id,
        type: command.type,
        pathwayId: this.pathwayId,
      })
    } catch (err) {
      const details = err instanceof Error ? err.message : String(err)

      // Report failure
      try {
        await fetch(statusUrl, {
          method: "POST",
          headers,
          body: JSON.stringify({ phase: "failed", details }),
        })
      } catch {
        // Best-effort status report
      }

      this.logger.error("Command execution failed", err instanceof Error ? err : new Error(details), {
        commandId: command.id,
        type: command.type,
        pathwayId: this.pathwayId,
      })
    }
  }
}
