import process from "node:process"
import assert from "node:assert/strict"
import test from "node:test"
import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { capacity } from "./capacity.ts"
import { exportBookings } from "./export.ts"
import { changes, lastSequence } from "./fixture.ts"
import { readSandbox, seedSandbox } from "./pathways.ts"
import { rebuild } from "./report.ts"
import { restore } from "./restore.ts"

test("real npm writer and pump, synthetic HTTP responses, read-only replays", async (t) => {
  process.env.BOOKING_SANDBOX_TENANT = "fixture"
  process.env.BOOKING_SANDBOX_KEY = ["fc", "sy", "fixture"].join("_")
  const bucket = "20260101090000"
  const calls: string[] = []
  const core = "00000000-0000-4000-8000-000000000001"
  const flow = "00000000-0000-4000-8000-000000000002"
  const type = "00000000-0000-4000-8000-000000000003"
  const common = {
    tenantId: "00000000-0000-4000-8000-000000000100",
    description: "Fixture",
    isDeleting: false,
  }
  let payloads: unknown[] = []

  t.mock.method(
    globalThis,
    "fetch",
    async (input: RequestInfo | URL, init?: RequestInit) => {
      const request = new Request(input, init)
      const url = new URL(request.url)
      calls.push(request.method + " " + url.pathname)
      switch (url.pathname) {
        case "/events/fixture/booking-replay-sandbox/bookings.0/seats-changed.0":
          payloads = await request.json() as unknown[]
          return Response.json({
            eventIds: payloads.map(() => crypto.randomUUID()),
          })
        case "/api/v1/data-cores":
          return Response.json([{
            ...common,
            id: core,
            name: "booking-replay-sandbox",
            tenant: "fixture",
            accessControl: "private",
            deleteProtection: true,
            isFlowcoreManaged: false,
          }])
        case "/api/v1/flow-types":
          return Response.json([{
            ...common,
            id: flow,
            dataCoreId: core,
            name: "bookings.0",
          }])
        case "/api/v1/event-types":
          return Response.json([{
            ...common,
            id: type,
            dataCoreId: core,
            flowTypeId: flow,
            name: "seats-changed.0",
            isTruncating: false,
            createdAt: "2026-01-01T09:00:00.000Z",
            updatedAt: null,
          }])
        case "/api/v1/tenants/by-name/fixture/instance":
          return Response.json({ isDedicated: false, instance: null })
        case "/api/v1/time-buckets":
          return Response.json({ timeBuckets: [bucket] })
        case "/api/v1/events":
          return Response.json({
            events: url.searchParams.has("afterEventId") ? [] : payloads.map((payload, i) => ({
              eventId: "00000000-0000-1000-8000-" +
                String(i + 1).padStart(12, "0"),
              tenant: "fixture",
              dataCoreId: core,
              timeBucket: bucket,
              validTime: "2026-01-01T09:00:00.000Z",
              flowType: "bookings.0",
              eventType: "seats-changed.0",
              metadata: {},
              payload,
            })),
          })
        default:
          throw new Error("Unexpected request " + url.pathname)
      }
    },
  )
  await seedSandbox(changes)
  assert.deepEqual(payloads, changes)
  assert.deepEqual(calls, [
    "POST /events/fixture/booking-replay-sandbox/bookings.0/seats-changed.0",
  ])
  calls.length = 0
  // A producer retry with a different transport ID must not increase the count.
  payloads.reverse()
  payloads.unshift(payloads[0])
  const dir = mkdtempSync(join(tmpdir(), "booking-source-"))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const file = join(dir, "events.ndjson")
  for (let i = 0; i < 2; i++) {
    const rows = await readSandbox(3_000)
    exportBookings(file, rows)
    assert.deepEqual(restore(file), changes)
    assert.deepEqual(rows, changes)
    assert.equal(rebuild(rows, lastSequence).peak, 7)
    assert.equal(capacity(rows, lastSequence, 6).minutes, 14)
  }
  if (process.env.BOOKING_TEST_POSTGRES === "1") {
    const { compareReports } = await import("./postgres.ts")
    await compareReports("flowcore")
    const requests = calls.length
    await compareReports("archive", file)
    assert.equal(calls.length, requests)
  }
  // Delivery order differs from producer order. Remove both copies of the last business event.
  const complete = payloads
  payloads = payloads.slice(2)
  await assert.rejects(readSandbox(500), /Incomplete history/)
  payloads = complete
  assert.deepEqual(await readSandbox(3_000), changes)
  assert.ok(calls.includes("GET /api/v1/events"))
  assert.ok(calls.every((call) => call.startsWith("GET ")), calls.join("\n"))
})
