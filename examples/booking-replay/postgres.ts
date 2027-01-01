import process from "node:process"
import assert from "node:assert/strict"
import postgres from "postgres"
import { capacity } from "./capacity.ts"
import { changes, lastSequence } from "./fixture.ts"
import { history, rebuild } from "./report.ts"
import { restore } from "./restore.ts"

export async function compareReports(mode: "fixture" | "flowcore" | "archive", file?: string) {
  const url = process.env.BOOKING_DATABASE_URL
  if (!url) {
    throw new Error(
      "Set BOOKING_DATABASE_URL to a disposable PostgreSQL database.",
    )
  }
  let source = changes
  if (mode === "flowcore") {
    const { readSandbox } = await import("./pathways.ts")
    source = await readSandbox()
  } else if (mode === "archive") {
    assert(file, "Use postgres.ts archive events.ndjson")
    source = restore(file)
  }
  const rows = history(source, lastSequence)
  assert.deepEqual(rows, changes)

  const sql = postgres(url, { max: 1 })
  try {
    await sql.begin(async (tx) => {
      // Only a staging copy. Both schemas can be built directly from the event history.
      await tx`CREATE TEMP TABLE seat_changes (
      id text PRIMARY KEY, sequence integer UNIQUE NOT NULL,
      at text NOT NULL, booking text NOT NULL, delta integer NOT NULL
    ) ON COMMIT DROP`
      await tx`INSERT INTO seat_changes ${tx(rows)}`

      // Day one: the booking screen only needs a current balance.
      await tx`CREATE TEMP TABLE booking_v1 ON COMMIT DROP AS
        SELECT booking, sum(delta)::int AS held FROM seat_changes GROUP BY booking`
      const oldScreen = async () =>
        Object.fromEntries(
          (await tx`SELECT booking, held FROM booking_v1`).map((row) => [row.booking, row.held]),
        )
      const before = await oldScreen()
      assert.deepEqual(before, rebuild(rows, lastSequence).byBooking)

      // New owner: keep the old screen available while building a different per-booking schema.
      // A snapshot of booking_v1 alone cannot tell us how many seats were released.
      await tx`CREATE TEMP TABLE booking_v2 ON COMMIT DROP AS
        SELECT booking, sum(greatest(delta, 0))::int AS added,
          sum(greatest(-delta, 0))::int AS released, max(at) AS last_change
        FROM seat_changes GROUP BY booking`
      const revised = await tx`SELECT *, added - released AS held FROM booking_v2 ORDER BY booking`
      assert.deepEqual([...revised], [
        { booking: "A", added: 3, released: 2, last_change: "09:38", held: 1 },
        { booking: "B", added: 4, released: 1, last_change: "09:45", held: 3 },
      ])
      assert.deepEqual(Object.fromEntries(revised.map((row) => [row.booking, row.held])), before)
      assert.deepEqual(await oldScreen(), before)
      console.log("Reconciled booking_v2 with booking_v1", [...revised])

      const [old] = await tx`
      SELECT (sum(greatest(delta, 0)) - count(*) FILTER (WHERE delta < 0))::int AS reserved
      FROM seat_changes`
      assert.equal(old.reserved, 5)

      // Independently check the planning service for both counting rules.
      for (const limit of [6, 5]) {
        const [window] = await tx`WITH levels AS (
          SELECT sum(delta) OVER (ORDER BY sequence) AS seats,
            lead(at::time) OVER (ORDER BY sequence) - at::time AS span FROM seat_changes
        ) SELECT coalesce(sum(extract(epoch FROM span)) FILTER (WHERE seats >= ${limit}), 0)::int / 60 AS minutes
          FROM levels`
        assert.equal(window.minutes, capacity(rows, lastSequence, limit).minutes)
      }

      for (const destination of ["report_1", "report_2"]) {
        await tx`CREATE TEMP TABLE ${tx(destination)} ON COMMIT DROP AS
        WITH timeline AS (
          SELECT sequence, at, sum(delta) OVER (ORDER BY sequence) AS seats FROM seat_changes
        ), balances AS (
          SELECT booking, sum(delta) AS seats FROM seat_changes GROUP BY booking
        )
        SELECT seats::int AS peak, at AS "peakAt",
          (SELECT sum(delta)::int FROM seat_changes) AS reserved,
          (SELECT sum(greatest(-delta, 0))::int FROM seat_changes) AS cancelled,
          (SELECT jsonb_object_agg(booking, seats) FROM balances) AS "byBooking"
        FROM timeline ORDER BY seats DESC, sequence LIMIT 1`
        const [report] = await tx`SELECT * FROM ${tx(destination)}`
        assert.deepEqual(report, rebuild(rows, lastSequence))
        console.log(destination, report)
      }
    })
  } finally {
    await sql.end()
  }
}

if (import.meta.main) {
  const mode = process.argv[2] ?? "fixture"
  if (mode !== "fixture" && mode !== "flowcore" && mode !== "archive") {
    throw new Error("Choose fixture, flowcore or archive.")
  }
  await compareReports(mode, process.argv[3])
}
