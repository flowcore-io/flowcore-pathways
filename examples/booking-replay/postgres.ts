import process from "node:process"
import assert from "node:assert/strict"
import postgres from "postgres"
import { changes, lastSequence } from "./fixture.ts"
import { history, rebuild } from "./report.ts"

export async function compareReports(mode: "fixture" | "flowcore") {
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
  }
  const rows = history(source, lastSequence)
  assert.deepEqual(rows, changes)

  const sql = postgres(url, { max: 1 })
  try {
    await sql.begin(async (tx) => {
      // In the PostgreSQL-only case this table represents the retained application history.
      // In the Flowcore case it stages a copy. All tables disappear when the transaction ends.
      await tx`CREATE TEMP TABLE seat_changes (
      id text PRIMARY KEY, sequence integer UNIQUE NOT NULL,
      at text NOT NULL, booking text NOT NULL, delta integer NOT NULL
    ) ON COMMIT DROP`
      await tx`INSERT INTO seat_changes ${tx(rows)}`

      const [old] = await tx`
      SELECT (sum(greatest(delta, 0)) - count(*) FILTER (WHERE delta < 0))::int AS reserved
      FROM seat_changes`
      assert.equal(old.reserved, 5)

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
  if (mode !== "fixture" && mode !== "flowcore") throw new Error("Choose fixture or flowcore.")
  await compareReports(mode)
}
