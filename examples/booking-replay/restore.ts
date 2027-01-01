import assert from "node:assert/strict"
import { readFileSync } from "node:fs"
import process from "node:process"
import { capacity } from "./capacity.ts"
import { readArchive, type Receipt } from "./portable/archive.ts"
import { type Change, history, rebuild } from "./report.ts"

// This reader has no dependency on the original writer, fixture, SDK or database.
export const receipt: Receipt = JSON.parse(
  readFileSync(new URL("producer.json", import.meta.url), "utf8"),
)

export function restore(file: string): Change[] {
  assert.equal(receipt.schema, "bookings.0/seats-changed.0")
  assert.equal(receipt.source, "booking-replay-sandbox/original-day")
  const changes = readArchive({ file, receipt }).map(
    ({ sequence, id, at, data }) => {
      assert.deepEqual(Object.keys(data), ["booking", "delta"])
      const { booking, delta } = data
      assert(
        typeof booking === "string" && typeof delta === "number",
        "Wrong booking fields",
      )
      return { sequence, id, at, booking, delta }
    },
  )
  return history(changes, receipt.through)
}

if (import.meta.main) {
  const file = process.argv[2]
  assert(file, "Use restore.ts events.ndjson")
  const rows = restore(file)
  console.log(JSON.stringify({
    ...rebuild(rows, receipt.through),
    minutesAtSixOrMore: capacity(rows, receipt.through, 6).minutes,
  }))
}
