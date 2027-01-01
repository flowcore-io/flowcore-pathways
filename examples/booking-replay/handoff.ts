import assert from "node:assert/strict"
import process from "node:process"
import { capacity } from "./capacity.ts"
import { changes, lastSequence } from "./fixture.ts"
import { type Change, history, rebuild } from "./report.ts"

// The support team can change its schema without modifying the booking screen.
export function supportView(deliveries: readonly Change[], through: number) {
  const bookings = new Map<string, { added: number; released: number; lastChange: string }>()
  for (const { booking, delta, at } of history(deliveries, through)) {
    const row = bookings.get(booking) ?? { added: 0, released: 0, lastChange: at }
    if (delta > 0) row.added += delta
    else row.released -= delta
    row.lastChange = at
    bookings.set(booking, row)
  }
  return Object.fromEntries(bookings)
}

// An alternate day. A releases two seats before B books four. Both bookings finish unchanged.
export const earlierCancellation: readonly Change[] = [
  changes[0],
  changes[1],
  { ...changes[3], at: changes[2].at, sequence: 3 },
  { ...changes[2], at: changes[3].at, sequence: 4 },
  changes[4],
]

if (import.meta.main) {
  const mode = process.argv[2] ?? "fixture"
  if (mode !== "fixture" && mode !== "flowcore") throw new Error("Choose fixture or flowcore.")
  const source = mode === "flowcore" ? await (await import("./pathways.ts")).readSandbox() : changes
  assert.deepEqual(source, changes)
  const screen = rebuild(source, lastSequence).byBooking
  assert.deepEqual(screen, rebuild(earlierCancellation, lastSequence).byBooking)
  console.log("Booking screen on both days:", screen)
  const support = supportView(source, lastSequence)
  assert.deepEqual(
    Object.fromEntries(
      Object.entries(support).map(([booking, row]) => [booking, row.added - row.released]),
    ),
    screen,
  )
  console.log("Support on the original day:", support)
  for (const [name, rows] of [["Original", source], ["Alternate", earlierCancellation]] as const) {
    const { peak, peakAt, minutes } = capacity(rows, lastSequence, 6)
    console.log(name + ": peak " + peak + " at " + peakAt + " UTC, " + minutes + " minutes at 6+ seats")
  }
  console.log("Revised rule, original day:", capacity(source, lastSequence, 5).minutes, "minutes at 5+ seats")
}
