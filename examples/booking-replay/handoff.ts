import assert from "node:assert/strict"
import process from "node:process"
import { capacity } from "./capacity.ts"
import { changes, lastSequence } from "./fixture.ts"
import { type Change, rebuild } from "./report.ts"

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
  for (const [name, rows] of [["Original", source], ["Alternate", earlierCancellation]] as const) {
    const { peak, peakAt, minutes } = capacity(rows, lastSequence, 6)
    console.log(name + ": peak " + peak + " at " + peakAt + " UTC, " + minutes + " minutes at 6+ seats")
  }
  console.log("Revised rule, original day:", capacity(source, lastSequence, 5).minutes, "minutes at 5+ seats")
}
