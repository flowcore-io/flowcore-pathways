import assert from "node:assert/strict"
import { changes, lastSequence } from "./fixture.ts"
import { rebuild, reproduceBug } from "./report.ts"

const old = reproduceBug(changes, lastSequence)
const first = rebuild(changes, lastSequence)
const second = rebuild([...changes, ...changes], lastSequence)
assert.deepEqual(second, first)

console.log(`Old report: ${old.reserved} reserved, ${old.cancelled} cancelled`)
console.log(`Peak: ${first.peak} seats at ${first.peakAt} UTC`)
console.log(
  `Corrected: ${first.reserved} reserved (A: ${first.byBooking.A}, B: ${first.byBooking.B}), ${first.cancelled} cancelled`,
)
console.log("Both rebuilds agree, including duplicate deliveries.")
