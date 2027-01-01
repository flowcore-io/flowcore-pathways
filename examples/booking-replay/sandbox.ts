import process from "node:process"
import assert from "node:assert/strict"
import { changes, lastSequence } from "./fixture.ts"
import { readSandbox, seedSandbox } from "./pathways.ts"
import { rebuild } from "./report.ts"

const command = process.argv.slice(2).join(" ")
if (command === "seed --write-synthetic-events") {
  await seedSandbox(changes)
  console.log(
    "Submitted five synthetic changes. Switch to read access and run node sandbox.ts read.",
  )
} else if (command === "read") {
  const first = await readSandbox()
  const second = await readSandbox()
  assert.deepEqual(first, changes)
  assert.deepEqual(second, first)
  console.log(rebuild(second, lastSequence))
} else {
  throw new Error(
    "Choose read or seed --write-synthetic-events. See README.md for sandbox setup.",
  )
}
