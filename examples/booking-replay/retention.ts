import assert from "node:assert/strict"
import { readFileSync } from "node:fs"
import process from "node:process"
import { capacity } from "./capacity.ts"
import { bookingFacts } from "./export.ts"
import { witness } from "./portable/archive.ts"
import { type Change, history, rebuild } from "./report.ts"
import { receipt } from "./restore.ts"

// These are decoded business events. Kafka offsets are local to a partition.
// This one producer numbers the changes across both bookings and supplies an independent receipt.
export function recover(saved: readonly Change[], readable: readonly Change[]) {
  const rows = history([...saved, ...readable], receipt.through)
  assert.deepEqual(witness(receipt, bookingFacts(rows)), receipt, "History does not match the producer receipt")
  return rows
}

function values(file: string): Change[] {
  // One raw JSON value per line, as printed by a Kafka console consumer.
  const input = readFileSync(file, "utf8").trim()
  return input ? input.split(/\r?\n/).map((line) => JSON.parse(line)) : []
}

async function inputs() {
  const files = process.argv.slice(2)
  if (files.length === 2) return { saved: values(files[0]), readable: values(files[1]) }
  if (files.length) throw new Error("Usage: node retention.ts [saved.ndjson remaining.ndjson]")
  const { changes } = await import("./fixture.ts")
  // Simulate saving events 1–3 before the start of the readable range advances to 3.
  const saved = changes.slice(0, 3)
  const readable = changes.slice(2)
  assert.throws(() => recover([], readable), /Incomplete/)
  console.log("Changes 3 to 5 alone: incomplete history. No report.")
  return { saved, readable }
}

if (import.meta.main) {
  const { saved, readable } = await inputs()
  const rows = recover(saved, readable)
  const { peak, peakAt, reserved } = rebuild(rows, receipt.through)
  const { minutes } = capacity(rows, receipt.through, 6)
  console.log("Verified changes:", rows.length, "from", saved.length + readable.length, "deliveries.")
  console.log("Peak:", peak, "at", peakAt, "UTC,", reserved, "left,", minutes, "minutes at 6+ seats.")
}
