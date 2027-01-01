import assert from "node:assert/strict"
import process from "node:process"
import { type Fact, publish } from "./portable/archive.ts"
import type { Change } from "./report.ts"
import { receipt } from "./restore.ts"

export function bookingFacts(rows: readonly Change[]): Fact[] {
  return rows.map(({ sequence, id, at, ...data }) => ({
    sequence,
    id,
    at,
    data,
  }))
}

export function exportBookings(file: string, rows: readonly Change[]) {
  publish({ file, receipt }, bookingFacts(rows))
}

if (import.meta.main) {
  const [mode, file] = process.argv.slice(2)
  assert(
    (mode === "fixture" || mode === "flowcore") && file,
    "Use export.ts fixture|flowcore events.ndjson",
  )
  const rows = mode === "flowcore"
    ? await (await import("./pathways.ts")).readSandbox()
    : (await import("./fixture.ts")).changes
  exportBookings(file, rows)
  console.log("Verified booking export through change", receipt.through)
}
