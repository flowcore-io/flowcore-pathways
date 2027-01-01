import type { Change } from "./report.ts"

// One venue, one UTC day, zero opening seats. The producer supplies the end position separately.
export const lastSequence = 5
export const changes: readonly Change[] = [
  { sequence: 1, id: "a1", at: "09:14", booking: "A", delta: 2 },
  { sequence: 2, id: "a2", at: "09:21", booking: "A", delta: 1 },
  { sequence: 3, id: "b1", at: "09:24", booking: "B", delta: 4 },
  { sequence: 4, id: "a3", at: "09:38", booking: "A", delta: -2 },
  { sequence: 5, id: "b2", at: "09:45", booking: "B", delta: -1 },
]
