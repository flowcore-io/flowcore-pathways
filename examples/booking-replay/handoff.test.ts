import assert from "node:assert/strict"
import test from "node:test"
import { capacity } from "./capacity.ts"
import { changes, lastSequence } from "./fixture.ts"
import { earlierCancellation, supportView } from "./handoff.ts"
import { rebuild } from "./report.ts"

test("a new schema preserves every booking balance and explains how it changed", () => {
  const replay = [...changes, ...changes].reverse()
  const view = supportView(replay, lastSequence)
  assert.deepEqual(view, {
    A: { added: 3, released: 2, lastChange: "09:38" },
    B: { added: 4, released: 1, lastChange: "09:45" },
  })
  assert.equal(supportView(earlierCancellation, lastSequence).A.lastChange, "09:24")
  assert.throws(() => supportView(changes.slice(1), lastSequence), /Incomplete/)
})

test("a second service distinguishes two histories the booking screen cannot", () => {
  assert.deepEqual(rebuild(earlierCancellation, lastSequence).byBooking, rebuild(changes, lastSequence).byBooking)
  assert.deepEqual(capacity(changes, lastSequence, 6), { peak: 7, peakAt: "09:24", minutes: 14 })
  assert.deepEqual(capacity(earlierCancellation, lastSequence, 6), { peak: 5, peakAt: "09:38", minutes: 0 })
  // Change the rule without asking the original writer for another field.
  assert.equal(capacity(changes, lastSequence, 5).minutes, 21)
  assert.equal(capacity(earlierCancellation, lastSequence, 5).minutes, 7)
})

test("a fresh retry recovers after incomplete input and ignores duplicate deliveries", () => {
  for (const i of [0, 2, 4]) {
    assert.throws(() => capacity(changes.filter((_, j) => j !== i), lastSequence, 6), /Incomplete/)
  }
  assert.deepEqual(capacity([...changes, ...changes].reverse(), lastSequence, 6), capacity(changes, lastSequence, 6))
  assert.throws(() => capacity([...changes, { ...changes[1], delta: 3 }], lastSequence, 6), /Conflicting/)
  assert.throws(() => capacity([...changes.slice(0, 4), { ...changes[4], delta: -5 }], lastSequence, 6), /Negative/)
})

test("the last observation ends the window, even at a peak or a time tie", () => {
  const late = [...changes, { sequence: 6, id: "a4", booking: "A", at: "10:01", delta: 3 }]
  assert.deepEqual(capacity(late, 6, 6), { peak: 7, peakAt: "09:24", minutes: 14 })
  const tie = changes.map((c) => c.sequence === 4 ? { ...c, at: "09:24" } : c)
  assert.deepEqual(capacity(tie, 5, 6), { peak: 7, peakAt: "09:24", minutes: 0 })
  for (const threshold of [0, -1, 1.2, NaN]) assert.throws(() => capacity(changes, 5, threshold))
})
