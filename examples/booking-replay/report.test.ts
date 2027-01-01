import assert from "node:assert/strict"
import test from "node:test"
import { changes, lastSequence } from "./fixture.ts"
import { rebuild, reproduceBug } from "./report.ts"

const expected = {
  peak: 7,
  peakAt: "09:24",
  reserved: 4,
  cancelled: 3,
  byBooking: { A: 1, B: 3 },
}

test("a partial cancellation can release more than one seat", () => {
  assert.deepEqual(reproduceBug(changes, lastSequence), {
    reserved: 5,
    cancelled: 2,
  })
  assert.deepEqual(rebuild(changes, lastSequence), expected)
})

test("two fresh destinations, retries and reordered delivery give the same result", () => {
  const original = structuredClone(changes)
  const first = rebuild(changes, lastSequence)
  const second = rebuild(
    [...changes, ...changes, changes[3]].reverse(),
    lastSequence,
  )
  assert.deepEqual(first, expected)
  assert.deepEqual(second, expected)
  assert.notEqual(first.byBooking, second.byBooking)
  assert.deepEqual(changes, original)
})

test("a later reservation can make a new peak, and the first equal peak wins", () => {
  const later = [...changes, {
    sequence: 6,
    id: "c1",
    at: "10:00",
    booking: "C",
    delta: 3,
  }]
  assert.equal(rebuild(later, 6).peakAt, "09:24")
  assert.deepEqual(
    rebuild([...later, { ...later[5], sequence: 7, id: "c2", delta: 1 }], 7),
    {
      ...expected,
      reserved: 8,
      peak: 8,
      peakAt: "10:00",
      byBooking: { A: 1, B: 3, C: 4 },
    },
  )
})

test("a missing first, middle or last change must not produce a plausible report", () => {
  for (const missing of [1, 3, 5]) {
    assert.throws(
      () => rebuild(changes.filter((c) => c.sequence !== missing), lastSequence),
      /incomplete/i,
    )
  }
  assert.throws(() => rebuild([], lastSequence), /incomplete/i)
})

test("reject conflicting retries, ambiguous sequences and invalid changes", () => {
  assert.throws(
    () => rebuild([...changes, { ...changes[0], delta: 5 }], lastSequence),
    /conflict/i,
  )
  for (
    const bad of [{ sequence: 2 }, { at: "09:41" }, { at: "25:00" }, {
      delta: 1.5,
    }, { delta: 0 }]
  ) {
    assert.throws(() => rebuild([{ ...changes[0], ...bad }, ...changes.slice(1)], lastSequence))
  }
  assert.throws(
    () => rebuild([...changes.slice(0, 3), { ...changes[3], delta: -4 }], 4),
    /negative/i,
  )
})
