import assert from "node:assert/strict"
import test from "node:test"
import { estimate } from "./budget.ts"

const inputs = { daily: 100000, bytes: 1000, years: 3, hours: 24, gb: 100, monthly: 400 }

test("capacity and cost are distinct from the throughput needed to catch up", () => {
  assert.deepEqual(estimate(inputs), {
    events: 109500000,
    storageGB: 109.5,
    wholeDaysAtCapacity: 1000,
    withinCapacity: false,
    baseFeesUSD: null,
    requiredEventsPerSecond: 1269,
    catchUpHours: null,
    recovery: "unmeasured",
  })
  const enough = estimate({ ...inputs, gb: 1000, monthly: 1000, rate: 1269 })
  assert.equal(enough.baseFeesUSD, 36000)
  assert.equal(enough.recovery, "within target")
  assert.equal(estimate({ ...inputs, rate: 1268 }).recovery, "exceeds target")
})

test("allow measured stalls and refuse impossible inputs", () => {
  const stopped = estimate({ ...inputs, rate: 0 })
  assert.equal(stopped.recovery, "cannot catch up")
  assert.equal(stopped.catchUpHours, null)
  assert.equal(estimate({ ...inputs, rate: 1 }).recovery, "cannot catch up")
  for (const change of [{ daily: 0 }, { years: 1.1 }, { gb: -1 }, { bytes: NaN }, { rate: Infinity }, { hours: 0 }]) {
    assert.throws(() => estimate({ ...inputs, ...change }))
  }
})
