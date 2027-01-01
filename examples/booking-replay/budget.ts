import assert from "node:assert/strict"
import process from "node:process"
import { parseArgs } from "node:util"

// Capacity planning only. Use the service's actual metered size and a measured end-to-end reader rate.
export function estimate(input: {
  daily: number
  bytes: number
  years: number
  hours: number
  gb: number
  monthly: number
  rate?: number
}) {
  const { daily, bytes, years, hours, gb, monthly, rate } = input
  for (const count of [daily, bytes, years]) {
    assert(Number.isSafeInteger(count) && count > 0, "Use positive whole counts")
  }
  for (const size of [hours, gb]) assert(Number.isFinite(size) && size > 0, "Use a positive time and capacity")
  assert(Number.isFinite(monthly) && monthly >= 0, "Supply a monthly price in USD")
  if (rate !== undefined) assert(Number.isFinite(rate) && rate >= 0, "Use a non-negative measured rate")
  const events = daily * 365 * years
  const bytesNeeded = events * bytes
  assert(Number.isSafeInteger(bytesNeeded), "Use a smaller scenario")
  const arrivals = daily / 86400
  const required = Math.ceil(events / (3600 * hours) + arrivals)
  const withinCapacity = bytesNeeded <= gb * 1e9
  const catchUp = rate === undefined ? null : rate <= arrivals ? null : events / (rate - arrivals) / 3600
  return {
    events,
    storageGB: bytesNeeded / 1e9,
    wholeDaysAtCapacity: Math.floor(gb * 1e9 / (daily * bytes)),
    withinCapacity,
    baseFeesUSD: withinCapacity ? monthly * years * 12 : null,
    requiredEventsPerSecond: required,
    catchUpHours: catchUp,
    recovery: rate === undefined
      ? "unmeasured"
      : catchUp === null
      ? "cannot catch up"
      : catchUp <= hours
      ? "within target"
      : "exceeds target",
  }
}

if (import.meta.main) {
  const { values } = parseArgs({
    args: process.argv.slice(2),
    options: {
      daily: { type: "string" },
      bytes: { type: "string" },
      years: { type: "string" },
      hours: { type: "string" },
      gb: { type: "string" },
      monthly: { type: "string" },
      rate: { type: "string" },
    },
  })
  const number = (key: keyof typeof values) => {
    const value = values[key]
    assert(value?.trim(), "Supply --" + key)
    return Number(value)
  }
  console.log(JSON.stringify(
    estimate({
      daily: number("daily"),
      bytes: number("bytes"),
      years: number("years"),
      hours: number("hours"),
      gb: number("gb"),
      monthly: number("monthly"),
      rate: values.rate === undefined ? undefined : number("rate"),
    }),
    null,
    2,
  ))
}
