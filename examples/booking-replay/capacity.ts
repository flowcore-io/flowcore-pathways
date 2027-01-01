import { type Change, history } from "./report.ts"

function minute(clock: string) {
  const [hours, minutes] = clock.split(":").map(Number)
  return hours * 60 + minutes
}

// Independent planning service. One UTC day, from the first observation to the last.
// Never extrapolate the final balance beyond the observation window.
export function capacity(deliveries: readonly Change[], through: number, threshold: number) {
  if (!Number.isSafeInteger(threshold) || threshold < 1) throw new Error("Invalid seat threshold")
  const rows = history(deliveries, through)
  let seats = 0, minutes = 0, peak = 0, peakAt = ""
  let previous = minute(rows[0].at)
  for (const { at, delta } of rows) {
    const now = minute(at)
    if (seats >= threshold) minutes += now - previous
    previous = now
    seats += delta
    if (seats > peak) {
      peak = seats
      peakAt = at
    }
  }
  return { peak, peakAt, minutes }
}
