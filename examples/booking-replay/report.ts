export type Change = Readonly<{
  sequence: number
  id: string
  at: string
  booking: string
  delta: number
}>

// Retries may have new transport IDs. The producer's stable ID identifies one business change.
export function history(
  deliveries: readonly Change[],
  lastSequence: number,
): Change[] {
  const seen = new Map<string, Change>()
  for (const change of deliveries) {
    const { sequence, id, booking, delta, at } = change
    if (
      !id || !booking || !Number.isSafeInteger(sequence) ||
      !Number.isSafeInteger(delta) || delta === 0 ||
      !/^([01]\d|2[0-3]):[0-5]\d$/.test(at)
    ) throw new Error("Invalid seat change")

    const previous = seen.get(id)
    if (
      previous &&
      (sequence !== previous.sequence || booking !== previous.booking ||
        delta !== previous.delta || at !== previous.at)
    ) throw new Error("Conflicting delivery for " + id)
    seen.set(id, change)
  }

  const ordered = [...seen.values()].sort((a, b) => a.sequence - b.sequence)
  if (
    !ordered.length || ordered.length !== lastSequence ||
    ordered.some((c, i) => c.sequence !== i + 1 || (i > 0 && c.at < ordered[i - 1].at))
  ) {
    throw new Error(
      "Incomplete or inconsistent history. Check coverage and sequence before rebuilding.",
    )
  }
  // All destinations use the same business checks before publishing a result.
  const balances = new Map<string, number>()
  for (const { booking, delta } of ordered) {
    const seats = (balances.get(booking) ?? 0) + delta
    if (seats < 0) throw new Error("Negative reservation for " + booking)
    balances.set(booking, seats)
  }
  return ordered
}

// The old report treated every cancellation as a single seat.
export function reproduceBug(
  deliveries: readonly Change[],
  lastSequence: number,
) {
  const rows = history(deliveries, lastSequence)
  const cancelled = rows.filter((c) => c.delta < 0).length
  const added = rows.reduce((sum, c) => sum + Math.max(0, c.delta), 0)
  return { reserved: added - cancelled, cancelled }
}

// A fresh read model per call. No checkout handler, notification client or payment client.
export function rebuild(deliveries: readonly Change[], lastSequence: number) {
  const balances = new Map<string, number>()
  let reserved = 0, cancelled = 0, peak = 0, peakAt = ""
  for (const { booking, delta, at } of history(deliveries, lastSequence)) {
    balances.set(booking, (balances.get(booking) ?? 0) + delta)
    reserved += delta
    if (delta < 0) cancelled -= delta
    if (reserved > peak) {
      peak = reserved
      peakAt = at
    }
  }
  return {
    peak,
    peakAt,
    reserved,
    cancelled,
    byBooking: Object.fromEntries(balances),
  }
}
