// SPDX-License-Identifier: MIT
// Dependency-free reference implementation for one bounded, single-writer stream.
import assert from "node:assert/strict"
import { Buffer } from "node:buffer"
import { createHash, randomUUID } from "node:crypto"
import { linkSync, readFileSync, unlinkSync, writeFileSync } from "node:fs"
import process from "node:process"

export const format = "event-history/1" as const
export type Stream = Readonly<{ source: string; schema: string }>
export type Fact = Readonly<{
  sequence: number
  id: string
  at: string
  data: Readonly<Record<string, string | number | boolean | null>>
}>
export type Receipt =
  & Stream
  & Readonly<{ format: typeof format; through: number; sha256: string }>
export type Archive = { file: string; receipt: Receipt }

function header({ source, schema }: Stream) {
  assert(
    typeof source === "string" && source.trim() && typeof schema === "string" &&
      schema.trim(),
    "Invalid stream",
  )
  return JSON.stringify({ format, source, schema })
}

// Keep version 1 deliberately small. Reject fields we cannot preserve.
function line(event: Fact) {
  const { sequence, id, at, data } = event
  assert.deepEqual(
    Object.keys(event).sort(),
    ["at", "data", "id", "sequence"],
    "Unexpected fields",
  )
  assert(Number.isSafeInteger(sequence) && sequence > 0, "Invalid position")
  assert(
    typeof id === "string" && id.trim() && typeof at === "string" && at.trim(),
    "Invalid ID or time",
  )
  assert(
    data && Object.getPrototypeOf(data) === Object.prototype,
    "Expected flat JSON data",
  )
  const fields = Object.keys(data).sort().map((name) => {
    const value = data[name]
    assert(/^[A-Za-z][A-Za-z0-9_]*$/.test(name), "Unsupported field name")
    assert(
      value === null || typeof value === "string" ||
        typeof value === "boolean" || Number.isSafeInteger(value),
      "Expected strings, safe integers, booleans or null",
    )
    return [name, value]
  })
  return JSON.stringify({ sequence, id, at, data: Object.fromEntries(fields) })
}

function encode(stream: Stream, ordered: readonly Fact[]) {
  const ids = new Set<string>()
  const lines = [header(stream)]
  for (const event of ordered) {
    assert.equal(event.sequence, lines.length, "Gap or out-of-order event")
    assert(!ids.has(event.id), "Reused business ID")
    ids.add(event.id)
    lines.push(line(event))
  }
  return Buffer.from(lines.join("\n") + "\n", "utf8")
}

// Call on the producer's accepted facts. The reader must get this independently.
export function witness(stream: Stream, ordered: readonly Fact[]): Receipt {
  const sha256 = createHash("sha256").update(encode(stream, ordered)).digest(
    "hex",
  )
  return {
    format,
    source: stream.source,
    schema: stream.schema,
    through: ordered.length,
    sha256,
  }
}

function check(bytes: Buffer, receipt: Receipt) {
  assert.equal(receipt.format, format, "Unsupported archive format")
  assert(
    Number.isSafeInteger(receipt.through) && receipt.through >= 0,
    "Invalid boundary",
  )
  assert.equal(
    createHash("sha256").update(bytes).digest("hex"),
    receipt.sha256,
    "Archive digest mismatch",
  )
  const lines = bytes.toString("utf8").split("\n")
  assert.equal(lines.pop(), "", "Incomplete line")
  assert.equal(lines.shift(), header(receipt), "Wrong source or schema")
  assert.equal(lines.length, receipt.through, "Incomplete archive")
  const events: Fact[] = lines.map((s) => JSON.parse(s))
  assert(bytes.equals(encode(receipt, events)), "Non-canonical records")
  return events
}

export function readArchive({ file, receipt }: Archive) {
  return check(readFileSync(file), receipt)
}

// A previous closed file is the checkpoint. Keep later positions for the next export.
// A hard link publishes the entire verified file at once without replacing an older file.
export function publish(
  target: Archive,
  deliveries: readonly Fact[],
  previous?: Archive,
) {
  const { file, receipt } = target
  const seen = new Map<number, Fact>()
  if (previous) {
    assert.equal(
      header(previous.receipt),
      header(receipt),
      "Foreign checkpoint",
    )
    assert(
      previous.receipt.through <= receipt.through,
      "Checkpoint ahead of target",
    )
    for (const event of readArchive(previous)) seen.set(event.sequence, event)
  }
  for (const event of deliveries) {
    assert(
      event.sequence <= receipt.through,
      "Defer events beyond the boundary",
    )
    const existing = seen.get(event.sequence)
    if (existing) {
      assert(line(existing) === line(event), "Conflicting delivery")
    } else seen.set(event.sequence, event)
  }
  assert.equal(seen.size, receipt.through, "Incomplete history")
  const bytes = encode(
    receipt,
    [...seen.values()].sort((a, b) => a.sequence - b.sequence),
  )
  check(bytes, receipt)
  const temp = file + "." + randomUUID() + ".tmp"
  writeFileSync(temp, bytes, { flag: "wx", mode: 0o600, flush: true })
  try {
    try {
      linkSync(temp, file)
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error
      readArchive(target) // A retry may only reuse an already valid file.
    }
  } finally {
    unlinkSync(temp)
  }
}

if (import.meta.main) {
  const [file, expected] = process.argv.slice(2)
  assert(file && expected, "Use archive.ts events.ndjson producer.json")
  const receipt: Receipt = JSON.parse(readFileSync(expected, "utf8"))
  console.log("Verified", readArchive({ file, receipt }).length, "events")
}
