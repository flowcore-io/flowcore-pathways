import assert from "node:assert/strict"
import { createHash } from "node:crypto"
import { cpSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import process from "node:process"
import { execFileSync } from "node:child_process"
import { test, type TestContext } from "node:test"
import { bookingFacts, exportBookings } from "./export.ts"
import { changes } from "./fixture.ts"
import { type Fact, publish, readArchive, witness } from "./portable/archive.ts"
import { receipt, restore } from "./restore.ts"

const events = bookingFacts(changes)
const initial = events.slice(0, 3)

function files(t: TestContext) {
  const dir = mkdtempSync(join(tmpdir(), "history-"))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const checkpoint = {
    file: join(dir, "first.ndjson"),
    receipt: witness(receipt, initial),
  }
  const target = { file: join(dir, "final.ndjson"), receipt }
  return { dir, checkpoint, target }
}

test("the pinned witness and a clean copy of the reader work without the application or SDK", (t) => {
  const { dir, target } = files(t)
  assert.deepEqual(witness(receipt, events), receipt)
  exportBookings(target.file, changes)
  for (
    const file of [
      "restore.ts",
      "producer.json",
      "portable/archive.ts",
      "report.ts",
      "capacity.ts",
    ]
  ) {
    cpSync(new URL(file, import.meta.url), join(dir, file))
  }
  const run = (...args: string[]) =>
    execFileSync(process.execPath, args, {
      cwd: dir,
      env: {},
      encoding: "utf8",
    })
  assert.match(
    run("portable/archive.ts", target.file, "producer.json"),
    /Verified 5 events/,
  )
  assert.deepEqual(JSON.parse(run("restore.ts", target.file)), {
    peak: 7,
    peakAt: "09:24",
    reserved: 4,
    cancelled: 3,
    byBooking: { A: 1, B: 3 },
    minutesAtSixOrMore: 14,
  })
})

test("resume from a closed prefix, handle overlap and never overwrite a different export", (t) => {
  const { checkpoint, target } = files(t)
  publish(checkpoint, initial)
  const earlier = readFileSync(checkpoint.file)
  assert.throws(() => publish(target, [events[4]], checkpoint), /Incomplete/)
  assert(!existsSync(target.file))
  publish(target, [events[4], events[2], events[3], events[4]], checkpoint)
  publish(target, events)
  assert.deepEqual(restore(target.file), changes)
  assert.deepEqual(readFileSync(checkpoint.file), earlier)
  assert.throws(
    () => publish({ ...target, file: checkpoint.file }, events),
    /digest/,
  )
  assert.deepEqual(readFileSync(checkpoint.file), earlier)
  assert.throws(() => publish(checkpoint, [], target), /ahead/)
})

test("fail closed on incomplete, conflicting, wrong or unsupported input", (t) => {
  const { target, checkpoint } = files(t)
  const changed = { ...events[0], data: { booking: "A", delta: 9 } }
  assert.throws(() => publish(target, events.slice(0, -1)), /Incomplete/)
  assert.throws(() => publish(target, [changed, ...events]), /Conflicting/)
  assert.throws(() => publish(target, [changed, ...events.slice(1)]), /digest/)
  assert.throws(
    () => publish(target, [...events, { ...changed, sequence: 6 }]),
    /Defer/,
  )
  assert.throws(
    () => witness(receipt, [events[0], { ...events[1], id: "a1" }]),
    /Reused/,
  )
  assert.throws(() => witness(receipt, [events[1]]), /Gap/)
  for (
    const data of [{ nested: {} }, { amount: 1.3 }, {
      anId: Number.MAX_SAFE_INTEGER + 1,
    }]
  ) {
    assert.throws(
      () => witness(receipt, [{ ...events[0], data } as unknown as Fact]),
      /Expected/,
    )
  }
  publish(checkpoint, initial)
  assert.throws(
    () =>
      publish(target, events, {
        ...checkpoint,
        receipt: { ...checkpoint.receipt, source: "elsewhere" },
      }),
    /Foreign/,
  )
  writeFileSync(checkpoint.file, "truncated")
  assert.throws(() => publish(target, events.slice(3), checkpoint), /digest/)
  assert(!existsSync(target.file))
})

test("reader validates the source, schema, encoding, boundary and every byte before returning facts", (t) => {
  const { target } = files(t)
  publish(target, events)
  for (
    const alteration of [{ schema: "v2" }, { source: "other" }, { through: 6 }]
  ) {
    assert.throws(
      () =>
        readArchive({
          file: target.file,
          receipt: { ...receipt, ...alteration },
        }),
      /Wrong|Incomplete/,
    )
  }
  const valid = readFileSync(target.file, "utf8")
  for (
    const bad of [
      valid.slice(0, -1),
      valid + "\n",
      valid.replace("09:14", "09:13"),
    ]
  ) {
    writeFileSync(target.file, bad)
    assert.throws(() => restore(target.file), /digest/)
  }
  const altered = valid.replace('"delta":2', '"delta":2.0')
  writeFileSync(target.file, altered)
  const sha256 = createHash("sha256").update(altered).digest("hex")
  assert.throws(
    () => readArchive({ file: target.file, receipt: { ...receipt, sha256 } }),
    /canonical/,
  )
})
