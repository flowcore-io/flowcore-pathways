import assert from "node:assert/strict"
import { execFileSync, spawnSync } from "node:child_process"
import { mkdtempSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import process from "node:process"
import { test } from "node:test"
import { fileURLToPath } from "node:url"
import { changes } from "./fixture.ts"
import { earlierCancellation } from "./handoff.ts"
import { recover } from "./retention.ts"

test("the command reads actual saved and retained values or fails without publishing a result", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "retention-"))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const saved = join(dir, "saved.ndjson")
  const tail = join(dir, "tail.ndjson")
  const program = fileURLToPath(new URL("retention.ts", import.meta.url))
  const lines = changes.map((row) => JSON.stringify(row) + "\n")
  writeFileSync(saved, lines.slice(0, 3).join(""))
  writeFileSync(tail, lines.slice(2).join(""))
  const result = execFileSync(process.execPath, [program, saved, tail], { encoding: "utf8" })
  assert.match(result, /Peak: 7 at 09:24 UTC, 4 left, 14 minutes/)
  writeFileSync(saved, lines[0])
  for (const args of [[saved, tail], [saved]]) {
    const run = spawnSync(process.execPath, [program, ...args], { encoding: "utf8" })
    assert.equal(run.status, 1)
    assert.equal(run.stdout, "")
    assert.match(run.stderr, /Incomplete|Usage/)
  }
})

test("replay the same bookings across every archive boundary, including overlap and retries", () => {
  for (let cut = 0; cut <= changes.length; cut++) {
    const saved = changes.slice(0, cut)
    const readable = changes.slice(cut)
    const recovered = recover(saved, readable)
    assert.deepEqual(recovered, changes)
    assert.deepEqual(recover(saved, [...readable, ...changes.slice(Math.max(cut - 1, 0))].reverse()), recovered)
  }
})

test("refuse an expired prefix, a gap or an unobserved tail even when delivery stopped cleanly", () => {
  assert.throws(() => recover([], changes.slice(2)), /Incomplete/)
  assert.throws(() => recover(changes.slice(0, 2), changes.slice(3)), /Incomplete/)
  assert.throws(() => recover(changes.slice(0, 3), [changes[3]]), /Incomplete/)
})

test("reject conflicting overlaps and complete histories from the wrong day", () => {
  const overlap = { ...changes[2], delta: 2 }
  assert.throws(() => recover(changes.slice(0, 3), [overlap, ...changes.slice(3)]), /Conflicting/)
  // The alternate history has the same IDs, count and final balances.
  assert.throws(() => recover(earlierCancellation.slice(0, 3), earlierCancellation.slice(3)), /producer receipt/)
})
