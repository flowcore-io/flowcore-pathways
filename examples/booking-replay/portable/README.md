# Read an event history without the original service

This [MIT-licensed example](LICENSE) defines a small interchange format for **accepted business facts**. Use the
[standalone TypeScript reader and writer](archive.ts) with Node.js 22.18 or later. They need no dependencies, SDK,
credentials or network. You can implement the same checks in another language.

## Verify the booking example

From the parent directory, use a fresh private folder for the output.

```sh
out=$(mktemp -d)
node export.ts fixture "$out/events.ndjson"
node portable/archive.ts "$out/events.ndjson" producer.json
node restore.ts "$out/events.ndjson"
```

The reader verifies five facts. The booking report should show a peak of seven at 09:24 UTC and four seats left. The
planning report should show 14 minutes with at least six seats held.

For an offline copy take `portable/`, `restore.ts`, `report.ts`, `capacity.ts` and the NDJSON file. Obtain the
[producer receipt](../producer.json) independently and place it beside `restore.ts`. Repeat the last two commands in
that directory. No booking server or original database is needed. The [tests](../archive.test.ts) do this in an empty
directory.

## Format version 1

One file holds one stream, one event schema and a closed history starting at sequence 1. The first two lines of the
booking file look like this.

```jsonl
{"format":"event-history/1","source":"booking-replay-sandbox/original-day","schema":"bookings.0/seats-changed.0"}
{"sequence":1,"id":"a1","at":"09:14","data":{"booking":"A","delta":2}}
```

- Encode UTF-8 without a byte order mark, one compact JSON object per line. End every line, including the last, with a
  single LF. Follow the field order shown above. Use ECMAScript `JSON.stringify` string escaping.
- The header names the format, a stable source and the versioned business contract. Use an unambiguous source name
  across tenants, streams and time periods. Preserve the contract alongside the reader.
- Each event has a positive **sequence** contiguous across this stream, a nonempty unique business **id**, a nonempty
  time string **at** and a flat **data** object. The contract defines the clock and units. Here `at` means UTC hours and
  minutes on a single performance day. For a multi-day stream include the date and offset.
- Sort the keys inside `data` in ascending ASCII order. Names match `[A-Za-z][A-Za-z0-9_]*` in full. Values can be
  strings, booleans, null or integers in the JavaScript safe range. Use decimal integers without leading zeros and
  encode zero as `0`. Define a new schema for richer events. Never silently drop fields.
- A separate JSON receipt contains the same `format`, `source` and `schema`, the last **through** position (zero for an
  empty stream) and **sha256**, the lowercase hexadecimal SHA-256 of the entire file including header and final LF. The
  [five-event receipt](../producer.json) serves as a test vector.

Read the file once, compare the digest with a trusted receipt, then verify the header, encoding, unique IDs and every
sequence through the stated end before exposing any result. Validate the business rules separately. A receipt created
from the same download cannot establish that the download is complete. A checksum cannot authenticate whoever issued it.

## Restart an interrupted export

Use `witness(stream, acceptedFacts)` at the producer with the accepted facts in business order. Keep each receipt in a
separate trusted location. The export process receives the receipt and the retrieved events. A previous, verified file
can serve as a checkpoint. This example starts with three accepted changes and handles positions 5, 3 and 4 on restart.

```ts
import { bookingFacts } from "./export.ts"
import { changes } from "./fixture.ts"
import { publish, readArchive, witness } from "./portable/archive.ts"
import { receipt } from "./restore.ts"

const facts = bookingFacts(changes)
const first = { file: "first.ndjson", receipt: witness(receipt, facts.slice(0, 3)) }
const final = { file: "final.ndjson", receipt }
publish(first, facts.slice(0, 3))
publish(final, [facts[4], facts[2], facts[3]], first)
console.log(readArchive(final).length)
```

A retry may repeat the same fact. A disagreement, gap or missing tail fails the export. Hold newer events for the next
boundary. A cursor alone cannot rule out a late arrival behind it. Re-read the affected range and reconcile against
producer records. Preserve original transport IDs and metadata separately when required for that comparison.

The writer checks the complete new file in memory, flushes a private temporary file and uses a hard link to publish
without replacing an existing file. Use a private directory on a local filesystem supporting hard links. Retry the same
operation after a process crash. Only open the named output with its receipt. A crash may leave a `.tmp` file. Remove
abandoned temporary files after confirming that no export is active.

## Limits

This example rewrites the whole bounded history for each new checkpoint. It assumes a single ordered producer and small
inputs. For large streams, use immutable, independently verified segments, a durable index and a tested protocol for
switching writers. Keep schema migrations, attachments, encryption keys, permissions, consumer positions and service
configuration in your recovery plan. The example file holds application data in clear text. Apply your access,
encryption, retention and deletion policies to every copy. Test recovery before ending service access.
