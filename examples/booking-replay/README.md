# Rebuild a booking report from past events in TypeScript

A venue has four seats reserved. A report says five. How many seats were reserved at the busiest moment, before people
cancelled? Keep checkout running and fix only the report.

## Run locally

Use Git and Node.js 22.18+ (tested on 22.22.3). If you already have the repository, open `examples/booking-replay` and
skip the first two lines. After cloning, you need no account, packages, keys, database or network.

```sh
git clone --depth 1 https://github.com/flowcore-io/flowcore-pathways.git
cd flowcore-pathways/examples/booking-replay
node demo.ts
node --test report.test.ts
```

The demo prints

```text
Old report: 5 reserved, 2 cancelled
Peak: 7 seats at 09:24 UTC
Corrected: 4 reserved (A: 1, B: 3), 3 cancelled
Both rebuilds agree, including duplicate deliveries.
```

## Why the old report was wrong

[Five synthetic changes](./fixture.ts) describe one venue starting empty on one UTC day. The timestamps record when the
seats changed. They say nothing about when the guests arrived.

| Sequence | Time  | Change       | Seats reserved |
| -------: | ----- | ------------ | -------------: |
|        1 | 09:14 | A reserves 2 |              2 |
|        2 | 09:21 | A adds 1     |              3 |
|        3 | 09:24 | B reserves 4 |          **7** |
|        4 | 09:38 | A cancels 2  |              5 |
|        5 | 09:45 | B cancels 1  |              4 |

The old code subtracted one seat per cancellation. [The fix](./report.ts) applies the signed seat change and keeps the
first maximum. Each pass builds a fresh read model. The second pass receives every change twice. Neither pass calls
checkout, sends a confirmation or takes a payment.

The producer assigns a stable change ID and a sequence across both bookings. We collapse identical retries, sort by
sequence and reject conflicting IDs, gaps, invalid times and negative booking balances. A separate end position (5)
detects a missing tail. The sequence breaks ties within a minute. For a real month, verify the opening balances, event
coverage, business clock and closing position. A current balance alone cannot recover a past peak.

## Hand the next question to another team

The first team built a booking screen. At closing time A holds one seat and B holds three. Now the planning team asks
**how many minutes were six or more seats reserved?** Try answering from those final balances before you run this.

```sh
node handoff.ts
node --test handoff.test.ts
```

[The handoff](./handoff.ts) moves A's cancellation ahead of B's reservation on a second, hypothetical day.

| Day       | Closing seats | First peak | Minutes at 6+ | Minutes at 5+ |
| --------- | ------------- | ---------- | ------------: | ------------: |
| Original  | A 1, B 3      | 7 at 09:24 |            14 |            21 |
| Alternate | A 1, B 3      | 5 at 09:38 |             0 |             7 |

The [support view](./handoff.ts) also shows additions, releases and the last change for each booking. On the original
day, A added 3 and released 2, while B added 4 and released 1. Check that subtracting releases still gives the same
balances as the old screen.

[The planning service](./capacity.ts) reads events directly. It measures the balance between consecutive changes,
starting at 09:14 and stopping at 09:45 UTC. On the original day seven seats were held from 09:24 until 09:38. Changing
the threshold to five includes another seven minutes. No events tell us how many guests actually attended.

In an event-sourced application, the writer validates commands and records accepted changes in **Usable Flowcore**. The
booking screen can keep using PostgreSQL while a new owner builds a replacement schema. A separate service can start at
the first retained event without access to the screen or its database. This separation of writes and read models is
CQRS. In the local exercises the fixture stands in for the event stream.

## Replay beyond a Kafka retention window

What if the first readable change is 3? Run the [local simulation](./retention.ts) without a broker or installed
packages.

```sh
node retention.ts
node --test retention.test.ts
```

Changes 3 through 5 alone cannot establish the peak. A copy of 1 through 3 saved earlier closes the gap. The reader
counts the overlapping change once and checks all five against the [producer receipt](./producer.json). Expect a peak of
7 at 09:24 UTC, 4 left and 14 minutes at six or more seats. If no earlier copy exists, the reader withholds the report.
The numbers are application sequences across bookings.
[Check Kafka retention and partition offsets separately](https://docs.flowcore.io/guides/flowcore-pathways/kafka-retention/).

To replay the same fixture from saved Kafka values, run `node retention.ts saved.ndjson remaining.ndjson`. Each file
contains one raw JSON value per line matching [fixture.ts](./fixture.ts). Keep the producer's sequence and business ID.
The command checks the combined history against the receipt for this day. The portable export below has a different
format with a header.

## Export a copy and rebuild offline

Use a new private directory. From this example directory run

```sh
out=$(mktemp -d)
node export.ts fixture "$out/events.ndjson"
node restore.ts "$out/events.ndjson"
node --test archive.test.ts budget.test.ts
```

The report and planning service now read the file. Expect 7 at 09:24, 4 reserved, 3 cancelled and 14 minutes at six or
more seats. The [portable format and restart example](./portable/README.md) show how to verify the independent producer
receipt, copy the reader to an empty directory and recover from an interrupted export. The archive holds the accepted
business changes. It omits transport metadata and platform configuration.

Estimate how many events per second a replacement reader must process to catch up within 24 hours. This example assumes
100,000 changes per day for three 365-day years and 1,000 bytes per change.

```sh
node budget.ts --daily 100000 --bytes 1000 --years 3 --hours 24 --gb 100 --monthly 400
```

The assumed history needs 109.5 GB, so this 100 GB scenario has no valid full-period price. The target is at least 1,269
events per second while bookings continue. Add `--rate` with a measured end-to-end rate to estimate catch-up time. See
[retention, cost and recovery assumptions](https://docs.flowcore.io/guides/flowcore-pathways/event-recovery/).

## Try the Pathways and PostgreSQL integration

The optional steps use the Pathways source from this checkout and Zod 4.6.7. Build the SDK once with Deno 2 (tested on
2.9.10) and npm. From this example directory run

```sh
(cd ../.. && deno task build:npm)
npm ci --ignore-scripts
npm run check
npm test
```

This installs a copy of the generated `../../npm` package. The source version can still match the last release. The
registry's `@flowcore/pathways@3.2.2` requires Zod 3 and cannot substitute for this build. Repeat the build and install
after changing SDK code. The first demo above works without either tool.

[The SDK test](./pathways.test.ts) uses the real writer and data pump with simulated HTTP responses. It checks a
reordered retry, a missing tail, recovery on a fresh read and GET-only traffic during replay. The SDK's cache timer can
keep Node open for about a minute after the checks finish. The test does not verify remote access, retention or
delivery.

### Rebuild the application database

For a SQL-only rehearsal,
[rebuild a PostgreSQL read model after a schema change](https://docs.flowcore.io/guides/flowcore-pathways/postgresql-read-model/).
It uses the same five changes and requires no SDK.

Use a disposable database (tested on PostgreSQL 16.9) and a role allowed to create temporary tables. Supply its
connection URL through `BOOKING_DATABASE_URL` in the process environment. You can use a local database with an existing
local login.

```sh
node postgres.ts
node postgres.ts archive "$out/events.ndjson"
BOOKING_TEST_POSTGRES=1 npm test
```

[The SQL example](./postgres.ts) stages the verified changes and builds two schemas side by side. The first stores the
current seats per booking. The replacement stores additions, releases and the last change time. It checks that additions
minus releases still match the first screen. SQL independently checks the duration at both thresholds and rebuilds the
report twice. All tables are temporary and disappear at the end of the transaction. The second command uses the file
from the offline exercise. The last command also tests a simulated HTTP stream. This is a bounded rehearsal.

### Usable Flowcore with a separate consumer

This path needs network access and a provisioned account. Check
[pricing and usage](https://www.usable.dev/flowcore#pricing) before you start. Ingestion, storage, reads and your
database may cost money. Use a disposable **private** sandbox with no other consumers, automation or customer data.

1. In your sandbox tenant create an empty data core named `booking-replay-sandbox`, flow type `bookings.0` and event
   type `seats-changed.0`. Automatic provisioning is off.
2. Set `BOOKING_SANDBOX_TENANT` to the tenant name. Supply `BOOKING_SANDBOX_KEY` through your secret manager with
   ingestion access scoped to the sandbox. Check whether the writer also needs read access to data core metadata.
   Confirm your tenant's ingestion route with the operator. This example uses the shared webhook. If you need a
   different route, stop before submitting. Keep credentials outside the repository.
3. Only with permission to write, run the following **once**. It submits five synthetic events. If the result is
   uncertain, inspect the stream before retrying.

```sh
node sandbox.ts seed --write-synthetic-events
```

4. Replace the key with one limited to reading sandbox metadata and events. Read twice with fresh cursors. The second
   command reads the original day independently of PostgreSQL. The alternate day is local. The last command needs the
   disposable database URL.

```sh
node sandbox.ts read
node handoff.ts flowcore
out=$(mktemp -d)
node export.ts flowcore "$out/from-sandbox.ndjson"
node restore.ts "$out/from-sandbox.ndjson"
node postgres.ts flowcore
```

[The reader](./pathways.ts) subscribes to one event type with writing disabled. The initial cursor precedes the first
retained bucket. Each run stops the pump after five distinct business IDs or reports an error if the input stays
incomplete. An acknowledgement alone does not establish a successful read. If a read fails, check the route and
permissions before any retry. Verify the same five changes and totals above. The bounded reader assumes exactly this
closed dataset. It cannot certify that a live stream has no later changes.

The export uses a fresh private directory. It checks the five retrieved changes against the original
[receipt](./producer.json). Once the file is verified, the restore command runs without sandbox access. When adapting
the example, replace the receipt with one supplied independently by your producer.

5. Revoke the temporary keys, unset the three environment variables and retire the disposable resources under your
   retention policy. Stopping a local pump leaves the stored events in place.

### What changes when the next report arrives?

If one team already keeps a complete change log in PostgreSQL, a window query may be enough. If the only question is how
many seats were billed, store that count on the invoice. Seat changes alone do not establish which version was invoiced.
Consider Flowcore when several independently deployed consumers need to start at different points, rebuild on their own
schedules or avoid scanning the booking database. Budget for publishing, monitoring lag, handling retries, access
control and the service itself. If PostgreSQL owns the write, plan reliable delivery such as a transactional outbox.

Before switching any live report, build beside it, reconcile at a fixed position, catch up newer changes and keep the
old view for rollback. Keep external actions on the live path. To move away, export retained IDs, order, timestamps and
payloads, check for gaps and replay them into your own database. The temporary SQL example tests the calculation, not a
production migration or cost advantage.

[Walkthrough](https://docs.flowcore.io/guides/flowcore-pathways/booking-replay/) ·
[Pathways guide](https://docs.flowcore.io/guides/flowcore-pathways/)
