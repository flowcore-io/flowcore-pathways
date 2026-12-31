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

## Compare two sources for the same SQL report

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
duplicate delivery, two fresh reads, missing history and GET-only traffic during replay. The SDK's cache timer can keep
Node open for about a minute after the checks finish. The test does not verify remote access, retention or delivery.

### PostgreSQL alone

Use a disposable database (tested on PostgreSQL 16.9) and a role allowed to create temporary tables. Supply its
connection URL through `BOOKING_DATABASE_URL` in the process environment. You can use a local database with an existing
local login.

```sh
node postgres.ts
BOOKING_TEST_POSTGRES=1 npm test
```

[The SQL example](./postgres.ts) loads the same validated changes into a temporary history table. A running sum over the
producer sequence gives the peak. Two separate result tables must each match the TypeScript report. All three tables
disappear at commit or rollback. The second command also runs that SQL after reading from the simulated platform.

In an application, retain the changes in an append-only table in the booking transaction. Give each change a unique ID.
If that history exists and one team owns it, a SQL query may be all you need. For billing disputes, store the billed
seat count on the invoice or link it to the exact retained booking version used for billing. Seat changes alone cannot
tell you which version was invoiced.

### Usable Flowcore with a separate consumer

This path needs network access and a provisioned account. Check
[pricing and usage](https://www.usable.dev/flowcore#pricing) before you start. Ingestion, storage, reads and your
database may cost money. Use a disposable **private** sandbox with no other consumers, automation or customer data.

1. In your sandbox tenant create an empty data core named `booking-replay-sandbox`, flow type `bookings.0` and event
   type `seats-changed.0`. Automatic provisioning is off.
2. Set `BOOKING_SANDBOX_TENANT` to the tenant name. Supply `BOOKING_SANDBOX_KEY` through your secret manager with
   ingestion access scoped to the sandbox. Keep credentials outside the repository.
3. Only with permission to write, run the following **once**. It submits five synthetic events. If the result is
   uncertain, inspect the stream before retrying.

```sh
node sandbox.ts seed --write-synthetic-events
```

4. Replace the key with one limited to reading sandbox metadata and events. Read twice with fresh cursors. To also check
   PostgreSQL, keep the disposable database URL set and run the second command.

```sh
node sandbox.ts read
node postgres.ts flowcore
```

[The reader](./pathways.ts) subscribes to one event type with writing disabled. The initial cursor precedes the first
retained bucket. Each run stops the pump after five distinct business IDs or reports an error if the input stays
incomplete. Check for the same five changes and totals above. The bounded reader assumes exactly this closed dataset. It
cannot certify that a live stream has no later changes.

5. Revoke the temporary keys, unset the three environment variables and retire the disposable resources under your
   retention policy. Stopping a local pump leaves the stored events in place.

### What changes when the next report arrives?

Both options let you change the query without touching checkout **if the facts were retained**. PostgreSQL alone avoids
another service. Consider Flowcore when several independently deployed consumers need to start at different points,
rebuild on their own schedules or avoid scanning the booking database. Budget for publishing, monitoring lag, handling
retries, access control and the service itself. If PostgreSQL owns the write, plan reliable delivery such as a
transactional outbox.

Before switching any live report, build beside it, reconcile at a fixed position, catch up newer changes and keep the
old view for rollback. Keep external actions on the live path. To move away, export retained IDs, order, timestamps and
payloads, check for gaps and replay them into your own database. The temporary SQL example tests the calculation, not a
production migration or cost advantage.

[Walkthrough](https://docs.flowcore.io/guides/flowcore-pathways/booking-replay/) ·
[Pathways guide](https://docs.flowcore.io/guides/flowcore-pathways/)
