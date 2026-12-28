<a href="https://github.com/AntelopeJS/antelopejs"><img data-illustration src="./.github/readme/strip.svg" width="100%" alt="PROVIDER · CLICKHOUSE: part of AntelopeJS, hexagonal architecture beyond your own code. A glowing button reads Star AntelopeJS."></a>

<div align="center">

# `@antelopejs/clickhouse`

<a href="https://www.npmjs.com/package/@antelopejs/clickhouse"><img data-illustration alt="npm" src="https://img.shields.io/npm/v/@antelopejs/clickhouse?style=for-the-badge&labelColor=000000&color=000000"></a> <a href="./LICENSE"><img data-illustration alt="License" src="https://img.shields.io/npm/l/@antelopejs/clickhouse?style=for-the-badge&labelColor=000000&color=000000"></a> <a href="https://discord.gg/g4pFt6eXqu"><img data-illustration alt="Discord" src="https://img.shields.io/badge/Discord-18181B?logo=discord&style=for-the-badge&color=000000"></a> <a href="https://interfaces.antelopejs.com/docs/event-store"><img data-illustration alt="Documentation" src="https://img.shields.io/badge/Docs-18181B?style=for-the-badge&color=000000"></a> <a href="https://github.com/AntelopeJS/antelopejs"><img data-illustration alt="Star AntelopeJS" src="https://img.shields.io/github/stars/AntelopeJS/antelopejs?label=Star%20AntelopeJS&style=for-the-badge&labelColor=000000&color=000000&logo=github"></a>

**The ClickHouse provider of the AntelopeJS event store. It moves the logs and events of a project out of the main database, into compressed tables made for time ranges and aggregates.**

[Documentation](https://interfaces.antelopejs.com/docs/event-store) · [Turn it on](#turn-it-on) · [All interfaces and providers](https://github.com/AntelopeJS/antelopejs#ecosystem)

</div>

Modules write their logs through [`interface-event-store`](https://github.com/AntelopeJS/interface-event-store) and never name a database. Load this module when a project has many events: audit trails, request logs, tracking. The modules stay as they are.

## Turn it on

Load the module, and make it the default event store with one `exportPriority` line:

```typescript [antelope.config.ts]
import { defineConfig } from "@antelopejs/interface-core/config";

export default defineConfig({
  name: "my-project",
  modules: {
    clickhouse: {
      source: {
        type: "package",
        package: "@antelopejs/clickhouse",
        version: ">=0.1.0 <0.2.0",
      },
      config: {
        url: "http://localhost:8123",
        username: "default",
        database: "antelopejs",
      },
      exportPriority: { "@antelopejs/interface-event-store": 1 },
    },
  },
  envOverrides: {
    CLICKHOUSE_PASSWORD: "modules.clickhouse.config.password",
  },
});
```

**A module cannot give itself a priority, so the project writes that line.** Without it, every provider has priority 0 and the first module name in alphabetical order wins.

The events already stored stay in the old provider. [Copy them](https://interfaces.antelopejs.com/docs/event-store/events#copy-events-to-another-provider) with `CopyEventStreams`, before the change and once more after it.

### Keep one module on another provider

Pin that module with `importOverrides`, and pin every other module that stores events to `clickhouse`. Here `dms-api` stays on the module loaded as `event-store-database`, and `dms`, which it uses, stores its events in ClickHouse:

```typescript fragment [antelope.config.ts]
{
  modules: {
    "dms-api": {
      importOverrides: [
        {
          interface: "@antelopejs/interface-event-store",
          source: "event-store-database",
        },
      ],
    },
    dms: {
      importOverrides: [
        {
          interface: "@antelopejs/interface-event-store",
          source: "clickhouse",
        },
      ],
    },
  },
}
```

A pin also applies to the modules that the pinned module uses through their interfaces. With the pin on `dms-api` alone, `dms` follows it to `event-store-database`. When another module uses `dms` too, the project stops at start with `Inconsistent interface bindings` instead. Run `ajs --verbose project dev` to see which modules it names.

## Configuration

| Key        | Default                 | Description                                                 |
| ---------- | ----------------------- | ----------------------------------------------------------- |
| `url`      | `http://localhost:8123` | HTTP or HTTPS address of ClickHouse.                        |
| `username` | `default`               | The user.                                                   |
| `password` | empty                   | The password of the user.                                   |
| `database` | `antelopejs`            | Holds the tables. The module creates it when it is missing. |

The [`@clickhouse/client`](https://clickhouse.com/docs/integrations/javascript) driver reads its own options from the query string of `url`. A read that takes longer than 30 seconds needs `?request_timeout=120000`, for example.

A user other than `default` needs these grants. Leave `CREATE DATABASE` out when the database exists:

```sql
GRANT CREATE DATABASE, CREATE TABLE, SELECT, INSERT, ALTER UPDATE, ALTER DELETE,
  ALTER ADD COLUMN, ALTER MODIFY COMMENT, ALTER TTL ON antelopejs.* TO my_user;
GRANT SELECT ON system.mutations TO my_user;
GRANT SELECT ON system.processes TO my_user; -- for streams with a rollup
```

## What it stores

Each stream is one table, named like the stream, that you can query with SQL. This is the table of a `page_views` stream kept for 90 days:

```sql
CREATE TABLE page_views (
  _tenantId String,
  viewedAt DateTime64(3, 'UTC'),
  _id String,
  path Nullable(String),
  durationMs Nullable(Float64),
  bounced Nullable(Bool),
  visitor Nullable(String), -- a json field, as text
  _version UInt64 DEFAULT bitNot(toUInt64(toUnixTimestamp64Nano(now64(9)))),
  INDEX _id_lookup _id TYPE bloom_filter GRANULARITY 1
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(viewedAt)
ORDER BY (_tenantId, viewedAt, _id)
TTL viewedAt + toIntervalSecond(7776000) DELETE WHERE 1
```

- A project-wide stream has an empty `_tenantId`. A field whose name starts with `_` gets a second `_`.
- A field added to a stream becomes a column. A field removed or retyped is refused, and the table stays as it is.
- The `indexes` of a stream create nothing here. The sort key finds the events of a workspace and a date range, and ClickHouse scans those for the other filters.
- **In your own SQL, read the table with `FINAL`.** An event sent twice sits there twice until ClickHouse merges its copies.

A [rollup](https://interfaces.antelopejs.com/docs/event-store/events#keep-figures-longer-than-the-events) adds one table, named after the stream and the rollup. It holds only the rows whose events are gone. This is the one of a `page_days` rollup:

```sql
CREATE TABLE `page_views.page_days` (
  _tenantId String,
  start DateTime64(3, 'UTC'), -- of the hour or the day
  _id String,
  path Nullable(String),
  views Nullable(Float64),
  averageMs Nullable(String), -- {"sum":1200,"count":8}
  _version UInt64 DEFAULT bitNot(toUInt64(toUnixTimestamp64Nano(now64(9)))),
  INDEX _id_lookup _id TYPE bloom_filter GRANULARITY 1
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(start)
ORDER BY (_tenantId, start, _id)
```

- **In your own SQL, add up the rows of one bucket.** After a `rewrite`, several can share a bucket and groups.
- The table stays when you stop declaring the rollup, and so do its rows.

A stream with a rollup also has a `page_views._turns` table, where the instances of the project take turns. A purge or a rewrite is written down there while it runs, with its filter, and deleted once it is done.

## How it behaves

- **A retry must keep the date of the event.** Copies are found by workspace, date and `_id`, so an event sent again with another date is stored twice.
- The first copy stored wins. An event that was rewritten, then copied again from another provider, stays rewritten.
- `append` uses asynchronous inserts, unless it holds 1,000 events or more for each month it touches and no other insert of the stream is on its way. It resolves when ClickHouse has written its events, after up to 200 ms, and rejects when it has not. Do not make a user wait for it.
- Append each event when it happens: a module does not need to batch its own. The appends made while two inserts of a stream are on their way go together in the next one, so under load an `append` can wait for a second flush. When ClickHouse refuses the events of one call, that call alone rejects.
- When the project stops, the module stores the appends it accepted before it closes. AntelopeJS gives the whole stop 10 seconds, so an `append` that has not resolved by then, because ClickHouse is slow or down, may be lost.
- `purge` and `rewrite` are ClickHouse mutations. They resolve when reads return the new state. Each mutation rewrites the parts that hold a match, so prefer one call on many events to many calls on one. [How they are sent](#purges-and-rewrites) says what many calls at once do.
- Dates must fall between 1900 and 2299. An event with another date is refused.
- Half an emoji, left where a text was cut, is stored as `U+FFFD`. An `_id` or a workspace id that holds one is refused.

### The newest events of several values

`readNewestOfEach` takes one query, whatever the number of values. No index finds the events of one value, so the query scans the period once: give it a `from`. Here is a list that shows the newest 12 events of each of 30 values, over the whole period of 1,000,000 events, with 4 cores:

| Lists read at once | One query | One `read` a value |
| ------------------ | --------- | ------------------ |
| One                | 60 ms     | 235 ms             |
| Ten                | 350 ms    | 2,100 ms           |

### Purges and rewrites

**An instance sends one mutation at a time to each table.** The purges, rewrites and expiries that come meanwhile go together in the next `ALTER TABLE`, a few hundred of them at most. When ClickHouse refuses one, that call alone rejects. When a mutation fails after ClickHouse accepted it, every call in it rejects.

**ClickHouse 26.3 and 26.8 can skip a mutation and report it done** when another one is sent at the same moment ([ClickHouse#124167](https://github.com/ClickHouse/ClickHouse/pull/124167), fixed in 26.10). Several instances can send at the same moment. So after each `ALTER TABLE`, the module lists the mutations of the table, and sends its own again when a newer one is there. The newest is never skipped. The instances wait for no lock, so one that dies holds up no other.

The module sees every mutation of a table, your own included, but it only repeats its own. **Do not run an `ALTER TABLE ... UPDATE` or `DELETE` of your own while the project runs**: before 26.10, yours could be the one skipped.

### Retention

A fixed retention becomes the time to live of the table, and ClickHouse deletes expired events in its merges. The module also applies every retention one minute after the project starts, then every 12 hours. That covers the retentions read from Settings or per workspace, and what no merge has reached yet.

When a project makes a retention longer, or changes it to `"forever"`, the time to live changes at the next start, before any call on the stream. Events that the old one had condemned but not yet deleted are kept.

A stream with a rollup has no time to live, whatever its retention: ClickHouse would delete the events without keeping their figures. It loses the one it has at the first start that declares the rollup, before any call on the stream.

### Rollups

**A read of a rollup counts the stored events again.** So its figures are right at once, after a copy, a purge or a rewrite too, and appending costs nothing more. In exchange, a read goes through the same events as `aggregate`, and its time grows with their number and with the figures. On 1,000,000 events over 30 days and 200 routes, with 4 cores:

| Read of 30 days                        | Events stored | Events gone |
| -------------------------------------- | ------------- | ----------- |
| Rollup of 26 figures, one row by route | 130 ms        | 50 ms       |
| Rollup of 26 figures, one row by day   | 130 ms        | 45 ms       |
| `aggregate` of 5 figures, by route     | 80 ms         |             |

Keep the events no longer than you need them, and ask for the range you show.

What to know before you declare one:

- **Events leave only when the module applies retention**, one minute after the project starts, then every 12 hours. It first stores the rows they count for, then deletes the events that these rows cover. In a workspace stream, that is one mutation for each workspace that has expired events, about 0.35 seconds on a table of 1,000,000 events. Daily rollups make it once a day, hourly ones at every pass.
- **Expiries, purges and rewrites take turns in each workspace**, whichever instance makes them. So an erasure that resolved leaves no old name in the figures, and nothing counts twice. Each one waits for the one before. A `rewrite` of one event takes about 0.15 seconds, against 0.06 without a rollup. An `append` takes no turn, and costs the same as without a rollup.
- **An instance can die half way.** The next change of that workspace finishes what it left, or else the first retention pass that starts over 20 seconds after the death, such as the one a minute after the project starts again. A change made within 20 seconds of the death waits until they are over, since the instance could still be running.
- During a deploy, an instance of the old version also reaches the rollups that the new version declares.
- All the instances must use the same ClickHouse server.

### Erasing a person

After a `rewrite` or a `purge`, no read and no later merge brings the old values back. ClickHouse keeps the old files of a table for about eight minutes.

**ClickHouse also keeps the text of the statements, filters included.** To leave no name there, filter on `_id`. When your filters name people:

- Set a time to live on `system.query_log` and `system.text_log`.
- Know that `system.mutations` lists the last 100 purges and rewrites of each table, however old they are. The table setting `finished_mutations_to_keep` changes that number.

## Requirements

<!-- antelopejs-docs-node:start -->

This package requires Node.js `>=24`.
<!-- antelopejs-docs-node:end -->

CI runs the whole test suite, with the conformance suite of the interface, on **ClickHouse 26.3 LTS, 26.8 LTS and 26.12**, each as a single server. Replicated tables and ClickHouse Cloud are not tested.

## Compatibility

<!-- antelopejs-docs-compat:start -->

| Package                             | Supported | Tested with |
| ----------------------------------- | --------- | ----------- |
| `@antelopejs/interface-core`        | `~0.5.1`  | `0.5.5`     |
| `@antelopejs/interface-event-store` | `~0.1.0`  | `0.1.1`     |

<!-- antelopejs-docs-compat:end -->

## Contributing

```bash
pnpm install
pnpm lint
pnpm format:check
pnpm knip
pnpm test
```

`pnpm test` starts ClickHouse with Testcontainers, so it needs a Docker daemon. Set `CLICKHOUSE_TEST_IMAGE` to test another version:

```bash
CLICKHOUSE_TEST_IMAGE=clickhouse/clickhouse-server:26.3-alpine pnpm test
```

Read the [contribution guidelines](CONTRIBUTING.md) before opening a pull request.

## Part of AntelopeJS

This package belongs to [AntelopeJS](https://github.com/AntelopeJS/antelopejs), the TypeScript framework where modules depend on contracts and the application chooses the provider. The open-source back office [AntelopeJS DMS](https://github.com/AntelopeJS/dms) is built on it.

<!-- antelopejs-framework-modules:start -->

| Area         | Contracts                                                                                                                                                                                                                                                                                                                                                                                                                  | Providers                                                                                                                                                                                                                                           |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| API          | [`interface-api`](https://github.com/AntelopeJS/interface-api) · [`interface-api-util`](https://github.com/AntelopeJS/interface-api-util) · [`interface-data-api`](https://github.com/AntelopeJS/interface-data-api)                                                                                                                                                                                                       | [`api`](https://github.com/AntelopeJS/api)                                                                                                                                                                                                          |
| Auth         | [`interface-auth`](https://github.com/AntelopeJS/interface-auth)                                                                                                                                                                                                                                                                                                                                                           | [`auth-jwt`](https://github.com/AntelopeJS/auth-jwt)                                                                                                                                                                                                |
| Database     | [`interface-database`](https://github.com/AntelopeJS/interface-database) · [`interface-database-decorators`](https://github.com/AntelopeJS/interface-database-decorators) · [`interface-database-catalog`](https://github.com/AntelopeJS/interface-database-catalog) · [`interface-mongodb`](https://github.com/AntelopeJS/interface-mongodb) · [`interface-rethinkdb`](https://github.com/AntelopeJS/interface-rethinkdb) | [`postgres`](https://github.com/AntelopeJS/postgres) · [`mysql`](https://github.com/AntelopeJS/mysql) · [`mongodb`](https://github.com/AntelopeJS/mongodb) · [`rethinkdb`](https://github.com/AntelopeJS/rethinkdb)                                 |
| Redis        | [`interface-redis`](https://github.com/AntelopeJS/interface-redis) · [`interface-redis-scheduler`](https://github.com/AntelopeJS/interface-redis-scheduler)                                                                                                                                                                                                                                                                | [`redis`](https://github.com/AntelopeJS/redis)                                                                                                                                                                                                      |
| Email        | [`interface-email`](https://github.com/AntelopeJS/interface-email)                                                                                                                                                                                                                                                                                                                                                         | [`nodemailer`](https://github.com/AntelopeJS/nodemailer) · [`brevo`](https://github.com/AntelopeJS/brevo)                                                                                                                                           |
| File storage | [`interface-file-storage`](https://github.com/AntelopeJS/interface-file-storage)                                                                                                                                                                                                                                                                                                                                           | [`file-storage-local`](https://github.com/AntelopeJS/file-storage-local) · [`file-storage-s3`](https://github.com/AntelopeJS/file-storage-s3)                                                                                                       |
| Payments     | [`interface-payment`](https://github.com/AntelopeJS/interface-payment) · [`interface-subscriptions`](https://github.com/AntelopeJS/interface-subscriptions) · [`interface-stripe`](https://github.com/AntelopeJS/interface-stripe)                                                                                                                                                                                         | [`stripe`](https://github.com/AntelopeJS/stripe) · [`mollie`](https://github.com/AntelopeJS/mollie) · [`checkout-com`](https://github.com/AntelopeJS/checkout-com) · [`payment-subscriptions`](https://github.com/AntelopeJS/payment-subscriptions) |

<!-- antelopejs-framework-modules:end -->

## License

[Apache-2.0](LICENSE)
