# Changelog

## v0.1.1

[compare changes](https://github.com/AntelopeJS/clickhouse/compare/v0.1.0...v0.1.1)

### 🔥 Performance

- Take no turn in a workspace where no kept row expired ([#13](https://github.com/AntelopeJS/clickhouse/pull/13))
- Read a page without a filter in one statement ([#15](https://github.com/AntelopeJS/clickhouse/pull/15))
- Carry averages as numbers inside the read of a rollup ([#16](https://github.com/AntelopeJS/clickhouse/pull/16))
- Store a full batch without waiting for other inserts ([#17](https://github.com/AntelopeJS/clickhouse/pull/17))
- Expire every workspace of a fixed retention in one mutation ([#18](https://github.com/AntelopeJS/clickhouse/pull/18))

### 🩹 Fixes

- Purge, rewrite and expire only the events and figures asked for ([#12](https://github.com/AntelopeJS/clickhouse/pull/12))
- Let a purge or a rewrite of one workspace wait for no other ([#14](https://github.com/AntelopeJS/clickhouse/pull/14))

### 📖 Documentation

- Say where ClickHouse keeps the filters of an erasure ([#11](https://github.com/AntelopeJS/clickhouse/pull/11))

### ✅ Tests

- Cut the suite's time and split the slowest CI job ([#19](https://github.com/AntelopeJS/clickhouse/pull/19))

### 🤖 CI

- Run CI on Node 24 only ([#10](https://github.com/AntelopeJS/clickhouse/pull/10))

### ❤️ Contributors

- Antony Rizzitelli

## v0.1.0

### 🚀 Enhancements

- Event store: logs and events in an opt-in database ([#6](https://github.com/AntelopeJS/clickhouse/pull/6))

### 🏡 Chore

- Start the repository ([882d3e6](https://github.com/AntelopeJS/clickhouse/commit/882d3e6cae8d8bfa6e50a2ed8a970af9db804a6c))

### ❤️ Contributors

- Antony Rizzitelli

