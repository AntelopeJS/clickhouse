# clickhouse

The ClickHouse implementation of `@antelopejs/interface-event-store`, published as `@antelopejs/clickhouse`.

## Layout

- `src/index.ts` holds the module lifecycle, `src/connection.ts` the database, `src/mutation-queue.ts` the purges and rewrites sent to one table, `src/provider.ts` the registry of declared streams.
- `src/convergence.ts` creates and extends the table of a stream, its time to live included. `src/event-table.ts` holds every read and write of one table, `src/conditions.ts` and `src/columns.ts` the SQL of filters and values.
- `src/stored-stream.ts` joins the events of a stream and its rollups: purges, rewrites and expiry reach both. `src/rollup-table.ts` counts the rows of a rollup and keeps those whose events are gone, `src/figures.ts` holds the SQL of a figure. `src/shared-turns.ts` lets one instance at a time change a workspace, and finishes what a dead one left.
- `src/test/*.test.ts` run through `ajs module test` against a real ClickHouse, with the conformance suite of the interface.

## Rules

- Copies of an event wait in the table until ClickHouse merges them. Every read uses `FINAL`, and every purge or rewrite reaches all the copies of what it matches. Test with merges stopped, and again after `OPTIMIZE TABLE ... FINAL`.
- A kept row must exist before its events go. No table of a stream with a rollup has a time to live, and a delete names the events that kept rows cover.
- Every write to a stream with a rollup runs in a turn and carries `turn.holds(statement)`. Without it, ClickHouse may still run the write of a dead instance after another took over. Every change must give the same result when it runs twice.
- Send every `ALTER TABLE ... UPDATE` or `DELETE` through `Connection.mutate`. ClickHouse before 26.10 can skip one and report it done when two are sent together.
- Bind every value with `Statement.bind`. Only names and the table comment reach SQL as text, through `identifier` and `literal`.
- ClickHouse versions differ without an error. Run the suite on each version that `.github/workflows/ci.yml` tests before you change SQL.

## Tests

- `pnpm test` builds, starts ClickHouse with Testcontainers and runs the suite, so it needs Docker. `CLICKHOUSE_TEST_IMAGE` picks the image.
- An appended event is readable once `append` resolves here, but the contract promises less: poll in a test of the contract.

<!-- antelopejs-guardrails:start -->
<!-- Managed by @antelopejs/tooling-configs. `antelopejs-sync` rewrites everything between these markers; write repository-specific guidance outside them. -->

## Guardrails

CI runs `pnpm run checks` in full on every pull request and reports what failed. The commit hook formats and lints the staged files. Locally, check only what you touched, one test file and not the suite, as the [`verify-changes`](.agents/skills/verify-changes/SKILL.md) skill says.

### Comments

Say it in code: a constraint in a type, a lint rule or a test, a public item's contract in TSDoc. Other comments are lint directives naming their rules, `@ts-expect-error <reason>`, `SAFETY: <reason>` above a type assertion, and license or tool directives. A reason states what the code does now.

### Tests

Each test names the wrong implementation it fails on, or is deleted. Drive behaviour through the public interface. An invariant over many files is a lint rule.

### Review

No tool checks these:

- A type guard checks the nested elements and values it claims.
- A no-upward import rule rejects same-tier peers; probe it with an import.
- A finding only an evasion or a patched internal can trigger goes under Attention and never blocks.

### Suppressions

`guardrails.suppressions.json` caps lint directives, `@ts-expect-error`, `SAFETY:` comments and rules a lint config turns off. Over a cap, fix the code or remove another suppression of that kind; only the operator raises a number. After removing suppressions, run `pnpm run suppressions:update` and commit the file.

### Budgets

`guardrails.budgets.json` holds performance budgets, every number a ceiling the tests read. Bring a measurement back under its budget; a pull request that raises one fails `checks` unless a commit message or the pull request body has a `Budget-Raise: <reason>` line.

<!-- antelopejs-guardrails:end -->
