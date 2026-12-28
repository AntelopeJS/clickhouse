import type { ClickHouseSettings } from "@clickhouse/client";
import {
  CheckStreamEvolution,
  type EventCondition,
  type EventFieldSchema,
  type EventRetention,
  type EventStreamDefinition,
  type EventStreamSchema,
} from "@antelopejs/interface-event-store";

import {
  columnOf,
  ID_COLUMN,
  SQL_TYPES,
  TENANT_COLUMN,
  VERSION_COLUMN,
} from "./columns";
import type { Connection } from "./connection";
import { OwnText } from "./own-text";
import { literal, Statement } from "./statement";

const SECONDS_PER_DAY = 86_400;

/**
 * The version of a row. `ReplacingMergeTree` keeps the highest one, so counting
 * down keeps the first copy stored: an event that was rewritten, then sent
 * again as it was, stays rewritten.
 */
export const FIRST_STORED_WINS =
  "bitNot(toUInt64(toUnixTimestamp64Nano(now64(9))))";

interface StoredTable {
  schema: EventStreamSchema;
  comment: string;
  ttlSeconds: number;
}

export type Retention = EventStreamDefinition["retention"];

function isFixed(retention: Retention): retention is EventRetention {
  return typeof retention !== "function";
}

/**
 * The time to live of a fixed retention, 0 for one that has to be read. A
 * stream that has or had a rollup takes none: ClickHouse would delete events
 * without storing the figures they leave.
 */
export function ttlSecondsOf(
  { rollups }: EventStreamSchema,
  retention: Retention,
): number {
  if (rollups || !isFixed(retention) || retention === "forever") return 0;
  const seconds = Math.ceil(retention.days * SECONDS_PER_DAY);
  return Number.isSafeInteger(seconds) && seconds > 0 ? seconds : 0;
}

const TTL_SECONDS = String.raw`toIntervalSecond\((\d+)\)`;

/** The seconds of a time to live, whose other text depends on user settings. */
function storedTtlSeconds(statement: Statement): string {
  return `toUInt64OrZero(extract(engine_full, ${statement.bind("String", TTL_SECONDS)}))`;
}

/**
 * `WHERE 1` makes ClickHouse judge each row by the current retention. Without
 * it, a part written under a shorter one is dropped whole on the date computed
 * back then, whatever the retention became since.
 */
function ttlOf({ timeField }: EventStreamSchema, seconds: number): string {
  return `TTL ${columnOf(timeField)} + toIntervalSecond(${seconds}) DELETE WHERE 1`;
}

function columnSql([field, { type }]: [string, EventFieldSchema]): string {
  return `${columnOf(field)} Nullable(${SQL_TYPES[type]})`;
}

const COMMENTS = new OwnText<EventStreamSchema>("json");

function commentOf({
  name,
  scope,
  timeField,
  fields,
  rollups,
}: EventStreamSchema): string {
  return COMMENTS.write({ name, scope, timeField, fields, rollups });
}

type Fields = EventStreamSchema["fields"];

/** A condition read from a comment, where JSON made a text of each date. */
function withDates(condition: EventCondition, fields: Fields): EventCondition {
  const nested = (each: EventCondition) => withDates(each, fields);
  if ("any" in condition) return { any: condition.any.map(nested) };
  if ("all" in condition) return { all: condition.all.map(nested) };
  const { field, op, value } = condition;
  if (value === null || fields[field]?.type !== "date") return condition;
  if (op === "contains" || op === "notContains") return condition;
  return op === "in"
    ? { field, op, value: value.map((date) => new Date(String(date))) }
    : { field, op, value: new Date(String(value)) };
}

function schemaIn(comment: string): EventStreamSchema {
  const schema = COMMENTS.read(comment);
  for (const { figures } of Object.values(schema.rollups ?? {})) {
    for (const [name, figure] of Object.entries(figures)) {
      if (figure.op !== "count" || !figure.where) continue;
      const where = figure.where.map((each) => withDates(each, schema.fields));
      figures[name] = { ...figure, where };
    }
  }
  return schema;
}

async function create(
  connection: Connection,
  schema: EventStreamSchema,
  seconds: number,
): Promise<void> {
  const { name, timeField, fields } = schema;
  const time = columnOf(timeField);
  const others = Object.entries(fields).filter(
    ([field]) => field !== timeField,
  );
  const columns = [
    `${TENANT_COLUMN} String`,
    `${time} ${SQL_TYPES.date}`,
    `${ID_COLUMN} String`,
    ...others.map(columnSql),
    `${VERSION_COLUMN} UInt64 DEFAULT ${FIRST_STORED_WINS}`,
    `INDEX _id_lookup ${ID_COLUMN} TYPE bloom_filter GRANULARITY 1`,
  ];
  await connection.run(
    `CREATE TABLE IF NOT EXISTS ${connection.table(name)} (${columns.join(", ")})
    ENGINE = ReplacingMergeTree(${VERSION_COLUMN})
    PARTITION BY toYYYYMM(${time})
    ORDER BY (${TENANT_COLUMN}, ${time}, ${ID_COLUMN})
    ${seconds > 0 ? ttlOf(schema, seconds) : ""}
    COMMENT ${literal(commentOf(schema))}`,
  );
}

export async function storedTableOf(
  connection: Connection,
  name: string,
): Promise<StoredTable | undefined> {
  const statement = new Statement();
  const [row] = await connection.rows(
    `SELECT comment, ${storedTtlSeconds(statement)}
    FROM system.tables WHERE ${connection.whereTable(statement, name, "name")}`,
    statement,
  );
  if (!row) return undefined;
  const comment = String(row[0]);
  if (!comment.startsWith(`{"name":"${name}","scope":`)) {
    throw new Error(
      `ClickHouse already has a table ${name} that is not an event stream`,
    );
  }
  return { schema: schemaIn(comment), comment, ttlSeconds: Number(row[1]) };
}

/**
 * SQL that is true while a table keeps the schema and the time to live it was
 * read with. In a mutation, ClickHouse evaluates it when it starts on a part. A
 * change made while it rewrites that part comes too late.
 */
export function isUnchanged(
  connection: Connection,
  statement: Statement,
  { schema, comment, ttlSeconds }: StoredTable,
): string {
  return `(SELECT comment = ${statement.bind("String", comment)}
      AND ${storedTtlSeconds(statement)} = ${statement.bind("UInt64", ttlSeconds)}
    FROM system.tables WHERE ${connection.whereTable(statement, schema.name, "name")})`;
}

/**
 * Creates the table of a schema, or brings it to what is declared now.
 *
 * @returns The schema stored, with the rollups no longer declared
 */
export async function converge(
  connection: Connection,
  declared: EventStreamSchema,
  retention: Retention,
): Promise<EventStreamSchema> {
  const { name } = declared;
  let stored = await storedTableOf(connection, name);
  if (!stored) {
    const first = CheckStreamEvolution(undefined, declared);
    await create(connection, first, ttlSecondsOf(first, retention));
    stored = await storedTableOf(connection, name);
  }
  if (!stored) throw new Error(`ClickHouse did not create table ${name}`);
  const { schema: before, ttlSeconds } = stored;
  const schema = CheckStreamEvolution(before, declared);
  const alter = (commands: string, settings?: ClickHouseSettings) =>
    connection.run(
      `ALTER TABLE ${connection.table(name)} ${commands}`,
      undefined,
      settings,
    );
  const comment = commentOf(schema);
  if (comment !== commentOf(before)) {
    const added = Object.entries(schema.fields)
      .filter(([field]) => !Object.hasOwn(before.fields, field))
      .map((field) => `ADD COLUMN IF NOT EXISTS ${columnSql(field)}`);
    await alter([...added, `MODIFY COMMENT ${literal(comment)}`].join(", "));
  }
  const seconds = ttlSecondsOf(schema, retention);
  if (seconds === ttlSeconds) return schema;
  if (seconds === 0) await alter("REMOVE TTL");
  else {
    await alter(`MODIFY ${ttlOf(schema, seconds)}`, { alter_sync: "0" });
  }
  return schema;
}
