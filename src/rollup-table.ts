import type {
  EventAggregateRow,
  EventAverage,
  EventCondition,
  EventFieldSchema,
  EventFieldType,
  EventPartition,
  EventRollupRequest,
  EventRollupSchema,
  EventRollupSelection,
  EventStreamSchema,
  EventValue,
  KeptRollupRow,
} from "@antelopejs/interface-event-store";

import {
  columnNameOf,
  columnOf,
  ID_COLUMN,
  identityOf,
  jsonOf,
  type ScalarType,
  selected,
  SQL_TYPES,
  storedOf,
  TENANT_COLUMN,
  VERSION_COLUMN,
} from "./columns";
import { allOf, conditionSql, sourceAt } from "./conditions";
import {
  ANY_PARTITIONS,
  type Connection,
  type NewRow,
  type Row,
} from "./connection";
import { converge } from "./convergence";
import { type DateRange, EventTable } from "./event-table";
import {
  countedFigure,
  figureTypeOf,
  mergedFigure,
  readFigure,
} from "./figures";
import { type Output, rowOf, scalarOutput, selectedList } from "./outputs";
import { type Bindable, literal, Statement } from "./statement";

const START = "start";
const EPOCH = new Date(0);

/**
 * Of the copies of a kept row, the highest version stays. The first instance to
 * keep a row wins: a later one may have counted while the first deleted the
 * events. `nowInBlock64` reads the clock after the events, so a count that saw
 * some of them gone is always the later one.
 */
const FIRST_KEPT_WINS =
  "bitNot(toUInt64(toUnixTimestamp64Nano(nowInBlock64(9))))";

/** Above every version of {@link FIRST_KEPT_WINS}, and higher each time. */
const LAST_RESTORED_WINS =
  "bitOr(bitShiftLeft(toUInt64(15), 60), toUInt64(toUnixTimestamp64Micro(now64(6))))";

/** What sorts a `json` group: empty ones, then texts, numbers and booleans. */
const JSON_SORT: readonly ScalarType[] = ["boolean", "number", "string"];

/** The length of what {@link keyOf} gives. */
const KEY_LENGTH = 32;

/** One text per bucket and values of the groups, an empty group included. */
function keyOf(startAndGroups: readonly string[]): string {
  return `hex(sipHash128(toString(tuple(${startAndGroups.join(", ")}))))`;
}

type Figure = KeptRollupRow["figures"][string];

function figureOf(type: EventFieldType, cell: Row[number]): Figure {
  if (cell === null) return null;
  if (type === "date") return new Date(Number(cell));
  if (type !== "json") return Number(cell);
  const parts = new Map(Object.entries(jsonOf(cell) ?? {}));
  return { sum: Number(parts.get("sum")), count: Number(parts.get("count")) };
}

function isAverage(figure: Figure): figure is EventAverage {
  return (
    typeof figure === "object" && figure !== null && !(figure instanceof Date)
  );
}

/**
 * The rows of one rollup. Those whose events are stored are counted by each
 * read. The others are kept in a table like the one of a stream, where a row is
 * an event dated at the start of its bucket.
 *
 * The `_id` of a kept row comes from the bucket and the groups it had when it
 * was stored, so two instances that keep one row store copies of it. A rewrite
 * changes the groups and leaves the `_id`, so rows that then share a bucket and
 * groups stay apart and add up.
 */
export class RollupTable {
  readonly #connection: Connection;
  readonly #events: EventTable;
  readonly #rollup: EventRollupSchema;
  readonly #table: string;
  /** What splits the rows: the start of the bucket, then the groups. */
  readonly #splits: readonly string[];
  readonly #figures: readonly string[];
  readonly #columns: string;
  readonly #key: string;
  /** The kept rows, as events. */
  readonly kept: EventTable;

  private constructor(
    connection: Connection,
    events: EventTable,
    rollup: EventRollupSchema,
    kept: EventStreamSchema,
  ) {
    this.#connection = connection;
    this.#events = events;
    this.#rollup = rollup;
    this.#table = connection.table(kept.name);
    this.#splits = [START, ...Object.keys(rollup.groups)];
    this.#figures = Object.keys(rollup.figures);
    this.#columns = columnsOf([...this.#splits, ...this.#figures]);
    this.#key = keyOf(this.#splits.map(columnOf));
    this.kept = new EventTable(connection, kept);
  }

  /** Creates the table of the kept rows, or adds the columns of new figures. */
  static async open(
    connection: Connection,
    events: EventTable,
    { name: stream, scope }: EventStreamSchema,
    [name, rollup]: [string, EventRollupSchema],
  ): Promise<RollupTable> {
    const field = (type: EventFieldType): EventFieldSchema => ({
      type,
      filterable: true,
    });
    const groups = Object.entries(rollup.groups).map(
      ([group, path]) => [group, field(events.typeAt(path))] as const,
    );
    const figures = Object.entries(rollup.figures).map(
      ([figure, schema]) =>
        [figure, field(figureTypeOf(events, schema))] as const,
    );
    const kept = await converge(
      connection,
      {
        name: `${stream}.${name}`,
        scope,
        timeField: START,
        fields: {
          [START]: field("date"),
          ...Object.fromEntries([...groups, ...figures]),
        },
      },
      "forever",
    );
    return new RollupTable(connection, events, rollup, kept);
  }

  async read(
    { filter, ...range }: EventRollupSelection,
    { groupBy, order, limit }: EventRollupRequest,
  ): Promise<EventAggregateRow[]> {
    const statement = new Statement();
    const outputs = [
      ...groupBy.map((name) => this.#split(name)),
      ...Object.entries(this.#rollup.figures).map(([name, figure]) => {
        const type = figure.op === "avg" ? "number" : this.kept.typeAt(name);
        return scalarOutput(name, type, readFigure(figure, columnOf(name)));
      }),
    ];
    const by = columnsOf(groupBy);
    const sorted = order.flatMap(({ field, direction }) => {
      const nulls = direction === "asc" ? "FIRST" : "LAST";
      return this.#sortKeys(statement, field).map(
        (key) => `${key} ${direction} NULLS ${nulls}`,
      );
    });
    const rows = await this.#connection.rows(
      `SELECT ${selectedList(outputs)}
      FROM (${this.#rowsIn(statement, this.#bucketsIn(range))})
      WHERE ${this.#where(statement, filter)}
      ${by && `GROUP BY ${by}`}
      ${sorted.length > 0 ? `ORDER BY ${sorted.join(", ")}` : ""}
      ${limit === undefined ? "" : `LIMIT ${statement.bind("UInt64", limit)}`}`,
      statement,
    );
    return rows.map((row) => rowOf(outputs, row));
  }

  async readKept(
    { filter, ...range }: EventRollupSelection,
    limit: number,
  ): Promise<KeptRollupRow[]> {
    const statement = new Statement();
    const [start, ...groups] = this.#splits.map((name) => this.#split(name));
    const figures = Object.entries(this.#rollup.figures).map(
      ([name, figure]) => {
        const type = this.kept.typeAt(name);
        const sql = mergedFigure(figure, columnOf(name));
        return { name, type, sql: selected(type, sql) };
      },
    );
    const rows = await this.#connection.rows(
      `SELECT ${[start, ...groups, ...figures].map(({ sql }) => sql).join(", ")}
      FROM (${this.#keptIn(statement, range)})
      WHERE ${this.#where(statement, filter)}
      GROUP BY ${columnsOf(this.#splits)}
      ORDER BY ${columnOf(START)}
      LIMIT ${statement.bind("UInt64", limit)}`,
      statement,
    );
    return rows.map(([time, ...cells]) => ({
      start: new Date(Number(time)),
      groups: rowOf(groups, cells),
      figures: Object.fromEntries(
        figures.map(({ name, type }, index) => [
          name,
          figureOf(type, cells[groups.length + index]),
        ]),
      ),
    }));
  }

  /**
   * Stores a kept row for each row that has none, from the bucket of `from` to
   * the one that starts at `to`, excluded.
   */
  async keep({ from, ...expired }: DateRange & { from: Date }): Promise<void> {
    const { everyMs } = this.#rollup;
    const start = Math.floor(from.getTime() / everyMs) * everyMs;
    const range = { ...expired, from: new Date(start) };
    const statement = new Statement();
    const insert = this.#insertSql(statement, range, {
      rows: this.#countedIn(statement, range),
      version: FIRST_KEPT_WINS,
      where: "empty(_taken)",
    });
    await this.#connection.run(insert, statement, ANY_PARTITIONS);
  }

  /** Stores kept rows in the place of those of the same buckets and groups. */
  async write(
    { stream, tenantId }: EventPartition,
    rows: readonly KeptRollupRow[],
  ): Promise<void> {
    const statement = new Statement();
    const starts = rows
      .map(({ start }) => start.getTime())
      .sort((left, right) => left - right);
    const range = {
      stream,
      tenantId,
      from: new Date(starts[0]),
      to: new Date(starts[starts.length - 1] + this.#rollup.everyMs),
    };
    const names = [...this.#splits, ...this.#figures];
    const structure = names.map((name) => {
      const type = SQL_TYPES[this.kept.typeAt(name)];
      return `${columnOf(name)} ${name === START ? type : `Nullable(${type})`}`;
    });
    const given = `SELECT ${this.#normalized(statement)} FROM input(${literal(structure.join(", "))})`;
    const insert = this.#insertSql(statement, range, {
      rows: `SELECT ${this.#merged()} FROM (${given}) GROUP BY ${columnsOf(this.#splits)}`,
      version: LAST_RESTORED_WINS,
      where: "1",
    });
    await this.#connection.insertThrough(
      insert,
      statement,
      rows.map((row) => this.#newRow(row)),
    );
  }

  /** SQL that is true for the events whose bucket and groups have a kept row. */
  covers(statement: Statement, range: DateRange): string {
    const key = keyOf([this.#bucket(statement), ...this.#groupsOf(statement)]);
    return `${key} IN (SELECT ${this.#key} FROM (${this.#keptIn(statement, range)}))`;
  }

  #split(name: string): Output {
    return scalarOutput(name, this.kept.typeAt(name), columnOf(name));
  }

  #sortKeys(statement: Statement, name: string): string[] {
    if (Object.hasOwn(this.#rollup.figures, name)) {
      return [readFigure(this.#rollup.figures[name], columnOf(name))];
    }
    if (this.kept.typeAt(name) !== "json") return [columnOf(name)];
    const source = sourceAt(this.kept.types, name, statement);
    return JSON_SORT.map((type) => source.as(type));
  }

  #where(statement: Statement, filter: readonly EventCondition[]): string {
    return allOf(
      filter.map((condition) =>
        conditionSql(this.kept.types, condition, statement),
      ),
    );
  }

  /** The whole buckets that start in a range. */
  #bucketsIn({ from, to, ...partition }: DateRange): DateRange {
    const { everyMs } = this.#rollup;
    const next = (date: Date) =>
      new Date(Math.ceil(date.getTime() / everyMs) * everyMs);
    return { ...partition, from: from && next(from), to: to && next(to) };
  }

  /** The start of the bucket of an event. */
  #bucket(statement: Statement): string {
    const buckets = { everyMs: this.#rollup.everyMs, origin: EPOCH };
    return `fromUnixTimestamp64Milli(${this.#events.bucketStart(statement, buckets)}, 'UTC')`;
  }

  /** The values an event is grouped on. */
  #groupsOf(statement: Statement): string[] {
    return Object.values(this.#rollup.groups).map(
      (path) => sourceAt(this.#events.types, path, statement).group,
    );
  }

  /**
   * The kept rows, and what the events count for every other row. With `NOT IN`
   * or an anti join, ClickHouse computes the key of each event and not of each
   * row, which doubles the time of a read.
   */
  #rowsIn(statement: Statement, range: DateRange): string {
    const counted = `SELECT ${this.#columns}, ${this.#key} AS _key FROM (${this.#countedIn(statement, range)})`;
    return `SELECT ${this.#columns} FROM (${this.#keptIn(statement, range)})
      UNION ALL
      SELECT ${this.#columns} FROM (${counted}) AS _counted
      LEFT JOIN (
        SELECT DISTINCT ${this.#key} AS _key, 1 AS _isKept
        FROM (${this.#keptIn(statement, range)})
      ) AS _kept USING (_key)
      WHERE _isKept = 0`;
  }

  #keptIn(statement: Statement, range: DateRange): string {
    return `SELECT ${ID_COLUMN}, ${this.#normalized(statement)}
      FROM ${this.kept.eventsIn(statement, range)}`;
  }

  /**
   * The columns of stored rows. A `json` group is written again by ClickHouse,
   * as it writes the ones it counts, so equal values are equal texts.
   */
  #normalized(statement: Statement): string {
    const splits = this.#splits.map((name) => {
      const { group } = sourceAt(this.kept.types, name, statement);
      return `${group} AS ${columnOf(name)}`;
    });
    return [...splits, ...this.#figures.map(columnOf)].join(", ");
  }

  #merged(): string {
    const figures = Object.entries(this.#rollup.figures).map(
      ([name, figure]) => {
        const column = columnOf(name);
        return `${mergedFigure(figure, column)} AS ${column}`;
      },
    );
    return [...this.#splits.map(columnOf), ...figures].join(", ");
  }

  /**
   * The rows the events count. The inner names are numbers, since a group or a
   * figure may have the name of a field that another one reads.
   */
  #countedIn(statement: Statement, range: DateRange): string {
    const figures = Object.values(this.#rollup.figures).map((figure) =>
      countedFigure(this.#events, figure, statement),
    );
    const values = [
      this.#bucket(statement),
      ...this.#groupsOf(statement),
      ...figures,
    ];
    const names = [...this.#splits, ...this.#figures];
    const typed = names.map((name, index) => {
      if (name === START) return `${values[index]} AS _${index}`;
      const type = SQL_TYPES[this.kept.typeAt(name)];
      return `CAST(${values[index]} AS Nullable(${type})) AS _${index}`;
    });
    return `SELECT ${names.map((name, index) => `_${index} AS ${columnOf(name)}`).join(", ")}
      FROM (
        SELECT ${typed.join(", ")}
        FROM ${this.#events.eventsIn(statement, range)}
        GROUP BY ${this.#splits.map((_, index) => `_${index}`).join(", ")}
      )`;
  }

  /**
   * Stores rows, each under the `_id` of the kept row of its bucket and groups.
   * After a rewrite there can be several: the others are emptied by the same
   * insert, which adds nothing to what they add up to. A row that has none gets
   * the `_id` after the ones its bucket and groups gave before a rewrite.
   */
  #insertSql(
    statement: Statement,
    range: DateRange,
    { rows, version, where }: { rows: string; version: string; where: string },
  ): string {
    const tenant = statement.bind("String", identityOf(range.tenantId ?? ""));
    const figures = this.#figures.map(
      (name) => `if(_id = _ids[1], ${columnOf(name)}, NULL)`,
    );
    const values = [...this.#splits.map(columnOf), ...figures].join(", ");
    return `INSERT INTO ${this.#table} (${TENANT_COLUMN}, ${this.#columns}, ${ID_COLUMN}, ${VERSION_COLUMN})
      SELECT ${tenant}, ${values}, _id, ${version}
      FROM (
        SELECT ${this.#columns}, _ids, arrayJoin(_ids) AS _id
        FROM (
          SELECT ${this.#columns}, if(empty(_taken), [concat(_key, '.', toString(_next))], _taken) AS _ids
          FROM (SELECT ${this.#columns}, ${this.#key} AS _key FROM (${rows})) AS _rows
          LEFT JOIN (
            SELECT ${this.#key} AS _key, arraySort(groupArray(${ID_COLUMN})) AS _taken
            FROM (${this.#keptIn(statement, range)}) GROUP BY _key
          ) AS _same USING (_key)
          LEFT JOIN (
            SELECT substring(${ID_COLUMN}, 1, ${KEY_LENGTH}) AS _key,
              max(toUInt32(substring(${ID_COLUMN}, ${KEY_LENGTH + 2}))) + 1 AS _next
            FROM (${this.#keptIn(statement, range)}) GROUP BY _key
          ) AS _before USING (_key)
          WHERE ${where}
        )
      )`;
  }

  #newRow({ start, groups, figures }: KeptRollupRow): NewRow {
    const values: [string, EventValue][] = [
      [START, start],
      ...Object.entries(groups),
      ...Object.entries(figures).map(([name, figure]): [string, EventValue] => [
        name,
        isAverage(figure) ? { ...figure } : figure,
      ]),
    ];
    return Object.fromEntries(
      values.map(([name, value]): [string, Bindable] => [
        columnNameOf(name),
        storedOf(this.kept.typeAt(name), value),
      ]),
    );
  }
}

function columnsOf(names: readonly string[]): string {
  return names.map(columnOf).join(", ");
}
