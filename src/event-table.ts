import type {
  EventAggregateRequest,
  EventAggregateRow,
  EventFieldType,
  EventGroupRequest,
  EventMeasureRequest,
  EventPageRequest,
  EventPartition,
  EventScalar,
  EventSelection,
  EventStreamSchema,
  EventValue,
  StoredEvent,
} from "@antelopejs/interface-event-store";

import {
  columnNameOf,
  columnOf,
  ID_COLUMN,
  identityOf,
  isJsonObject,
  jsonOf,
  operandOf,
  scalarOf,
  selected,
  SQL_TYPES,
  storedOf,
  TENANT_COLUMN,
} from "./columns";
import {
  allOf,
  conditionSql,
  type FieldTypes,
  not,
  sourceAt,
} from "./conditions";
import type { Connection, Row } from "./connection";
import { InsertQueue } from "./insert-queue";
import { pickedFrom } from "./picked";
import { type Bindable, Statement } from "./statement";

const DEPTH_GROWTH = 4;

type Cell = Row[number];

interface Output {
  as: string;
  sql: string;
  read: (cell: Cell) => EventScalar | null;
}

const asNumber = (cell: Cell) => (cell === null ? null : Number(cell));
const asDate = (cell: Cell) => (cell === null ? null : new Date(Number(cell)));

/**
 * The table of one stream. A row that repeats the workspace, the date and the
 * `_id` of another is a copy of it. Copies stay until ClickHouse merges them,
 * so every read asks for `FINAL`, which keeps the first one stored.
 */
export class EventTable {
  readonly #connection: Connection;
  readonly #inserts: InsertQueue;
  readonly #name: string;
  readonly #timeField: string;
  readonly #types: FieldTypes;
  readonly #table: string;
  readonly #time: string;

  constructor(connection: Connection, schema: EventStreamSchema) {
    this.#connection = connection;
    this.#inserts = new InsertQueue(connection, schema.name);
    this.#name = schema.name;
    this.#timeField = schema.timeField;
    this.#types = new Map([
      [ID_COLUMN, "string"],
      ...Object.entries(schema.fields).map(
        ([field, { type }]) => [field, type] as const,
      ),
    ]);
    this.#table = connection.table(schema.name);
    this.#time = columnOf(schema.timeField);
  }

  async append(
    { tenantId = "" }: EventPartition,
    events: readonly StoredEvent[],
  ): Promise<void> {
    const rows = events.map(({ _id, ...fields }) => {
      const cells = Object.entries(fields).map(([field, value]) => {
        const stored = storedOf(this.#typeOf(field), value);
        return [columnNameOf(field), stored] as const;
      });
      return Object.fromEntries<Bindable>([
        [TENANT_COLUMN, identityOf(tenantId)],
        [ID_COLUMN, identityOf(_id)],
        ...cells,
      ]);
    });
    await this.#inserts.insert(rows);
  }

  async read(
    selection: EventSelection,
    page: EventPageRequest,
  ): Promise<StoredEvent[]> {
    if (page.sort.field !== this.#timeField) {
      return this.#page(selection, page);
    }
    for (let depth = page.offset + page.limit; ; depth *= DEPTH_GROWTH) {
      const reach = await this.#reach(selection, page, depth);
      if (!reach.within) return [];
      const events = await this.#page(reach.within, page);
      const isWhole = events.length === page.limit || reach.rows < depth;
      if (isWhole) return events;
    }
  }

  /**
   * Narrows a selection to what the first `depth` rows in time order span.
   * ClickHouse reads them without `FINAL`, straight from the sort key, and
   * stops there, where `FINAL` would read the whole selection.
   */
  async #reach(
    selection: EventSelection,
    { after, sort }: EventPageRequest,
    depth: number,
  ): Promise<{ rows: number; within?: EventSelection }> {
    const statement = new Statement();
    const isAscending = sort.direction === "asc";
    const where = this.#where(statement, selection, after && { after, sort });
    const [[rows, last]] = await this.#connection.rows(
      `SELECT count(), toUnixTimestamp64Milli(${isAscending ? "max" : "min"}(_at))
      FROM (
        SELECT ${this.#time} AS _at FROM ${this.#table} WHERE ${where}
        ORDER BY ${this.#time} ${sort.direction}
        LIMIT ${statement.bind("UInt64", depth)}
      )`,
      statement,
    );
    if (rows === 0) return { rows };
    const time = Number(last);
    return {
      rows: Number(rows),
      within: isAscending
        ? { ...selection, to: new Date(time + 1) }
        : { ...selection, from: new Date(time) },
    };
  }

  async #page(
    selection: EventSelection,
    { sort, after, offset, limit, fields }: EventPageRequest,
  ): Promise<StoredEvent[]> {
    const statement = new Statement();
    const paths = (fields ?? [...this.#types.keys()]).map((path) =>
      path.split("."),
    );
    const columns = [
      ...Map.groupBy([[this.#timeField], ...paths], ([root]) => root),
    ].filter(([root]) => root !== ID_COLUMN);
    const key = `(${this.#time}, ${ID_COLUMN})`;
    const nulls = sort.direction === "asc" ? "FIRST" : "LAST";
    const order = [...new Set([sort.field, this.#timeField, ID_COLUMN])]
      .map((field) => `${columnOf(field)} ${sort.direction} NULLS ${nulls}`)
      .join(", ");
    const rows = await this.#connection.rows(
      `SELECT ${[ID_COLUMN, ...columns.map(([root]) => selected(this.#typeOf(root), columnOf(root)))].join(", ")}
      FROM ${this.#table} FINAL
      WHERE ${this.#whereKey(statement, selection)} AND ${key} IN (
        SELECT ${this.#time}, ${ID_COLUMN} FROM ${this.#table} FINAL
        WHERE ${this.#where(statement, selection, after && { after, sort })}
        ORDER BY ${order}
        LIMIT ${statement.bind("UInt64", limit)} OFFSET ${statement.bind("UInt64", offset)}
      )
      ORDER BY ${order}`,
      statement,
    );
    return rows.map(([id, ...cells]) => {
      const event: StoredEvent = { _id: String(id) };
      columns.forEach(([root, wanted], index) => {
        const cell = cells[index];
        if (cell === null) return;
        const type = this.#typeOf(root);
        const below = wanted.map(([, ...keys]) => keys);
        const value =
          type === "json"
            ? pickedFrom(jsonOf(cell), below)
            : scalarOf(type, cell);
        if (value !== null) event[root] = value;
      });
      return event;
    });
  }

  async count(selection: EventSelection, limit?: number): Promise<number> {
    const statement = new Statement();
    const matching = `FROM ${this.#table} FINAL WHERE ${this.#where(statement, selection)}`;
    const [[count]] = await this.#connection.rows(
      limit === undefined
        ? `SELECT count() ${matching}`
        : `SELECT count() FROM (SELECT 1 ${matching} LIMIT ${statement.bind("UInt64", limit)})`,
      statement,
    );
    return Number(count);
  }

  async aggregate(
    selection: EventSelection,
    { groups, measures }: EventAggregateRequest,
  ): Promise<EventAggregateRow[]> {
    const statement = new Statement();
    const grouped = groups.map((group) => this.#group(statement, group));
    const outputs = [
      ...grouped,
      ...measures.map((measure) => this.#measure(statement, measure)),
    ];
    const by = grouped.map(({ sql }) => sql).join(", ");
    const rows = await this.#connection.rows(
      `SELECT ${outputs.map(({ sql }) => sql).join(", ")}
      FROM ${this.#table} FINAL
      WHERE ${this.#where(statement, selection)}
      ${by && `GROUP BY ${by}`}`,
      statement,
    );
    return rows.map((row) =>
      Object.fromEntries(
        outputs.map(({ as, read }, index) => [as, read(row[index])]),
      ),
    );
  }

  #group(statement: Statement, group: EventGroupRequest): Output {
    if ("path" in group) {
      const type = this.#typeOf(group.path.split(".")[0]);
      const { group: sql } = sourceAt(this.#types, group.path, statement);
      return {
        as: group.as,
        sql: selected(type, sql),
        read(cell) {
          if (cell === null) return null;
          if (type !== "json") return scalarOf(type, cell);
          const value = jsonOf(cell);
          return isJsonObject(value) ? null : value;
        },
      };
    }
    const time = `toUnixTimestamp64Milli(${this.#time})`;
    const origin = statement.bind("Int64", group.origin.getTime());
    const every = statement.bind("Int64", group.everyMs);
    return {
      as: group.as,
      sql: `${time} - positiveModulo(${time} - ${origin}, ${every})`,
      read: asDate,
    };
  }

  #measure(statement: Statement, measure: EventMeasureRequest): Output {
    const { as, op } = measure;
    if (op === "count") return { as, sql: "count()", read: asNumber };
    const source = sourceAt(this.#types, measure.path, statement);
    if (this.#typeOf(measure.path.split(".")[0]) === "date") {
      const sql = selected("date", `${op}OrNull(${source.as("date")})`);
      return { as, sql, read: asDate };
    }
    const figure = `${op}OrNull(${source.as("number")})`;
    const sql = op === "sum" ? `ifNull(${figure}, 0)` : figure;
    return { as, sql, read: asNumber };
  }

  async purge(selection: EventSelection): Promise<void> {
    await this.#change(selection, () => "DELETE");
  }

  async rewrite(
    selection: EventSelection,
    set: Readonly<Record<string, EventValue>>,
  ): Promise<void> {
    await this.#change(selection, (statement) => {
      const assignments = Object.entries(set).map(([field, value]) => {
        const type = this.#typeOf(field);
        const stored = storedOf(type, value);
        return `${columnOf(field)} = ${statement.bind(`Nullable(${SQL_TYPES[type]})`, stored)}`;
      });
      return `UPDATE ${assignments.join(", ")}`;
    });
  }

  /**
   * Changes every copy of the matching events. When copies differ, reads show
   * one and the filter may miss the others, which would then take its place.
   */
  async #change(
    selection: EventSelection,
    commandOf: (statement: Statement) => string,
  ): Promise<void> {
    const probe = new Statement();
    const [found] = await this.#connection.rows(
      `SELECT 1 FROM ${this.#table} WHERE ${this.#where(probe, selection)} LIMIT 1`,
      probe,
    );
    if (!found) return;
    const missed = await this.#copiesMissedBy(selection);
    const statement = new Statement();
    const command = commandOf(statement);
    const matches = [
      this.#whereFilter(statement, selection),
      ...(missed.length > 0
        ? [`${ID_COLUMN} IN ${statement.bind("Array(String)", missed)}`]
        : []),
    ].join(" OR ");
    await this.#connection.mutate(
      this.#name,
      `${command} WHERE ${this.#whereKey(statement, selection)} AND (${matches})`,
      statement,
    );
  }

  /** The events that match the filter and have a copy that does not. */
  async #copiesMissedBy(selection: EventSelection): Promise<string[]> {
    if (selection.filter.length === 0) return [];
    const statement = new Statement();
    const key = this.#whereKey(statement, selection);
    const filter = this.#whereFilter(statement, selection);
    const rows = await this.#connection.rows(
      `SELECT DISTINCT ${ID_COLUMN} FROM ${this.#table}
      WHERE ${key} AND ${not(filter)} AND ${ID_COLUMN} IN (
        SELECT ${ID_COLUMN} FROM ${this.#table} FINAL WHERE ${key} AND ${filter}
      )`,
      statement,
    );
    return rows.map(([id]) => String(id));
  }

  async listTenants(): Promise<string[]> {
    const rows = await this.#connection.rows(
      `SELECT DISTINCT ${TENANT_COLUMN} FROM ${this.#table}`,
    );
    return rows.map(([tenantId]) => String(tenantId));
  }

  #typeOf(field: string): EventFieldType {
    const type = this.#types.get(field);
    if (!type) throw new Error(`${this.#name} has no field ${field}`);
    return type;
  }

  /** The workspace and the dates of a selection, which every copy shares. */
  #whereKey(
    statement: Statement,
    { tenantId = "", from, to }: EventSelection,
  ): string {
    return allOf([
      `${TENANT_COLUMN} = ${statement.bind("String", identityOf(tenantId))}`,
      ...(from ? [`${this.#time} >= ${this.#date(statement, from)}`] : []),
      ...(to ? [`${this.#time} < ${this.#date(statement, to)}`] : []),
    ]);
  }

  #whereFilter(statement: Statement, { filter }: EventSelection): string {
    return allOf(
      filter.map((condition) =>
        conditionSql(this.#types, condition, statement),
      ),
    );
  }

  #where(
    statement: Statement,
    selection: EventSelection,
    start?: Required<Pick<EventPageRequest, "after" | "sort">>,
  ): string {
    return allOf([
      this.#whereKey(statement, selection),
      ...(start ? [this.#whereAfter(statement, start)] : []),
      this.#whereFilter(statement, selection),
    ]);
  }

  #whereAfter(
    statement: Statement,
    { after, sort }: Required<Pick<EventPageRequest, "after" | "sort">>,
  ): string {
    const past = sort.direction === "asc" ? ">" : "<";
    const time = this.#date(statement, after.time);
    const id = statement.bind("String", after.id);
    return allOf([
      `${this.#time} ${past}= ${time}`,
      `(${this.#time}, ${ID_COLUMN}) ${past} (${time}, ${id})`,
    ]);
  }

  #date(statement: Statement, date: Date): string {
    return statement.bind(SQL_TYPES.date, operandOf(date));
  }
}
