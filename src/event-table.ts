import type {
  EventAggregateRequest,
  EventAggregateRow,
  EventCondition,
  EventFieldType,
  EventGroupRequest,
  EventMeasureRequest,
  EventNewestRequest,
  EventPageRequest,
  EventPartition,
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
import { type Output, rowOf, scalarOutput, selectedList } from "./outputs";
import { pickedFrom } from "./picked";
import type { Turn } from "./shared-turns";
import { type Bindable, Statement } from "./statement";

const DEPTH_GROWTH = 4;

export type DateRange = Omit<EventSelection, "filter">;

interface RowFilter {
  /** SQL that is true for the rows to change, else 0 or `NULL`. */
  sql: (statement: Statement) => string;
  /** Whether it matches every copy of an event or none. */
  isSameForCopies: boolean;
}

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
  readonly #table: string;
  readonly #time: string;
  /** SQL for the date and the `_id` of an event, which only its copies share. */
  readonly #event: string;
  readonly types: FieldTypes;

  constructor(connection: Connection, schema: EventStreamSchema) {
    this.#connection = connection;
    this.#inserts = new InsertQueue(connection, schema.name);
    this.#name = schema.name;
    this.#timeField = schema.timeField;
    this.types = new Map([
      [ID_COLUMN, "string"],
      ...Object.entries(schema.fields).map(
        ([field, { type }]) => [field, type] as const,
      ),
    ]);
    this.#table = connection.table(schema.name);
    this.#time = columnOf(schema.timeField);
    this.#event = `concat(toString(${selected("date", this.#time)}), ' ', ${ID_COLUMN})`;
  }

  async append(
    { tenantId = "" }: EventPartition,
    events: readonly StoredEvent[],
  ): Promise<void> {
    const rows = events.map(({ _id, ...fields }) => {
      const cells = Object.entries(fields).map(([field, value]) => {
        const stored = storedOf(this.typeAt(field), value);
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
    if (selection.filter.length === 0 && page.offset === 0) {
      return this.#firstPage(selection, page);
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
   * Reads a page with no filter and no offset in one statement. Every copy of
   * an event has its key, so rows within reach always leave an event to return,
   * and an empty result is an empty page. That takes one snapshot for both reads
   * of the table: a purge between them could remove all the rows within reach.
   */
  async #firstPage(
    selection: EventSelection,
    page: EventPageRequest,
  ): Promise<StoredEvent[]> {
    const { columns, eventOf } = this.#eventOutput(page.fields);
    const within = page.sort.direction === "asc" ? "<=" : ">=";
    for (let depth = page.limit; ; depth *= DEPTH_GROWTH) {
      const statement = new Statement();
      const rows = await this.#connection.rows(
        `WITH (${this.#reachSql(statement, selection, page, depth)}) AS _reach
        SELECT ${columns}, _reach.1 FROM ${this.#table} FINAL
        WHERE ${this.#time} ${within} _reach.2 AND ${this.#pageSql(statement, selection, page).found}`,
        statement,
        { enable_shared_storage_snapshot_in_query: 1 },
      );
      const isWhole =
        rows.length === 0 ||
        rows.length === page.limit ||
        Number(rows[0].at(-1)) < depth;
      if (isWhole) return rows.map(eventOf);
    }
  }

  /** Narrows a selection to what its first `depth` rows in time order span. */
  async #reach(
    selection: EventSelection,
    page: EventPageRequest,
    depth: number,
  ): Promise<{ rows: number; within?: EventSelection }> {
    const statement = new Statement();
    const [[rows, last]] = await this.#connection.rows(
      `SELECT _rows, ${selected("date", "_last")}
      FROM (${this.#reachSql(statement, selection, page, depth)})`,
      statement,
    );
    if (rows === 0) return { rows };
    const time = Number(last);
    return {
      rows: Number(rows),
      within:
        page.sort.direction === "asc"
          ? { ...selection, to: new Date(time + 1) }
          : { ...selection, from: new Date(time) },
    };
  }

  /**
   * Selects how many the first `depth` rows in time order are, and the date of
   * the last. ClickHouse reads them without `FINAL`, straight from the sort key,
   * and stops there, where `FINAL` would read the whole selection.
   */
  #reachSql(
    statement: Statement,
    selection: EventSelection,
    { after, sort }: EventPageRequest,
    depth: number,
  ): string {
    const last = sort.direction === "asc" ? "max" : "min";
    return `SELECT count() AS _rows, ${last}(_at) AS _last FROM (
      SELECT ${this.#time} AS _at FROM ${this.#table}
      WHERE ${this.#where(statement, selection, after && { after, sort })}
      ORDER BY ${this.#orderBy(selection, sort.direction, [`${this.#time} ${sort.direction}`])}
      LIMIT ${statement.bind("UInt64", depth)}
    )`;
  }

  async #page(
    selection: EventSelection,
    page: EventPageRequest,
  ): Promise<StoredEvent[]> {
    const statement = new Statement();
    return this.#eventsFound(statement, selection, {
      ...this.#pageSql(statement, selection, page),
      fields: page.fields,
    });
  }

  /** The end of a query for a page, from its conditions on, and its order. */
  #pageSql(
    statement: Statement,
    selection: EventSelection,
    { sort, after, offset, limit }: EventPageRequest,
  ) {
    const nulls = sort.direction === "asc" ? "FIRST" : "LAST";
    const order = this.#orderBy(
      selection,
      sort.direction,
      [...new Set([sort.field, this.#timeField, ID_COLUMN])].map(
        (field) => `${columnOf(field)} ${sort.direction} NULLS ${nulls}`,
      ),
    );
    const found = `${this.#where(statement, selection, after && { after, sort })}
      ORDER BY ${order}
      LIMIT ${statement.bind("UInt64", limit)} OFFSET ${statement.bind("UInt64", offset)}`;
    return { found, order };
  }

  /** Reads the newest events of each value in one pass over the selection. */
  async readNewestOfEach(
    selection: EventSelection,
    { field, values, limit, fields }: EventNewestRequest,
  ): Promise<StoredEvent[]> {
    const statement = new Statement();
    const filled = values.filter((value) => value !== null);
    const oneOf: EventCondition[] = [{ field, op: "in", value: filled }];
    if (filled.length < values.length) {
      oneOf.push({ field, op: "eq", value: null });
    }
    const filter = [...selection.filter, { any: oneOf }];
    const order = this.#orderBy(selection, "desc", [
      `${this.#time} DESC`,
      `${ID_COLUMN} DESC`,
    ]);
    const found = `${this.#where(statement, { ...selection, filter })}
      ORDER BY ${order}
      LIMIT ${statement.bind("UInt64", limit)} BY ${columnOf(field)}`;
    return this.#eventsFound(statement, selection, { found, order, fields });
  }

  /**
   * Reads the columns of the events that `found` picks, the end of a query from
   * its conditions on. Picking them first spares the other columns of the rest.
   */
  async #eventsFound(
    statement: Statement,
    range: DateRange,
    {
      found,
      order,
      fields,
    }: { found: string; order: string; fields?: readonly string[] },
  ): Promise<StoredEvent[]> {
    const { columns, eventOf } = this.#eventOutput(fields);
    const rows = await this.#connection.rows(
      `SELECT ${columns}
      FROM ${this.#table} FINAL
      WHERE ${this.#whereKey(statement, range)} AND (${this.#time}, ${ID_COLUMN}) IN (
        SELECT ${this.#time}, ${ID_COLUMN} FROM ${this.#table} FINAL WHERE ${found}
      )
      ORDER BY ${order}`,
      statement,
    );
    return rows.map(eventOf);
  }

  /** What to select for some fields, and the event in the row it gives. */
  #eventOutput(fields?: readonly string[]) {
    const paths = (fields ?? [...this.types.keys()]).map((path) =>
      path.split("."),
    );
    const roots = [
      ...Map.groupBy([[this.#timeField], ...paths], ([root]) => root),
    ].filter(([root]) => root !== ID_COLUMN);
    const columns = [
      ID_COLUMN,
      ...roots.map(([root]) => selected(this.typeAt(root), columnOf(root))),
    ].join(", ");
    const eventOf = ([id, ...cells]: Row): StoredEvent => {
      const event: StoredEvent = { _id: String(id) };
      roots.forEach(([root, wanted], index) => {
        const cell = cells[index];
        if (cell === null) return;
        const type = this.typeAt(root);
        const below = wanted.map(([, ...keys]) => keys);
        const value =
          type === "json"
            ? pickedFrom(jsonOf(cell), below)
            : scalarOf(type, cell);
        if (value !== null) event[root] = value;
      });
      return event;
    };
    return { columns, eventOf };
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
      `SELECT ${selectedList(outputs)}
      FROM ${this.#table} FINAL
      WHERE ${this.#where(statement, selection)}
      ${by && `GROUP BY ${by}`}`,
      statement,
    );
    return rows.map((row) => rowOf(outputs, row));
  }

  #group(statement: Statement, group: EventGroupRequest): Output {
    if ("path" in group) {
      const type = this.typeAt(group.path);
      const { group: sql } = sourceAt(this.types, group.path, statement);
      return scalarOutput(group.as, type, sql);
    }
    return {
      as: group.as,
      sql: this.bucketStart(statement, group),
      read: (cell) => (cell === null ? null : new Date(Number(cell))),
    };
  }

  /** The start of the bucket an event falls in, in milliseconds. */
  bucketStart(
    statement: Statement,
    { everyMs, origin }: { everyMs: number; origin: Date },
  ): string {
    const time = selected("date", this.#time);
    const first = statement.bind("Int64", origin.getTime());
    const every = statement.bind("Int64", everyMs);
    return `${time} - positiveModulo(${time} - ${first}, ${every})`;
  }

  #measure(statement: Statement, measure: EventMeasureRequest): Output {
    const { as, op } = measure;
    if (op === "count") return scalarOutput(as, "number", "count()");
    const source = sourceAt(this.types, measure.path, statement);
    if (this.typeAt(measure.path) === "date") {
      return scalarOutput(as, "date", `${op}OrNull(${source.as("date")})`);
    }
    const figure = `${op}OrNull(${source.as("number")})`;
    const sql = op === "sum" ? `ifNull(${figure}, 0)` : figure;
    return scalarOutput(as, "number", sql);
  }

  /** Whether a purge of the selection would delete something now. */
  matches(selection: EventSelection): Promise<boolean> {
    return this.#isMatched(selection, this.#filterOf(selection));
  }

  async purge(selection: EventSelection, turn?: Turn): Promise<void> {
    const filter = this.#filterOf(selection);
    await this.#change(selection, filter, () => "DELETE", turn);
  }

  async purgeWhere(
    range: DateRange,
    sql: RowFilter["sql"],
    turn: Turn,
  ): Promise<void> {
    const filter = { sql, isSameForCopies: false };
    await this.#change(range, filter, () => "DELETE", turn);
  }

  async rewrite(
    selection: EventSelection,
    set: Readonly<Record<string, EventValue>>,
    turn?: Turn,
  ): Promise<void> {
    const commandOf = (statement: Statement) => {
      const assignments = Object.entries(set).map(([field, value]) => {
        const type = this.typeAt(field);
        const stored = storedOf(type, value);
        return `${columnOf(field)} = ${statement.bind(`Nullable(${SQL_TYPES[type]})`, stored)}`;
      });
      return `UPDATE ${assignments.join(", ")}`;
    };
    await this.#change(selection, this.#filterOf(selection), commandOf, turn);
  }

  async #isMatched(
    range: DateRange,
    filter: RowFilter | undefined,
  ): Promise<boolean> {
    const probe = new Statement();
    const [found] = await this.#connection.check(
      `SELECT 1 FROM ${this.#table} WHERE ${allOf([this.#whereKey(probe, range), ...(filter ? [filter.sql(probe)] : [])])} LIMIT 1`,
      probe,
    );
    return Boolean(found);
  }

  /**
   * Changes every copy of the matching events. When copies differ, reads show
   * one and the filter may miss the others, which would then take its place.
   */
  async #change(
    range: DateRange,
    filter: RowFilter | undefined,
    commandOf: (statement: Statement) => string,
    turn: Turn | undefined,
  ): Promise<void> {
    if (!(await this.#isMatched(range, filter))) return;
    const missed =
      filter && !filter.isSameForCopies
        ? await this.#copiesMissedBy(range, filter)
        : [];
    await this.#connection.mutate(
      this.#name,
      (statement) => {
        const command = commandOf(statement);
        const matches = [
          filter?.sql(statement) ?? "1",
          ...statement
            .bindLists("String", missed)
            .map((events) => `${this.#event} IN ${events}`),
        ].join(" OR ");
        const where = [
          this.#whereKey(statement, range),
          `(${matches})`,
          ...(turn ? [turn.holds(statement)] : []),
        ].join(" AND ");
        return `${command} WHERE ${where}`;
      },
      () => {
        if (turn) turn.isTouched = true;
      },
    );
  }

  /** The events that match the filter and have a copy that does not. */
  async #copiesMissedBy(
    range: DateRange,
    { sql }: RowFilter,
  ): Promise<string[]> {
    const statement = new Statement();
    const key = this.#whereKey(statement, range);
    const matches = sql(statement);
    const rows = await this.#connection.check(
      `SELECT DISTINCT ${this.#event} FROM ${this.#table}
      WHERE ${key} AND ${not(matches)} AND (${this.#time}, ${ID_COLUMN}) IN (
        SELECT ${this.#time}, ${ID_COLUMN} FROM ${this.#table} FINAL WHERE ${key} AND ${matches}
      )`,
      statement,
    );
    return rows.map(([event]) => String(event));
  }

  async oldest(range: DateRange): Promise<Date | undefined> {
    const statement = new Statement();
    const [found] = await this.#connection.rows(
      `SELECT ${selected("date", this.#time)} FROM ${this.#table}
      WHERE ${this.#whereKey(statement, range)}
      ORDER BY ${this.#orderBy(range, "asc", [this.#time])} LIMIT 1`,
      statement,
    );
    return found && new Date(Number(found[0]));
  }

  /** What follows `FROM` to read each event of a range once. */
  eventsIn(statement: Statement, range: DateRange): string {
    return `${this.#table} FINAL WHERE ${this.#whereKey(statement, range)}`;
  }

  async listTenants(): Promise<string[]> {
    const rows = await this.#connection.rows(
      `SELECT DISTINCT ${TENANT_COLUMN} FROM ${this.#table}`,
    );
    return rows.map(([tenantId]) => String(tenantId));
  }

  typeAt(path: string): EventFieldType {
    const [field] = path.split(".");
    const type = this.types.get(field);
    if (!type) throw new Error(`${this.#name} has no field ${field}`);
    return type;
  }

  /** The workspace and the dates of a selection, which every copy shares. */
  #whereKey(
    statement: Statement,
    { tenantId = "", from, to }: DateRange,
  ): string {
    return allOf([
      `${TENANT_COLUMN} = ${statement.bind("String", identityOf(tenantId))}`,
      ...(from ? [`${this.#time} >= ${this.#date(statement, from)}`] : []),
      ...(to ? [`${this.#time} < ${this.#date(statement, to)}`] : []),
    ]);
  }

  #whereFilter(statement: Statement, { filter }: EventSelection): string {
    return allOf(
      filter.map((condition) => conditionSql(this.types, condition, statement)),
    );
  }

  #filterOf(selection: EventSelection): RowFilter | undefined {
    if (selection.filter.length === 0) return undefined;
    return {
      sql: (statement) => this.#whereFilter(statement, selection),
      isSameForCopies: this.#areOnKey(selection.filter),
    };
  }

  #areOnKey(conditions: readonly EventCondition[]): boolean {
    return conditions.every((condition) => {
      if ("any" in condition) return this.#areOnKey(condition.any);
      if ("all" in condition) return this.#areOnKey(condition.all);
      return [ID_COLUMN, this.#timeField].includes(condition.field);
    });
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

  /**
   * The `ORDER BY` of a range. For the empty workspace, that of a whole project,
   * ClickHouse follows the sort key only when the sort names the workspace too.
   * Other workspaces would pay to compare a column that never differs.
   */
  #orderBy(
    { tenantId = "" }: DateRange,
    direction: EventPageRequest["sort"]["direction"],
    terms: readonly string[],
  ): string {
    const workspace = tenantId ? [] : [`${TENANT_COLUMN} ${direction}`];
    return [...workspace, ...terms].join(", ");
  }

  #date(statement: Statement, date: Date): string {
    return statement.bind(SQL_TYPES.date, operandOf(date));
  }
}
