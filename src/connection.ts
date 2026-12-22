import {
  type ClickHouseClient,
  ClickHouseError,
  ClickHouseLogLevel,
  type ClickHouseSettings,
  createClient,
} from "@clickhouse/client";
import { Readable } from "node:stream";
import { finished } from "node:stream/promises";
import { setTimeout as sleep } from "node:timers/promises";

import { DEFAULT_DATABASE, DEFAULT_URL, type Options } from "./config";
import { type Bindable, identifier, Statement } from "./statement";

/**
 * An insert holds a connection until ClickHouse flushes it, up to 200 ms, and
 * each stream may run two. With the 10 connections of the driver, five busy
 * streams would keep every read waiting.
 */
const MAX_CONNECTIONS = 100;

export const ANY_PARTITIONS: ClickHouseSettings = {
  max_partitions_per_insert_block: "0",
};

const FIRST_POLL_MS = 10;
const SLOWEST_POLL_MS = 1000;

type Cell = string | number | boolean | null;

/** A row as `JSONCompactEachRow` gives it: the selected values in order. */
export type Row = Cell[];

export type NewRow = Readonly<Record<string, Bindable>>;

export class Connection {
  readonly #client: ClickHouseClient;
  readonly #database: string;

  private constructor(client: ClickHouseClient, database: string) {
    this.#client = client;
    this.#database = database;
  }

  /** Connects, and creates the database when it is missing. */
  static async open({
    url = DEFAULT_URL,
    username,
    password,
    database = DEFAULT_DATABASE,
  }: Options = {}): Promise<Connection> {
    const client = createClient({
      url,
      username,
      password,
      application: "@antelopejs/clickhouse",
      max_open_connections: MAX_CONNECTIONS,
      use_multipart_params: true,
      log: { level: ClickHouseLogLevel.OFF },
      clickhouse_settings: {
        do_not_merge_across_partitions_select_final: 1,
        join_use_nulls: 0,
        output_format_json_quote_64bit_integers: 0,
      },
    });
    const connection = new Connection(client, database);
    try {
      await connection.#createDatabase();
      await connection.#requireSightOfMutations();
    } catch (failure) {
      await client.close();
      throw failure;
    }
    return connection;
  }

  async #createDatabase(): Promise<void> {
    const statement = new Statement();
    const name = statement.bind("String", this.#database);
    const [found] = await this.rows(
      `SELECT count() FROM system.databases WHERE name = ${name}`,
      statement,
    );
    if (found[0] === 0) {
      await this.run(
        `CREATE DATABASE IF NOT EXISTS ${identifier(this.#database)}`,
      );
    }
  }

  /** Fails for a user who could not see a purge or a rewrite end. */
  async #requireSightOfMutations(): Promise<void> {
    await this.rows("SELECT 1 FROM system.mutations LIMIT 0");
  }

  table(name: string): string {
    return `${identifier(this.#database)}.${identifier(name)}`;
  }

  whereTable(statement: Statement, name: string, column = "table"): string {
    return `database = ${statement.bind("String", this.#database)} AND ${column} = ${statement.bind("String", name)}`;
  }

  async rows(
    query: string,
    { params, queryId }: Statement = new Statement(),
    settings: ClickHouseSettings = {},
  ): Promise<Row[]> {
    const result = await this.#client.query({
      query,
      query_id: queryId,
      query_params: params,
      format: "JSONCompactEachRow",
      clickhouse_settings: settings,
    });
    return await result.json<Row>();
  }

  async run(
    query: string,
    statement?: Statement,
    settings?: ClickHouseSettings,
  ): Promise<void> {
    await this.rows(query, statement, settings);
  }

  /**
   * Resolves once ClickHouse stored the rows. A `shared` flush writes them with
   * the inserts that reach the server meanwhile, and one refused row fails all
   * of those. Rows flushed `alone` cost ClickHouse a part of their own.
   */
  async insert(
    name: string,
    values: readonly NewRow[],
    flush: "shared" | "alone",
  ): Promise<void> {
    await this.#client.insert({
      table: this.table(name),
      values,
      format: "JSONEachRow",
      clickhouse_settings: {
        async_insert: flush === "shared" ? 1 : 0,
        wait_for_async_insert: 1,
        input_format_skip_unknown_fields: 0,
        ...ANY_PARTITIONS,
      },
    });
  }

  /**
   * Runs an `INSERT ... SELECT` that finds these rows in the `input` table
   * function.
   */
  async insertThrough(
    query: string,
    { params, queryId }: Statement,
    rows: readonly NewRow[],
  ): Promise<void> {
    const { stream } = await this.#client.exec({
      query: `${query} FORMAT JSONEachRow`,
      query_id: queryId,
      query_params: params,
      values: Readable.from(rows.map((row) => `${JSON.stringify(row)}\n`)),
      clickhouse_settings: {
        input_format_skip_unknown_fields: 0,
        ...ANY_PARTITIONS,
      },
    });
    await finished(stream.resume());
  }

  /**
   * Whether an insert of no row succeeds now. It fails on a table that is gone,
   * read-only or has too many parts, where the rows of an insert are not at fault.
   */
  async takesInserts(name: string): Promise<boolean> {
    const table = this.table(name);
    return this.run(`INSERT INTO ${table} SELECT * FROM ${table} LIMIT 0`).then(
      () => true,
      () => false,
    );
  }

  /**
   * Runs an `ALTER TABLE ... UPDATE` or `DELETE` and resolves once every part
   * holds its result. The wait is a poll: `mutations_sync` would hold one
   * request, which the driver gives up after `request_timeout`.
   *
   * @param onSent Called unless ClickHouse refused the mutation
   */
  async mutate(
    name: string,
    command: string,
    statement: Statement,
    onSent?: () => void,
  ): Promise<void> {
    try {
      await this.run(`ALTER TABLE ${this.table(name)} ${command}`, statement, {
        mutations_sync: "0",
      });
    } catch (failure) {
      if (!(failure instanceof ClickHouseError)) onSent?.();
      throw failure;
    }
    onSent?.();
    let pending = await this.#unfinished(name);
    const awaited = new Set(pending.map(({ id }) => id));
    for (
      let pause = FIRST_POLL_MS;
      pending.length > 0;
      pause = Math.min(pause * 2, SLOWEST_POLL_MS)
    ) {
      const failed = pending.find(({ failure }) => failure !== "");
      if (failed) {
        throw new Error(
          `ClickHouse cannot apply mutation ${failed.id} of ${name}: ${failed.failure}`,
        );
      }
      await sleep(pause);
      const unfinished = await this.#unfinished(name);
      pending = unfinished.filter(({ id }) => awaited.has(id));
    }
  }

  async #unfinished(name: string): Promise<{ id: string; failure: string }[]> {
    const statement = new Statement();
    const rows = await this.rows(
      `SELECT mutation_id, latest_fail_reason FROM system.mutations WHERE ${this.whereTable(statement, name)} AND NOT is_done`,
      statement,
    );
    return rows.map(([id, failure]) => ({
      id: String(id),
      failure: String(failure),
    }));
  }

  async close(): Promise<void> {
    await this.#client.close();
  }
}
