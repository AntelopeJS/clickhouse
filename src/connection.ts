import {
  type ClickHouseClient,
  ClickHouseLogLevel,
  type ClickHouseSettings,
  createClient,
} from "@clickhouse/client";
import { Readable } from "node:stream";
import { finished } from "node:stream/promises";

import { DEFAULT_DATABASE, DEFAULT_URL, type Options } from "./config";
import { type Command, MutationQueue } from "./mutation-queue";
import { type Bindable, identifier, Statement } from "./statement";
import { createTurns } from "./turns";

/**
 * An insert holds a connection until ClickHouse flushes it, up to 200 ms, and
 * each stream may run two. With the 10 connections of the driver, five busy
 * streams would keep every read waiting.
 */
const MAX_CONNECTIONS = 100;
const MAX_CHECKS = 8;

/**
 * ClickHouse refuses a form field over 131,072 bytes. The text of a query is
 * one, with the format that the driver adds.
 */
const MAX_FIELD_BYTES = 131_000;

export const ANY_PARTITIONS: ClickHouseSettings = {
  max_partitions_per_insert_block: "0",
};

/** Raises the limits of ClickHouse to a query of this length. */
function roomFor(bytes: number): ClickHouseSettings {
  const most = String(2 * bytes);
  return { max_query_size: most, max_ast_elements: most };
}

type Cell = string | number | boolean | null;

/** A row as `JSONCompactEachRow` gives it: the selected values in order. */
export type Row = Cell[];

export type NewRow = Readonly<Record<string, Bindable>>;

export class Connection {
  readonly #client: ClickHouseClient;
  readonly #database: string;
  readonly #mutations = new Map<string, MutationQueue>();
  readonly #inCheckTurn = createTurns(MAX_CHECKS);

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
    const bytes = Buffer.byteLength(query);
    const isField = bytes <= MAX_FIELD_BYTES;
    const result = await this.#client.query({
      query,
      query_id: queryId,
      query_params: params,
      use_multipart_params: isField,
      format: "JSONCompactEachRow",
      clickhouse_settings: isField
        ? settings
        : { ...settings, ...roomFor(bytes) },
    });
    return await result.json<Row>();
  }

  /**
   * Runs a query that a purge or a rewrite makes before it changes anything. Of
   * thousands made at once, only a few run, which leaves the connections to the
   * appends and the reads.
   */
  check(query: string, statement: Statement): Promise<Row[]> {
    return this.#inCheckTurn(() => this.rows(query, statement));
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
   * Runs an `UPDATE` or a `DELETE` on a table and resolves once every part holds
   * its result.
   *
   * @param onSent Called unless ClickHouse refused the command
   */
  async mutate(
    name: string,
    command: Command,
    onSent?: () => void,
  ): Promise<void> {
    let mutations = this.#mutations.get(name);
    if (!mutations) {
      mutations = new MutationQueue(this, name);
      this.#mutations.set(name, mutations);
    }
    await mutations.run(command, onSent);
  }

  async close(): Promise<void> {
    await this.#client.close();
  }
}
