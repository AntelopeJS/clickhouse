import {
  type ClickHouseClient,
  ClickHouseLogLevel,
  type ClickHouseSettings,
  createClient,
} from "@clickhouse/client";
import { setTimeout as sleep } from "node:timers/promises";

import { DEFAULT_DATABASE, DEFAULT_URL, type Options } from "./config";
import { type Bindable, identifier, Statement } from "./statement";

/**
 * An append holds a connection until ClickHouse flushes its batch, up to 200 ms.
 * With the 10 connections of the driver, a process appends about 50 times a second.
 */
const MAX_CONNECTIONS = 100;

const FIRST_POLL_MS = 10;
const SLOWEST_POLL_MS = 1000;

type Cell = string | number | boolean | null;

/** A row as `JSONCompactEachRow` gives it: the selected values in order. */
export type Row = Cell[];

/** The database of the module, and how statements reach it. */
export class Connection {
  readonly #client: ClickHouseClient;
  readonly #database: string;

  private constructor(client: ClickHouseClient, database: string) {
    this.#client = client;
    this.#database = database;
  }

  /**
   * Connects, and creates the database when it is missing. Refuses a user who
   * could not follow a purge or a rewrite in `system.mutations`.
   */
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
        output_format_json_quote_64bit_integers: 0,
      },
    });
    const connection = new Connection(client, database);
    try {
      await connection.#createDatabase();
      await connection.#unfinished("");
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

  /** The full name of a table in SQL. */
  table(name: string): string {
    return `${identifier(this.#database)}.${identifier(name)}`;
  }

  /** The rows of a table in a `system` table, which names it by two columns. */
  isTable(statement: Statement, name: string, column = "table"): string {
    return `database = ${statement.bind("String", this.#database)} AND ${column} = ${statement.bind("String", name)}`;
  }

  async rows(
    query: string,
    { params }: Statement = new Statement(),
    settings: ClickHouseSettings = {},
  ): Promise<Row[]> {
    const result = await this.#client.query({
      query,
      query_params: params,
      format: "JSONCompactEachRow",
      clickhouse_settings: settings,
    });
    return await result.json<Row>();
  }

  /** Runs a statement that returns nothing. */
  async run(
    query: string,
    statement?: Statement,
    settings?: ClickHouseSettings,
  ): Promise<void> {
    await this.rows(query, statement, settings);
  }

  /** Resolves once ClickHouse stored the rows, batched with those of other calls. */
  async insert(
    name: string,
    values: readonly Record<string, Bindable>[],
  ): Promise<void> {
    await this.#client.insert({
      table: this.table(name),
      values,
      format: "JSONEachRow",
      clickhouse_settings: {
        async_insert: 1,
        wait_for_async_insert: 1,
        input_format_skip_unknown_fields: 0,
        max_partitions_per_insert_block: "0",
      },
    });
  }

  /**
   * Runs an `ALTER TABLE ... UPDATE` or `DELETE` and resolves once every part
   * holds its result. The wait is a poll: `mutations_sync` would hold one
   * request, which the driver gives up after `request_timeout`.
   */
  async mutate(
    name: string,
    command: string,
    statement: Statement,
  ): Promise<void> {
    await this.run(`ALTER TABLE ${this.table(name)} ${command}`, statement, {
      mutations_sync: "0",
    });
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
      `SELECT mutation_id, latest_fail_reason FROM system.mutations WHERE ${this.isTable(statement, name)} AND NOT is_done`,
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
