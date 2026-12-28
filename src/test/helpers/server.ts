import { randomUUID } from "node:crypto";

import type { Options } from "../../config";
import { Connection, type Row } from "../../connection";
import { Statement } from "../../statement";

/** The server the module under test uses, past the event store. */
export class Server {
  private constructor(private readonly connection: Connection) {}

  static options(): Options {
    return {
      url: process.env.CLICKHOUSE_TEST_URL,
      username: process.env.CLICKHOUSE_TEST_USERNAME,
      password: process.env.CLICKHOUSE_TEST_PASSWORD,
      database: process.env.CLICKHOUSE_TEST_DATABASE,
    };
  }

  static async connect(): Promise<Server> {
    return new Server(await Connection.open(Server.options()));
  }

  async rows(query: string): Promise<Row[]> {
    return await this.connection.rows(query);
  }

  async run(query: string): Promise<void> {
    await this.connection.run(query);
  }

  table(stream: string): string {
    return this.connection.table(stream);
  }

  async storedRows(stream: string): Promise<number> {
    const [[count]] = await this.rows(
      `SELECT count() FROM ${this.table(stream)}`,
    );
    return Number(count);
  }

  /** How many inserts into a table succeeded. */
  async inserts(stream: string): Promise<number> {
    return this.finished("Insert", stream);
  }

  /** How many inserts into a table ClickHouse gathered with others. */
  async asyncInserts(stream: string): Promise<number> {
    const statement = new Statement();
    const name = statement.bind("String", stream);
    await this.run("SYSTEM FLUSH LOGS");
    const [[count]] = await this.connection.rows(
      `SELECT count() FROM system.asynchronous_insert_log WHERE table = ${name}`,
      statement,
    );
    return Number(count);
  }

  /** How many reads of a table succeeded. */
  async selects(stream: string): Promise<number> {
    return this.finished("Select", stream);
  }

  private async finished(
    kind: "Insert" | "Select",
    stream: string,
  ): Promise<number> {
    const statement = new Statement();
    const text = statement.bind("String", `%${stream}%`);
    const ofKind = statement.bind("String", kind);
    await this.run("SYSTEM FLUSH LOGS");
    const [[count]] = await this.connection.rows(
      `SELECT count() FROM system.query_log
      WHERE type = 'QueryFinish' AND query_kind = ${ofKind} AND query LIKE ${text}
        AND NOT has(tables, 'system.query_log')`,
      statement,
    );
    return Number(count);
  }

  /** Stops the merges of a table, which leaves mutations running. */
  async keepCopiesApart(stream: string): Promise<void> {
    await this.run(
      `ALTER TABLE ${this.table(stream)} MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 1`,
    );
  }

  async mergeAll(stream: string): Promise<void> {
    await this.run(`OPTIMIZE TABLE ${this.table(stream)} FINAL`);
  }

  /** Makes every instance that now changes a stream look dead. */
  async ageTurns(stream: string): Promise<void> {
    await this.run(
      `ALTER TABLE ${this.table(`${stream}._turns`)}
      UPDATE at = at - toIntervalMinute(1) WHERE 1 SETTINGS mutations_sync = 1`,
    );
  }

  /** How many changes of a stream are written down, for another to finish. */
  async changesWrittenDown(stream: string): Promise<number> {
    const [[count]] = await this.rows(
      `SELECT countIf(change != '') FROM ${this.table(`${stream}._turns`)}`,
    );
    return Number(count);
  }

  async createStatement(stream: string): Promise<string> {
    const [[text]] = await this.rows(`SHOW CREATE TABLE ${this.table(stream)}`);
    return String(text);
  }

  /** What the last query on a table read, from the log of the server. */
  async lastRead(stream: string): Promise<{ rows: number; ms: number }> {
    const statement = new Statement();
    const text = statement.bind("String", `%${stream}%`);
    await this.run("SYSTEM FLUSH LOGS");
    const [[rows, ms]] = await this.connection.rows(
      `SELECT read_rows, query_duration_ms FROM system.query_log
      WHERE type = 'QueryFinish' AND query_kind = 'Select' AND query LIKE ${text}
      ORDER BY event_time_microseconds DESC LIMIT 1`,
      statement,
    );
    return { rows: Number(rows), ms: Number(ms) };
  }

  /** The rows that the heaviest query on a table read, from the log of the server. */
  async mostRead(stream: string): Promise<number> {
    const statement = new Statement();
    const text = statement.bind("String", `%${stream}%`);
    await this.run("SYSTEM FLUSH LOGS");
    const [[rows]] = await this.connection.rows(
      `SELECT max(read_rows) FROM system.query_log
      WHERE type = 'QueryFinish' AND query_kind = 'Select' AND query LIKE ${text}`,
      statement,
    );
    return Number(rows);
  }

  async close(): Promise<void> {
    await this.connection.close();
  }
}

export const newWorkspace = (): string => `workspace-${randomUUID()}`;

export const newStreamName = (): string =>
  `stream_${randomUUID().replaceAll("-", "")}`;

export const at = (time: string): Date => new Date(`2026-03-10T${time}Z`);
