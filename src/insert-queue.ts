import type { EventStreamSchema } from "@antelopejs/interface-event-store";

import { columnNameOf } from "./columns";
import type { Connection, NewRow } from "./connection";
import {
  isServerError,
  sendTogether,
  settleAll,
  type SharedCall,
} from "./shared-calls";

/**
 * With one, the second of two calls made together would wait for two flushes.
 * With more than two, ClickHouse lengthens its flushes, and every call waits.
 */
const MAX_INSERTS = 2;

/** Keeps the text of an insert far from the 512 MB that Node.js allows. */
const MAX_ROWS_PER_INSERT = 1000;

/** The year and the month in the text of a date, which name its partition. */
const MONTH_LENGTH = "2026-12".length;

interface Call extends SharedCall {
  rows: readonly NewRow[];
}

/**
 * The inserts into one table. A call is sent at once while fewer than
 * {@link MAX_INSERTS} run. The calls that come meanwhile share the next ones.
 */
export class InsertQueue {
  readonly #connection: Connection;
  readonly #table: string;
  readonly #time: string;
  #waiting: Call[] = [];
  #inserting = 0;

  constructor(connection: Connection, { name, timeField }: EventStreamSchema) {
    this.#connection = connection;
    this.#table = name;
    this.#time = columnNameOf(timeField);
  }

  /** Resolves once ClickHouse stored these rows, whatever became of others. */
  insert(rows: readonly NewRow[]): Promise<void> {
    return new Promise((settle) => {
      this.#waiting.push({ rows, settle });
      if (this.#inserting < MAX_INSERTS) void this.#sendWaiting();
    });
  }

  async #sendWaiting(): Promise<void> {
    this.#inserting += 1;
    while (this.#waiting.length > 0) await this.#send(this.#nextCalls());
    this.#inserting -= 1;
  }

  #nextCalls(): Call[] {
    let rows = 0;
    const end = this.#waiting.findIndex((call, index) => {
      rows += call.rows.length;
      return index > 0 && rows > MAX_ROWS_PER_INSERT;
    });
    return this.#waiting.splice(0, end === -1 ? this.#waiting.length : end);
  }

  /**
   * Whether waiting for the inserts of others would gain nothing: none runs
   * here, and each month, which takes a part of its own, has a full batch.
   */
  #isFullAlone(calls: readonly Call[]): boolean {
    const months = Map.groupBy(
      calls.flatMap((call) => call.rows),
      (row) => String(row[this.#time]).slice(0, MONTH_LENGTH),
    );
    return (
      this.#inserting === 1 &&
      [...months.values()].every((rows) => rows.length >= MAX_ROWS_PER_INSERT)
    );
  }

  async #send(calls: readonly Call[]): Promise<void> {
    const flush = this.#isFullAlone(calls) ? "alone" : "shared";
    const stored = this.#store(calls, flush);
    if (
      (await isServerError(stored)) &&
      (await this.#connection.takesInserts(this.#table))
    ) {
      await sendTogether(calls, (some) => this.#store(some, "alone"));
    } else {
      settleAll(calls, stored);
    }
  }

  async #store(
    calls: readonly Call[],
    flush: "shared" | "alone",
  ): Promise<void> {
    const rows = calls.flatMap((call) => call.rows);
    await this.#connection.insert(this.#table, rows, flush);
  }
}
