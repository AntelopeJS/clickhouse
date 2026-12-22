import { ClickHouseError } from "@clickhouse/client";

import type { Connection, NewRow } from "./connection";

/**
 * With one, the second of two calls made together would wait for two flushes.
 * With more than two, ClickHouse lengthens its flushes, and every call waits.
 */
const MAX_INSERTS = 2;

/** Keeps the text of an insert far from the 512 MB that Node.js allows. */
const MAX_ROWS_PER_INSERT = 1000;

interface Call {
  rows: readonly NewRow[];
  settle: (stored: Promise<void>) => void;
}

/**
 * The inserts into one table. A call is sent at once while fewer than
 * {@link MAX_INSERTS} run. The calls that come meanwhile share the next ones.
 */
export class InsertQueue {
  readonly #connection: Connection;
  readonly #table: string;
  #waiting: Call[] = [];
  #inserting = 0;

  constructor(connection: Connection, table: string) {
    this.#connection = connection;
    this.#table = table;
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

  async #send(calls: readonly Call[]): Promise<void> {
    const stored = this.#store(calls, "shared");
    if (
      (await isServerError(stored)) &&
      (await this.#connection.takesInserts(this.#table))
    ) {
      await this.#isolateRefused(calls);
    } else {
      settleAll(calls, stored);
    }
  }

  async #isolateRefused(calls: readonly Call[]): Promise<void> {
    const stored = this.#store(calls, "alone");
    if (!(await isServerError(stored)) || calls.length === 1) {
      settleAll(calls, stored);
      return;
    }
    const half = Math.ceil(calls.length / 2);
    await this.#isolateRefused(calls.slice(0, half));
    await this.#isolateRefused(calls.slice(half));
  }

  async #store(
    calls: readonly Call[],
    flush: "shared" | "alone",
  ): Promise<void> {
    const rows = calls.flatMap((call) => call.rows);
    await this.#connection.insert(this.#table, rows, flush);
  }
}

function isServerError(stored: Promise<void>): Promise<boolean> {
  return stored.then(
    () => false,
    (failure: unknown) => failure instanceof ClickHouseError,
  );
}

function settleAll(calls: readonly Call[], stored: Promise<void>): void {
  for (const { settle } of calls) settle(stored);
}
