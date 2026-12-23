import { ClickHouseError } from "@clickhouse/client";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";

import type { Connection } from "./connection";
import { sendTogether, type SharedCall } from "./shared-calls";
import { Statement } from "./statement";

const FIRST_POLL_MS = 10;
const SLOWEST_POLL_MS = 1000;

/** ClickHouse takes 1,000 form fields, and each parameter is one. */
const MAX_PARAMETERS = 900;

/** Grows with each mutation of a table. */
const NUMBER = "toUInt64(extract(mutation_id, '[0-9]+'))";

/** Writes an `UPDATE` or a `DELETE` of an `ALTER TABLE`, up to its `WHERE`. */
export type Command = (statement: Statement) => string;

interface Call extends SharedCall {
  command: Command;
  parameters: number;
  onSent?: () => void;
}

/**
 * The `ALTER TABLE ... UPDATE` and `DELETE` of one table, sent one at a time.
 * The calls that come meanwhile share the next one.
 *
 * Before 26.10, ClickHouse can skip a mutation and report it done. It numbers a
 * mutation before it lists it, so a newer one listed in between can run first,
 * and the parts that it changed then count as past the older one. That takes a
 * newer mutation listed when the `ALTER` of the older one returns. Whoever sees
 * one sends its own again, and the newest is never skipped. So the instances of
 * a project need no turn here, and one that dies holds up nobody.
 */
export class MutationQueue {
  readonly #connection: Connection;
  readonly #table: string;
  readonly #waiting: Call[] = [];
  #isSending = false;

  constructor(connection: Connection, table: string) {
    this.#connection = connection;
    this.#table = table;
  }

  /**
   * Resolves once every part holds the result, whatever became of others.
   *
   * @param onSent Called unless ClickHouse refused the command
   */
  run(command: Command, onSent?: () => void): Promise<void> {
    return new Promise((settle) => {
      const statement = new Statement();
      command(statement);
      const parameters = Object.keys(statement.params).length;
      this.#waiting.push({ command, parameters, onSent, settle });
      if (!this.#isSending) void this.#sendWaiting();
    });
  }

  async #sendWaiting(): Promise<void> {
    this.#isSending = true;
    while (this.#waiting.length > 0) {
      await sendTogether(this.#nextCalls(), (some) => this.#mutate(some));
    }
    this.#isSending = false;
  }

  #nextCalls(): Call[] {
    let parameters = 0;
    const end = this.#waiting.findIndex((call, index) => {
      parameters += call.parameters;
      return index > 0 && parameters > MAX_PARAMETERS;
    });
    return this.#waiting.splice(0, end === -1 ? this.#waiting.length : end);
  }

  async #mutate(calls: readonly Call[]): Promise<void> {
    let number: number | undefined;
    while (number === undefined) number = await this.#send(calls);
    await this.#isDone(number);
  }

  /** Resolves to the number of the mutation, or to nothing if it may be skipped. */
  async #send(calls: readonly Call[]): Promise<number | undefined> {
    const statement = new Statement();
    const mark = randomUUID();
    const commands = calls.map(({ command }) => command(statement));
    commands[0] += ` AND ${statement.bind("String", mark)} != ''`;
    try {
      await this.#connection.run(
        `ALTER TABLE ${this.#connection.table(this.#table)} ${commands.join(", ")}`,
        statement,
        { mutations_sync: "0" },
      );
    } catch (failure) {
      if (!(failure instanceof ClickHouseError)) callOnSent(calls);
      throw failure;
    }
    callOnSent(calls);
    const listed = new Statement();
    const [found] = await this.#connection.rows(
      `SELECT maxIf(${NUMBER}, position(command, ${listed.bind("String", mark)}) > 0), max(${NUMBER})
      FROM system.mutations WHERE ${this.#connection.whereTable(listed, this.#table)}`,
      listed,
    );
    const [own, newest] = found.map(Number);
    if (own === 0) {
      throw new Error(
        `ClickHouse does not list the mutation it took for ${this.#table}`,
      );
    }
    return own === newest ? own : undefined;
  }

  /**
   * Waits for a mutation and those before it. The wait is a poll:
   * `mutations_sync` would hold one request, which the driver gives up after
   * `request_timeout`.
   */
  async #isDone(number: number): Promise<void> {
    const statement = new Statement();
    const query = `SELECT DISTINCT mutation_id, latest_fail_reason FROM system.mutations
      WHERE ${this.#connection.whereTable(statement, this.#table)}
        AND NOT is_done AND ${NUMBER} <= ${statement.bind("UInt64", number)}`;
    for (
      let pause = FIRST_POLL_MS;
      ;
      pause = Math.min(pause * 2, SLOWEST_POLL_MS)
    ) {
      const pending = await this.#connection.rows(query, statement);
      if (pending.length === 0) return;
      const failed = pending.find(([, failure]) => failure !== "");
      if (failed) {
        throw new Error(
          `ClickHouse cannot apply mutation ${failed[0]} of ${this.#table}: ${failed[1]}`,
        );
      }
      await sleep(pause);
    }
  }
}

function callOnSent(calls: readonly Call[]): void {
  for (const { onSent } of calls) onSent?.();
}
