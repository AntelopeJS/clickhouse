import {
  type EventPartition,
  type EventRollupSelection,
  type EventSelection,
  type EventStreamDefinition,
  type EventStreamSchema,
  type EventValue,
  KeptRowsPurged,
  KeptRowsRewritten,
  type KeptRollupRow,
} from "@antelopejs/interface-event-store";

import { allOf } from "./conditions";
import type { Connection } from "./connection";
import { converge } from "./convergence";
import { EventTable } from "./event-table";
import { RollupTable } from "./rollup-table";
import { createTurns } from "./turns";

/** A stream as ClickHouse holds it: its events, and the rows of its rollups. */
export class StoredStream {
  readonly #schema: EventStreamSchema;
  /** Every rollup stored, the ones no longer declared included. */
  readonly #rollups: ReadonlyMap<string, RollupTable>;
  readonly #declared: readonly string[];
  readonly #inTurn = createTurns();
  readonly events: EventTable;

  private constructor(
    schema: EventStreamSchema,
    declared: readonly string[],
    events: EventTable,
    rollups: ReadonlyMap<string, RollupTable>,
  ) {
    this.#schema = schema;
    this.#declared = declared;
    this.#rollups = rollups;
    this.events = events;
  }

  /** Brings the tables of a stream to what is declared now. */
  static async open(
    connection: Connection,
    definition: EventStreamDefinition,
  ): Promise<StoredStream> {
    const { retention, rollups: declared = {} } = definition;
    const schema = await converge(connection, definition, retention);
    const events = new EventTable(connection, schema);
    const rollups = new Map<string, RollupTable>();
    for (const rollup of Object.entries(schema.rollups ?? {})) {
      const table = await RollupTable.open(connection, events, schema, rollup);
      rollups.set(rollup[0], table);
    }
    return new StoredStream(schema, Object.keys(declared), events, rollups);
  }

  rollup(name: string): RollupTable {
    const rollup = this.#rollups.get(name);
    if (!rollup) throw new Error(`${this.#schema.name} has no rollup ${name}`);
    return rollup;
  }

  async purge(selection: EventSelection): Promise<void> {
    await this.#change(async () => {
      await this.events.purge(selection);
      for (const kept of KeptRowsPurged(this.#schema, selection)) {
        await this.rollup(kept.rollup).kept.purge(kept);
      }
    });
  }

  async rewrite(
    selection: EventSelection,
    set: Readonly<Record<string, EventValue>>,
  ): Promise<void> {
    await this.#change(async () => {
      await this.events.rewrite(selection, set);
      for (const kept of KeptRowsRewritten(this.#schema, selection, set)) {
        const { rollup } = kept.selection;
        await this.rollup(rollup).kept.rewrite(kept.selection, kept.set);
      }
    });
  }

  /**
   * Deletes the events before a date once a kept row holds their figures. The
   * delete names the events that a kept row covers, so one that arrives in
   * between stays, and the next call keeps its figures.
   */
  async expire(partition: EventPartition, to: Date): Promise<void> {
    const expired = { ...partition, to };
    const rollups = this.#declared.map((name) => this.rollup(name));
    if (rollups.length === 0) {
      await this.#change(() => this.events.purge({ ...expired, filter: [] }));
      return;
    }
    await this.#change(async () => {
      const from = await this.events.oldest(expired);
      if (!from) return;
      for (const rollup of rollups) await rollup.keep({ ...expired, from });
      await this.events.purgeWhere(expired, (statement) =>
        allOf(rollups.map((rollup) => rollup.covers(statement, expired))),
      );
    });
  }

  async writeKept(
    partition: EventPartition,
    rollup: string,
    rows: readonly KeptRollupRow[],
  ): Promise<void> {
    await this.#change(() => this.rollup(rollup).write(partition, rows));
  }

  async purgeKept(selection: EventRollupSelection): Promise<void> {
    await this.#change(() =>
      this.rollup(selection.rollup).kept.purge(selection),
    );
  }

  async listTenants(): Promise<string[]> {
    const tables = [
      this.events,
      ...[...this.#rollups.values()].map(({ kept }) => kept),
    ];
    const tenants = await Promise.all(
      tables.map((table) => table.listTenants()),
    );
    return [...new Set(tenants.flat())];
  }

  /**
   * With a rollup, a change waits for the one before: a purge or a rewrite made
   * while events expire would miss the rows they leave.
   */
  #change(task: () => Promise<void>): Promise<void> {
    return this.#rollups.size > 0 ? this.#inTurn(task) : task();
  }
}
