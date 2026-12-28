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
import {
  converge,
  isUnchanged,
  type Retention,
  storedTableOf,
  ttlSecondsOf,
} from "./convergence";
import { EventTable } from "./event-table";
import { RollupTable } from "./rollup-table";
import { SharedTurns, type Turn } from "./shared-turns";
import { createTurns } from "./turns";

/**
 * How many workspaces of a stream an instance changes at once. Each change costs
 * ClickHouse several statements and small parts, which slow the reads.
 */
const MAX_CHANGES = 4;

const MS_PER_SECOND = 1000;

type Change =
  | { op: "purge"; selection: EventSelection }
  | {
      op: "rewrite";
      selection: EventSelection;
      set: Readonly<Record<string, EventValue>>;
    }
  | { op: "expire"; partition: EventPartition; to: Date }
  | {
      op: "restore";
      partition: EventPartition;
      rollup: string;
      rows: readonly KeptRollupRow[];
    }
  | { op: "purgeKept"; selection: EventRollupSelection };

/** A stream as ClickHouse holds it: its events, and the rows of its rollups. */
export class StoredStream {
  readonly #connection: Connection;
  readonly #schema: EventStreamSchema;
  /** Every rollup stored, the ones no longer declared included. */
  readonly #rollups = new Map<string, RollupTable>();
  readonly #declared: readonly string[];
  readonly #inChangeTurn = createTurns(MAX_CHANGES);
  /** The change that came last in each workspace, until it settles. */
  readonly #lastChanges = new Map<string, Promise<void>>();
  readonly #inLookTurn = createTurns();
  #nextLook?: Promise<StoredStream>;
  #turns?: SharedTurns<Change>;
  readonly events: EventTable;

  private constructor(
    connection: Connection,
    schema: EventStreamSchema,
    declared: readonly string[],
  ) {
    this.#connection = connection;
    this.#schema = schema;
    this.#declared = declared;
    this.events = new EventTable(connection, schema);
  }

  static async open(
    connection: Connection,
    definition: EventStreamDefinition,
  ): Promise<StoredStream> {
    const { retention, rollups = {} } = definition;
    const schema = await converge(connection, definition, retention);
    return StoredStream.#withRollups(connection, schema, Object.keys(rollups));
  }

  static async #withRollups(
    connection: Connection,
    schema: EventStreamSchema,
    declared: readonly string[],
  ): Promise<StoredStream> {
    const stream = new StoredStream(connection, schema, declared);
    if (!schema.rollups) return stream;
    for (const rollup of Object.entries(schema.rollups)) {
      const table = await RollupTable.open(
        connection,
        stream.events,
        schema,
        rollup,
      );
      stream.#rollups.set(rollup[0], table);
    }
    stream.#turns = await SharedTurns.open<Change>(
      connection,
      schema.name,
      async (change, turn) => (await stream.#latest()).#apply(change, turn),
    );
    return stream;
  }

  /**
   * The stream with the fields and the rollups it has now. During a deploy, an
   * instance of the new version can declare some that this one does not know.
   * The calls made before a look starts share it.
   */
  #latest(): Promise<StoredStream> {
    this.#nextLook ??= this.#inLookTurn(() => {
      this.#nextLook = undefined;
      return this.#look();
    });
    return this.#nextLook;
  }

  async #look(): Promise<StoredStream> {
    const { name } = this.#schema;
    const stored = await storedTableOf(this.#connection, name);
    if (!stored) throw new Error(`The table of event stream ${name} is gone`);
    const { schema } = stored;
    if (JSON.stringify(schema) === JSON.stringify(this.#schema)) return this;
    const gained = Object.keys(schema.rollups ?? {}).filter(
      (rollup) => !this.#rollups.has(rollup),
    );
    return StoredStream.#withRollups(this.#connection, schema, [
      ...this.#declared,
      ...gained,
    ]);
  }

  rollup(name: string): RollupTable {
    const rollup = this.#rollups.get(name);
    if (!rollup) throw new Error(`${this.#schema.name} has no rollup ${name}`);
    return rollup;
  }

  async purge(selection: EventSelection): Promise<void> {
    if (this.#turns) {
      await this.#change(selection, { op: "purge", selection });
      return;
    }
    await this.#withoutRollup(
      () => this.events.purge(selection),
      (latest) => latest.purge(selection),
    );
  }

  async rewrite(
    selection: EventSelection,
    set: Readonly<Record<string, EventValue>>,
  ): Promise<void> {
    if (this.#turns) {
      await this.#change(selection, { op: "rewrite", selection, set });
      return;
    }
    await this.#withoutRollup(
      () => this.events.rewrite(selection, set),
      (latest) => latest.rewrite(selection, set),
    );
  }

  async expire(partition: EventPartition, to: Date): Promise<void> {
    const expired = { ...partition, to };
    if (!(await this.events.oldest(expired))) return;
    if (this.#turns) {
      await this.#change(partition, { op: "expire", partition, to });
      return;
    }
    await this.#withoutRollup(
      () => this.events.purge({ ...expired, filter: [] }),
      (latest) => latest.expire(partition, to),
    );
  }

  /**
   * Deletes what expired in every workspace with one mutation, when the
   * retention is the time to live of the table. It spares the parts that
   * ClickHouse starts on after another instance changed the time to live or
   * declared a rollup. The part it is rewriting at that moment loses what
   * expired in all its workspaces.
   *
   * @returns False when each workspace has to expire on its own
   */
  async expireAll(retention: Retention): Promise<boolean> {
    const stored = await storedTableOf(this.#connection, this.#schema.name);
    if (!stored) return false;
    const seconds = ttlSecondsOf(stored.schema, retention);
    if (seconds === 0 || seconds !== stored.ttlSeconds) return false;
    await this.events.purgeBefore(
      new Date(Date.now() - seconds * MS_PER_SECOND),
      (statement) => isUnchanged(this.#connection, statement, stored),
    );
    return true;
  }

  async writeKept(
    partition: EventPartition,
    rollup: string,
    rows: readonly KeptRollupRow[],
  ): Promise<void> {
    this.rollup(rollup);
    await this.#change(partition, { op: "restore", partition, rollup, rows });
  }

  async purgeKept(selection: EventRollupSelection): Promise<void> {
    const { kept } = this.rollup(selection.rollup);
    if (!(await kept.matches(selection))) return;
    await this.#change(selection, { op: "purgeKept", selection });
  }

  async finishLeft(): Promise<void> {
    await this.#turns?.finishLeft();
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

  /** Changes the events, or all when another instance declared a rollup. */
  async #withoutRollup(
    changeEvents: () => Promise<void>,
    changeAll: (latest: StoredStream) => Promise<void>,
  ): Promise<void> {
    let latest = await this.#latest();
    if (latest === this) {
      await changeEvents();
      latest = await this.#latest();
    }
    if (latest !== this) await changeAll(latest);
  }

  /**
   * Runs a change alone in its workspace. Events that change while they expire
   * would count in the rows they had and in their new ones.
   */
  async #change(
    { tenantId = "" }: EventPartition,
    change: Change,
  ): Promise<void> {
    const isWrittenDown = change.op !== "restore";
    const run = () =>
      this.#inChangeTurn(async () =>
        this.#turns?.run(tenantId, change, isWrittenDown),
      );
    const before = this.#lastChanges.get(tenantId);
    const changed = before ? before.then(run, run) : run();
    this.#lastChanges.set(tenantId, changed);
    try {
      await changed;
    } finally {
      if (this.#lastChanges.get(tenantId) === changed) {
        this.#lastChanges.delete(tenantId);
      }
    }
  }

  /** Makes a change, or what is left of it. */
  async #apply(change: Change, turn: Turn): Promise<void> {
    switch (change.op) {
      case "purge": {
        const { selection } = change;
        await this.events.purge(selection, turn);
        for (const kept of KeptRowsPurged(this.#schema, selection)) {
          await this.rollup(kept.rollup).kept.purge(kept, turn);
        }
        break;
      }
      case "rewrite": {
        const { selection, set } = change;
        await this.events.rewrite(selection, set, turn);
        for (const kept of KeptRowsRewritten(this.#schema, selection, set)) {
          const { rollup } = kept.selection;
          await this.rollup(rollup).kept.rewrite(
            kept.selection,
            kept.set,
            turn,
          );
        }
        break;
      }
      case "expire": {
        await this.#expire(change.partition, change.to, turn);
        break;
      }
      case "restore": {
        const { partition, rollup, rows } = change;
        await this.rollup(rollup).write(partition, rows, turn);
        break;
      }
      case "purgeKept": {
        const { selection } = change;
        await this.rollup(selection.rollup).kept.purge(selection, turn);
        break;
      }
    }
  }

  /**
   * Deletes the events before a date once a kept row holds their figures. The
   * delete names the events that a kept row covers, so one that arrives in
   * between stays, and the next call keeps its figures.
   *
   * An instance that does not declare a rollup may pass a date inside one of its
   * buckets. The whole bucket then stays, or its row would hold a part of it.
   */
  async #expire(
    partition: EventPartition,
    before: Date,
    turn: Turn,
  ): Promise<void> {
    const rollups = this.#declared.map((name) => this.rollup(name));
    const everyMs = Math.max(1, ...rollups.map((rollup) => rollup.everyMs));
    const to = new Date(Math.floor(before.getTime() / everyMs) * everyMs);
    const expired = { ...partition, to };
    if (rollups.length === 0) {
      await this.events.purge({ ...expired, filter: [] }, turn);
      return;
    }
    const from = await this.events.oldest(expired);
    if (!from) return;
    for (const rollup of rollups) {
      await rollup.keep({ ...expired, from }, turn);
    }
    await this.events.purgeWhere(
      expired,
      (statement) =>
        allOf(rollups.map((rollup) => rollup.covers(statement, expired))),
      turn,
    );
  }
}
