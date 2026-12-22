import {
  type EventPartition,
  type EventStoreProvider,
  type EventStreamDefinition,
  IsIncompatibleStreamError,
  type StoredEvent,
} from "@antelopejs/interface-event-store";

import type { Connection } from "./connection";
import { converge } from "./convergence";
import { EventTable } from "./event-table";
import { Logger } from "./logger";

interface DeclaredStream {
  definition: EventStreamDefinition;
  /**
   * The table once it matches the declaration. A refused declaration stays
   * refused. After any other failure, such as a lost connection, the next call
   * tries again.
   */
  table: () => Promise<EventTable>;
}

export interface EventStore {
  provider: EventStoreProvider;
  appendsSettled: () => Promise<void>;
}

export function createProvider(connection: Connection): EventStore {
  const streams = new Map<string, DeclaredStream>();
  const appends = new Set<Promise<void>>();
  let lastTurn: Promise<unknown> = Promise.resolve();

  function inTurn<Result>(task: () => Promise<Result>): Promise<Result> {
    const result = lastTurn.then(task);
    lastTurn = result.catch(() => undefined);
    return result;
  }

  function tableOf(stream: string): Promise<EventTable> {
    const declared = streams.get(stream);
    if (!declared) throw new Error(`Event stream ${stream} is not declared`);
    return declared.table();
  }

  function convergedTable(
    definition: EventStreamDefinition,
  ): DeclaredStream["table"] {
    let table: Promise<EventTable> | undefined;
    return () => {
      table ??= inTurn(async () => {
        await converge(connection, definition);
        return new EventTable(connection, definition);
      }).catch((failure: unknown) => {
        if (!IsIncompatibleStreamError(failure)) table = undefined;
        throw failure;
      });
      return table;
    };
  }

  async function store(
    partition: EventPartition,
    events: readonly StoredEvent[],
  ): Promise<void> {
    const table = await tableOf(partition.stream);
    await table.append(partition, events);
  }

  const provider: EventStoreProvider = {
    streams: {
      register(name, definition) {
        const table = convergedTable(definition);
        streams.set(name, { definition, table });
        table().catch((failure: unknown) => {
          Logger.Error(`Event stream ${name} is refused:`, failure);
        });
      },
      unregister(name) {
        streams.delete(name);
      },
    },
    async append(partition, events) {
      const append = store(partition, events);
      appends.add(append);
      try {
        await append;
      } finally {
        appends.delete(append);
      }
    },
    async read(selection, page) {
      const table = await tableOf(selection.stream);
      return table.read(selection, page);
    },
    async count(selection, limit) {
      const table = await tableOf(selection.stream);
      return table.count(selection, limit);
    },
    async aggregate(selection, request) {
      const table = await tableOf(selection.stream);
      return table.aggregate(selection, request);
    },
    async purge(selection) {
      const table = await tableOf(selection.stream);
      await table.purge(selection);
    },
    async rewrite(selection, set) {
      const table = await tableOf(selection.stream);
      await table.rewrite(selection, set);
    },
    async listStreams() {
      return [...streams.values()].map(({ definition }) => definition);
    },
    async listTenants(stream) {
      const table = await tableOf(stream);
      return table.listTenants();
    },
  };
  return {
    provider,
    async appendsSettled() {
      while (appends.size > 0) await Promise.allSettled(appends);
    },
  };
}
