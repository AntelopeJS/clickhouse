import {
  type EventPartition,
  type EventStoreProvider,
  type EventStreamDefinition,
  IsIncompatibleStreamError,
  type ReadNewestOfEach,
  type StoredEvent,
} from "@antelopejs/interface-event-store";

import type { Connection } from "./connection";
import { Logger } from "./logger";
import { StoredStream } from "./stored-stream";
import { createTurns } from "./turns";

interface DeclaredStream {
  definition: EventStreamDefinition;
  /**
   * The stream once its tables match the declaration. A refused declaration
   * stays refused. After any other failure, such as a lost connection, the next
   * call tries again.
   *
   * A declaration replaced before its turn leaves the tables alone. A stream is
   * declared without its rollups, then again with each of them, and the first
   * declaration would give its events a time to live.
   */
  stored: () => Promise<StoredStream>;
}

export interface EventStore {
  provider: EventStoreProvider;
  readNewestOfEach: ReadNewestOfEach;
  appendsSettled: () => Promise<void>;
  /** Finishes the purges, rewrites and expiries that dead instances left. */
  finishLeft: () => Promise<void>;
}

async function finishLeftIn(streams: readonly DeclaredStream[]): Promise<void> {
  await Promise.all(
    streams.map(async ({ stored }) => (await stored()).finishLeft()),
  );
}

function newestOfEachIn(
  storedStream: (name: string) => Promise<StoredStream>,
): ReadNewestOfEach {
  return async (selection, request) => {
    const stream = await storedStream(selection.stream);
    return stream.events.readNewestOfEach(selection, request);
  };
}

export function createProvider(connection: Connection): EventStore {
  const streams = new Map<string, DeclaredStream>();
  const appends = new Set<Promise<void>>();
  const inTurn = createTurns();

  function storedStream(stream: string): Promise<StoredStream> {
    const declared = streams.get(stream);
    if (!declared) throw new Error(`Event stream ${stream} is not declared`);
    return declared.stored();
  }

  function convergedStream(
    definition: EventStreamDefinition,
  ): DeclaredStream["stored"] {
    let stored: Promise<StoredStream> | undefined;
    const converged = async () => {
      const opened = await inTurn(async () =>
        isReplaced(definition)
          ? undefined
          : StoredStream.open(connection, definition),
      );
      return opened ?? storedStream(definition.name);
    };
    return () => {
      stored ??= converged().catch((failure: unknown) => {
        if (!IsIncompatibleStreamError(failure)) stored = undefined;
        throw failure;
      });
      return stored;
    };
  }

  function isReplaced(definition: EventStreamDefinition): boolean {
    const latest = streams.get(definition.name)?.definition;
    return latest !== undefined && latest !== definition;
  }

  async function store(
    partition: EventPartition,
    events: readonly StoredEvent[],
  ): Promise<void> {
    const stream = await storedStream(partition.stream);
    await stream.events.append(partition, events);
  }

  const provider: EventStoreProvider = {
    streams: {
      register(name, definition) {
        const stored = convergedStream(definition);
        streams.set(name, { definition, stored });
        stored().catch((failure: unknown) => {
          if (isReplaced(definition)) return;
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
      const stream = await storedStream(selection.stream);
      return stream.events.read(selection, page);
    },
    async count(selection, limit) {
      const stream = await storedStream(selection.stream);
      return stream.events.count(selection, limit);
    },
    async aggregate(selection, request) {
      const stream = await storedStream(selection.stream);
      return stream.events.aggregate(selection, request);
    },
    async purge(selection) {
      const stream = await storedStream(selection.stream);
      await stream.purge(selection);
    },
    async rewrite(selection, set) {
      const stream = await storedStream(selection.stream);
      await stream.rewrite(selection, set);
    },
    async listStreams() {
      return [...streams.values()].map(({ definition }) => definition);
    },
    async listTenants(name) {
      const stream = await storedStream(name);
      return stream.listTenants();
    },
    async expireEvents(partition, to) {
      const stream = await storedStream(partition.stream);
      await stream.expire(partition, to);
    },
    async readRollup(selection, request) {
      const stream = await storedStream(selection.stream);
      return stream.rollup(selection.rollup).read(selection, request);
    },
    async readKeptRows(selection, limit) {
      const stream = await storedStream(selection.stream);
      return stream.rollup(selection.rollup).readKept(selection, limit);
    },
    async writeKeptRows(partition, rollup, rows) {
      const stream = await storedStream(partition.stream);
      await stream.writeKept(partition, rollup, rows);
    },
    async purgeKeptRows(selection) {
      const stream = await storedStream(selection.stream);
      await stream.purgeKept(selection);
    },
  };
  return {
    provider,
    readNewestOfEach: newestOfEachIn(storedStream),
    async appendsSettled() {
      while (appends.size > 0) await Promise.allSettled(appends);
    },
    finishLeft: () => finishLeftIn([...streams.values()]),
  };
}
