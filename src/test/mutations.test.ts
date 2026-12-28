import type {
  EventSelection,
  EventStoreProvider,
  EventStreamDefinition,
} from "@antelopejs/interface-event-store";
import assert from "node:assert/strict";
import { mock } from "node:test";

import { Connection } from "../connection";
import { createProvider } from "../provider";
import type { Statement } from "../statement";
import { at, newStreamName, Server } from "./helpers/server";

const EVENTS = 1000;
const PURGED = 600;

let server: Server;
let definition: EventStreamDefinition;
let instances: { connection: Connection; provider: EventStoreProvider }[];

/** Starts an instance of the project, on a connection of its own. */
async function start(): Promise<EventStoreProvider> {
  const connection = await Connection.open(Server.options());
  const { provider } = createProvider(connection);
  provider.streams.register(definition.name, definition);
  await provider.listTenants(definition.name);
  instances.push({ connection, provider });
  return provider;
}

const eventAt = (index: number): EventSelection => ({
  stream: definition.name,
  filter: [{ field: "_id", op: "eq", value: `${index}` }],
});

const everyEvent = async (provider: EventStoreProvider) =>
  provider.read(
    { stream: definition.name, filter: [] },
    {
      sort: { field: "at", direction: "asc" },
      offset: 0,
      limit: EVENTS,
    },
  );

function useNewStream(): void {
  before(async () => {
    server = await Server.connect();
  });

  after(() => server.close());

  beforeEach(() => {
    instances = [];
    definition = {
      name: newStreamName(),
      scope: "project",
      timeField: "at",
      fields: {
        at: { type: "date", filterable: true },
        name: { type: "string", filterable: true },
        city: { type: "string", filterable: true },
      },
      retention: "forever",
    };
  });

  afterEach(async () => {
    mock.restoreAll();
    await Promise.all(instances.map(({ connection }) => connection.close()));
  });
}

describe("rewrites and purges made at once", () => {
  useNewStream();

  for (const [who, count] of [
    ["one instance", 1],
    ["two instances", 2],
  ] as const) {
    describe(`by ${who}`, () => {
      let providers: EventStoreProvider[];

      beforeEach(async () => {
        providers = await Promise.all(
          Array.from({ length: count }, () => start()),
        );
        await server.run(
          `INSERT INTO ${server.table(definition.name)} (_tenantId, at, _id, name)
          SELECT '', toDateTime64('2026-03-10 00:00:00', 3, 'UTC') + toIntervalSecond(number),
            toString(number), 'old'
          FROM numbers(${EVENTS})`,
        );
      });

      const forEach = async (
        events: number,
        change: (provider: EventStoreProvider, index: number) => Promise<void>,
      ) => {
        await Promise.all(
          Array.from({ length: events }, (_, index) =>
            change(providers[index % count], index),
          ),
        );
        return everyEvent(providers[0]);
      };

      it("leave no old value after a rewrite of each event", async () => {
        const events = await forEach(EVENTS, (provider, index) =>
          provider.rewrite(eventAt(index), { name: `new ${index}` }),
        );

        assert.equal(events.length, EVENTS);
        const old = events.filter(({ _id, name }) => name !== `new ${_id}`);
        assert.equal(old.length, 0, `${old.length} events have their old name`);
      });

      it("leave no event after a purge of each", async () => {
        const events = await forEach(PURGED, (provider, index) =>
          provider.purge(eventAt(index)),
        );

        const left = events.length - (EVENTS - PURGED);
        assert.equal(left, 0, `${left} purged events are still there`);
        assert.equal(events[0]._id, `${PURGED}`);
      });
    });
  }

  it("reject one by one when ClickHouse refuses them", async () => {
    const provider = await start();
    const partition = { stream: definition.name };
    await provider.append(
      partition,
      [0, 1, 2, 3, 4, 5].map((index) => ({
        _id: `${index}`,
        at: at(`0${index}:00:00`),
        name: "old",
      })),
    );
    await server.run(
      `ALTER TABLE ${server.table(definition.name)} DROP COLUMN city`,
    );

    const outcomes = await Promise.allSettled([
      provider.rewrite(eventAt(0), { name: "new" }),
      provider.rewrite(eventAt(1), { name: "new" }),
      provider.rewrite(eventAt(2), { city: "Mons" }),
      provider.purge(eventAt(3)),
      provider.rewrite(eventAt(4), { name: "new" }),
    ]);

    assert.deepEqual(
      outcomes.map(({ status }) => status),
      ["fulfilled", "fulfilled", "rejected", "fulfilled", "fulfilled"],
    );
    const names = await server.rows(
      `SELECT _id, name FROM ${server.table(definition.name)} FINAL ORDER BY _id`,
    );
    assert.deepEqual(names, [
      ["0", "new"],
      ["1", "new"],
      ["2", "old"],
      ["4", "new"],
      ["5", "old"],
    ]);
  });
});

describe("a rewrite that ClickHouse skips for a newer mutation", () => {
  useNewStream();

  it("is sent again before it resolves", async () => {
    const provider = await start();
    await provider.append({ stream: definition.name }, [
      { _id: "0", at: at("01:00:00"), name: "old" },
    ]);
    const [{ connection }] = instances;
    const run = connection.run.bind(connection);
    const skipped = mock.method(
      connection,
      "run",
      async (query: string, statement: Statement) => {
        skipped.mock.restore();
        await run(query.replace("WHERE", "WHERE 0 AND"), statement);
        await server.run(
          `ALTER TABLE ${server.table(definition.name)} DELETE WHERE 0`,
        );
      },
    );

    await provider.rewrite(eventAt(0), { name: "new" });

    assert.equal(skipped.mock.callCount(), 1);
    const [event] = await everyEvent(provider);
    assert.equal(event.name, "new");
  });
});

describe("the changes of a stream with a rollup, made at once", () => {
  useNewStream();

  it("wait for the ones before in their workspace, and for no other workspace", async () => {
    definition = {
      ...definition,
      scope: "workspace",
      rollups: {
        days: {
          everyMs: 86_400_000,
          groups: { name: "name" },
          figures: { events: { op: "count" } },
          retention: "forever",
        },
      },
    };
    const provider = await start();
    const names = ["a", "b", "c", "d", "e", "f"];
    for (const tenantId of ["held", "free"]) {
      await provider.append({ stream: definition.name, tenantId }, [
        { _id: "0", at: at("01:00:00"), name: names[0] },
      ]);
    }
    const rename = (tenantId: string, from: string, to: string) =>
      provider.rewrite(
        {
          stream: definition.name,
          tenantId,
          filter: [{ field: "name", op: "eq", value: from }],
        },
        { name: to },
      );
    const { promise: isReleased, resolve: release } =
      Promise.withResolvers<void>();
    const [{ connection }] = instances;
    const insert = connection.insert.bind(connection);
    const held = mock.method(
      connection,
      "insert",
      async (...claim: Parameters<Connection["insert"]>) => {
        held.mock.restore();
        await isReleased;
        await insert(...claim);
      },
    );

    const renamed = names
      .slice(1)
      .map((to, index) => rename("held", names[index], to));
    await rename("free", "a", "z");
    release();
    await Promise.all(renamed);

    const stored = await server.rows(
      `SELECT _tenantId, name FROM ${server.table(definition.name)} FINAL ORDER BY _tenantId`,
    );
    assert.deepEqual(stored, [
      ["free", "z"],
      ["held", "f"],
    ]);
  });
});
