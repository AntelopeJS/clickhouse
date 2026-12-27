import {
  EventField,
  type EventPartition,
  type EventRetention,
  type EventRollupDefinition,
  type EventStreamDefinition,
  type EventStoreProvider,
  Filterable,
  GetEventRollup,
  GetEventStream,
  internal,
  RegisterEventRollup,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";
import type { ClickHouseSettings } from "@clickhouse/client";
import assert from "node:assert/strict";
import { mock } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import { Connection } from "../connection";
import { createProvider } from "../provider";
import type { Statement } from "../statement";
import { newStreamName, newWorkspace, Server } from "./helpers/server";

const MS_PER_DAY = 86_400_000;
const TODAY = Math.floor(Date.now() / MS_PER_DAY) * MS_PER_DAY;
const daysAgo = (days: number) => new Date(TODAY - days * MS_PER_DAY);

function declareCalls(name: string, retention: EventRetention) {
  @RegisterEventStream(name, { retention })
  class Call extends WorkspaceEvent {
    @TimeField() declare at: Date;
    @Filterable() @EventField("string") declare route: string;
    @EventField("number") declare ms?: number;
  }
  return Call;
}

function openCalls(
  name: string,
  tenantId: string,
  retention: EventRetention = "forever",
) {
  const type = declareCalls(name, retention);
  const declared = RegisterEventRollup(type, "route_days", {
    every: "day",
    groupBy: { route: "route" },
    figures: { calls: "count", averageMs: { avg: "ms" } },
    retention: "forever",
  });
  return {
    calls: GetEventStream(type, tenantId),
    days: GetEventRollup(declared, tenantId),
  };
}

const CALLS = [
  { at: daysAgo(50), route: "/a", ms: 10 },
  { at: daysAgo(50), route: "/a", ms: 30 },
  { at: daysAgo(50), route: "/b" },
  { at: daysAgo(5), route: "/a", ms: 80 },
];
const [A, B, RECENT] = [
  { start: daysAgo(50), route: "/a", calls: 2, averageMs: 20 },
  { start: daysAgo(50), route: "/b", calls: 1, averageMs: null },
  { start: daysAgo(5), route: "/a", calls: 1, averageMs: 80 },
];

const expireOn = (
  { expireEvents }: Pick<EventStoreProvider, "expireEvents">,
  partition: EventPartition,
) => expireEvents(partition, daysAgo(20));

let server: Server;
let name: string;
let kept: string;
let tenantId: string;

function useNewStream(): void {
  before(async () => {
    server = await Server.connect();
  });

  after(() => server.close());

  beforeEach(() => {
    name = newStreamName();
    kept = `${name}.route_days`;
    tenantId = newWorkspace();
  });

  afterEach(() => {
    mock.restoreAll();
    internal.streams.unregister(name);
  });
}

describe("figures of events that expire", () => {
  useNewStream();

  it("stay in a stream that had a time to live before its rollup", async () => {
    const before = GetEventStream(declareCalls(name, { days: 60 }), tenantId);
    await before.append(CALLS);
    assert.match(await server.createStatement(name), /TTL/);

    const { calls, days } = openCalls(name, tenantId, { days: 20 });
    assert.deepEqual(await days.read(), [A, B, RECENT]);
    assert.doesNotMatch(await server.createStatement(name), /TTL/);
    await server.mergeAll(name);
    assert.equal(await calls.count(), CALLS.length);

    await expireOn(internal, { stream: name, tenantId });
    assert.equal(await calls.count(), 1);
    assert.deepEqual(await days.read(), [A, B, RECENT]);
  });

  it("stay when an instance that knows no rollup starts again", async () => {
    await openCalls(name, tenantId).calls.append(CALLS);

    const older = GetEventStream(declareCalls(name, { days: 20 }), tenantId);
    assert.equal(await older.count(), CALLS.length);
    await server.mergeAll(name);

    assert.doesNotMatch(await server.createStatement(name), /TTL/);
    assert.equal(await older.count(), CALLS.length);
  });
});

describe("an expiry that something interrupts", () => {
  useNewStream();

  it("leaves the figures right when the project stops before the delete", async () => {
    const { calls, days } = openCalls(name, tenantId);
    await calls.append(CALLS);
    mock.method(Connection.prototype, "mutate", () =>
      Promise.reject(new Error("the project stopped")),
    );
    await assert.rejects(
      expireOn(internal, { stream: name, tenantId }),
      /the project stopped/,
    );
    mock.restoreAll();
    assert.equal(await server.storedRows(kept), 2);
    assert.equal(await calls.count(), CALLS.length);
    assert.deepEqual(await days.read(), [A, B, RECENT]);

    await expireOn(internal, { stream: name, tenantId });

    assert.equal(await calls.count(), 1);
    assert.deepEqual(await days.read(), [A, B, RECENT]);
  });

  it("counts an event that arrives between the kept rows and the delete", async () => {
    const { calls, days } = openCalls(name, tenantId);
    await calls.append(CALLS);
    const interrupted = mock.method(
      Connection.prototype,
      "mutate",
      async function (
        this: Connection,
        ...change: Parameters<Connection["mutate"]>
      ) {
        interrupted.mock.restore();
        await calls.append([{ at: daysAgo(50), route: "/late" }]);
        await this.mutate(...change);
      },
    );
    const late = { ...B, route: "/late" };

    await expireOn(internal, { stream: name, tenantId });
    assert.deepEqual(await days.read(), [A, B, late, RECENT]);

    await expireOn(internal, { stream: name, tenantId });
    assert.equal(await calls.count(), 1);
    assert.deepEqual(await days.read(), [A, B, late, RECENT]);
  });

  it("keeps a group that comes back apart from its row that a rewrite renamed", async () => {
    const { calls, days } = openCalls(name, tenantId);
    await calls.append(CALLS);
    await expireOn(internal, { stream: name, tenantId });
    await calls.rewrite({
      filter: [{ field: "route", op: "eq", value: "/b" }],
      set: { route: "/erased" },
    });

    await calls.append([CALLS[2]]);
    await expireOn(internal, { stream: name, tenantId });

    assert.equal(await calls.count(), 1);
    const erased = { ...B, route: "/erased" };
    assert.deepEqual(await days.read(), [A, B, erased, RECENT]);
  });
});

interface Instance {
  connection: Connection;
  provider: EventStoreProvider;
}

let instances: Instance[];
let calls: ReturnType<typeof openCalls>["calls"];
let days: ReturnType<typeof openCalls>["days"];

async function declaredNow(): Promise<EventStreamDefinition> {
  const streams = await internal.listStreams();
  const definition = streams.find((stream) => stream.name === name);
  assert.ok(definition);
  return definition;
}

/** Starts another instance of the project, on a connection of its own. */
async function start(definition: EventStreamDefinition): Promise<Instance> {
  const connection = await Connection.open(Server.options());
  const { provider } = createProvider(connection);
  provider.streams.register(definition.name, definition);
  await provider.listTenants(definition.name);
  const instance = { connection, provider };
  instances.push(instance);
  return instance;
}

function useInstances(): void {
  useNewStream();

  beforeEach(async () => {
    instances = [];
    ({ calls, days } = openCalls(name, tenantId));
    await calls.append(CALLS);
  });

  afterEach(async () => {
    await Promise.all(instances.map(({ connection }) => connection.close()));
  });
}

describe("figures that several instances store at once", () => {
  useInstances();

  it("count once, whichever instance stores them", async () => {
    const definition = await declaredNow();
    await Promise.all([1, 2, 3].map(() => start(definition)));

    await Promise.all(
      instances.map(({ provider }) =>
        expireOn(provider, { stream: name, tenantId }),
      ),
    );

    assert.equal(await calls.count(), 1);
    assert.deepEqual(await days.read(), [A, B, RECENT]);
  });

  it("count once when each instance restores them", async () => {
    const [first, second] = [
      { start: daysAgo(50), groups: { route: "/a" }, figures: { calls: 7 } },
      { start: daysAgo(50), groups: { route: "/c" }, figures: { calls: 9 } },
    ];

    const definition = await declaredNow();
    await Promise.all([1, 2, 3].map(() => start(definition)));

    await Promise.all(
      instances.map(({ provider }) =>
        provider.writeKeptRows({ stream: name, tenantId }, "route_days", [
          first,
          second,
        ]),
      ),
    );

    assert.deepEqual(await days.read(), [
      { ...A, calls: 7, averageMs: null },
      B,
      { ...B, route: "/c", calls: 9 },
      RECENT,
    ]);
  });
});

const ada = [{ field: "route", op: "eq", value: "/a" }] as const;

describe("an erasure while other instances run", () => {
  useInstances();

  const erased = { route: "/erased" };
  const WITHOUT_ADA = [B, { ...A, ...erased }, { ...RECENT, ...erased }];

  for (const [erasure, erase, expected] of [
    [
      "a rewrite",
      () => calls.rewrite({ filter: [...ada], set: erased }),
      WITHOUT_ADA,
    ],
    ["a purge", () => calls.purge({ filter: [...ada] }), [B]],
  ] as const) {
    it(`leaves no name in the rows they store, by ${erasure}`, async () => {
      const other = await start(await declaredNow());
      const { promise: isReading, resolve } = Promise.withResolvers<void>();
      const run = other.connection.run.bind(other.connection);
      const slowed = mock.method(
        other.connection,
        "run",
        async (query: string, ...rest: [Statement, ClickHouseSettings]) => {
          slowed.mock.restore();
          const [statement, settings] = rest;
          const stored = run(
            `${query} WHERE sleepEachRow(0.3) = 0`,
            statement,
            { ...settings, query_plan_enable_optimizations: 0 },
          );
          resolve();
          await stored;
        },
      );

      const expired = expireOn(other.provider, { stream: name, tenantId });
      await isReading;
      await sleep(100);
      await erase();
      await expired;

      assert.deepEqual(await days.read(), expected);
      await expireOn(internal, { stream: name, tenantId });
      assert.deepEqual(await days.read(), expected);
    });
  }

  it("is finished by another when its instance dies half way", async () => {
    await expireOn(internal, { stream: name, tenantId });
    await calls.append([{ at: daysAgo(50), route: "/a", ms: 20 }]);
    const { connection, provider } = await start(await declaredNow());
    const { promise: isHalfWay, resolve } = Promise.withResolvers<void>();
    const mutate = connection.mutate.bind(connection);
    mock.method(
      connection,
      "mutate",
      async (...change: Parameters<Connection["mutate"]>) => {
        if (change[0] === kept) {
          resolve();
          await new Promise(() => undefined);
        }
        await mutate(...change);
      },
    );
    void provider.rewrite({ stream: name, tenantId, filter: [...ada] }, erased);
    await isHalfWay;

    await server.ageTurns(name);
    await expireOn(internal, { stream: name, tenantId });

    assert.deepEqual(await days.read(), WITHOUT_ADA);
    assert.equal(await calls.count(), 1);
    assert.equal(await server.changesWrittenDown(name), 0);
  });

  it("reaches a rollup declared after its instance started", async () => {
    const declared = { ...(await declaredNow()), name: newStreamName() };
    const partition = { stream: declared.name, tenantId };
    const older = await start({ ...declared, rollups: undefined });
    await older.provider.append(partition, [
      { _id: "1", at: daysAgo(50), route: "/a" },
      { _id: "2", at: daysAgo(5), route: "/a" },
    ]);
    const newer = await start(declared);
    await expireOn(newer.provider, partition);

    await older.provider.rewrite({ ...partition, filter: [...ada] }, erased);

    const rows = await newer.provider.readRollup(
      { ...partition, rollup: "route_days", filter: [] },
      {
        groupBy: ["start", "route"],
        order: [
          { field: "start", direction: "asc" },
          { field: "route", direction: "asc" },
        ],
      },
    );
    assert.deepEqual(rows, [
      { start: daysAgo(50), ...erased, calls: 1, averageMs: null },
      { start: daysAgo(5), ...erased, calls: 1, averageMs: null },
    ]);
  });
});

describe("an instance of the version before, during a deploy", () => {
  useInstances();

  const HALF_DAY = MS_PER_DAY / 2;
  let declared: EventStreamDefinition;
  let partition: EventPartition;

  beforeEach(async () => {
    declared = { ...(await declaredNow()), name: newStreamName() };
    partition = { stream: declared.name, tenantId };
  });

  const figuresByRoute = ({ provider }: Instance) =>
    provider.readRollup(
      { ...partition, rollup: "route_days", filter: [] },
      { groupBy: ["route"], order: [{ field: "route", direction: "asc" }] },
    );

  it("stores no figure of a day before the whole day expired", async () => {
    const older = await start({ ...declared, rollups: undefined });
    const newer = await start(declared);
    const noon = new Date(daysAgo(50).getTime() + HALF_DAY);
    await newer.provider.append(partition, [
      { _id: "morning", at: daysAgo(50), route: "/a", ms: 10 },
      { _id: "evening", at: noon, route: "/a", ms: 30 },
    ]);
    const whole = [{ route: "/a", calls: 2, averageMs: 20 }];

    await older.provider.expireEvents(partition, noon);
    assert.deepEqual(await figuresByRoute(newer), whole);

    await expireOn(newer.provider, partition);
    assert.deepEqual(await figuresByRoute(newer), whole);
    assert.equal(await newer.provider.count({ ...partition, filter: [] }), 0);
  });

  it("finishes an erasure in a field it does not know", async () => {
    const older = await start(declared);
    const newer = await start({
      ...declared,
      fields: {
        ...declared.fields,
        member: { type: "string", filterable: true },
      },
    });
    await newer.provider.append(partition, [
      { _id: "1", at: daysAgo(5), route: "/a", member: "Ada" },
    ]);
    const { promise: isHalfWay, resolve } = Promise.withResolvers<void>();
    mock.method(newer.connection, "mutate", async () => {
      resolve();
      await new Promise(() => undefined);
    });
    void newer.provider.rewrite(
      { ...partition, filter: [] },
      { member: "erased" },
    );
    await isHalfWay;

    await server.ageTurns(declared.name);
    await older.provider.rewrite(
      { ...partition, filter: [...ada] },
      { route: "/b" },
    );

    const members = await server.rows(
      `SELECT route, member FROM ${server.table(declared.name)} FINAL`,
    );
    assert.deepEqual(members, [["/b", "erased"]]);
    assert.equal(await server.changesWrittenDown(declared.name), 0);
  });

  it("counts by a date once another version changed the stream", async () => {
    const due = daysAgo(30);
    const rollup = {
      everyMs: MS_PER_DAY,
      groups: { route: "route" },
      retention: "forever",
    } as const;
    const route_days: EventRollupDefinition<[]> = {
      ...rollup,
      figures: {
        calls: {
          op: "count",
          where: [
            { any: [{ field: "due", op: "eq", value: due }] },
            { field: "due", op: "in", value: [due] },
            { field: "due", op: "lte", value: due },
          ],
        },
      },
    };
    const copy_days: EventRollupDefinition<[]> = {
      ...rollup,
      figures: { calls: { op: "count" } },
    };
    const dated: EventStreamDefinition = {
      ...declared,
      fields: { ...declared.fields, due: { type: "date", filterable: true } },
    };
    const older = await start({ ...dated, rollups: { route_days } });
    const newer = await start({ ...dated, rollups: { route_days, copy_days } });
    await newer.provider.append(partition, [
      { _id: "1", at: daysAgo(50), route: "/a", due },
      { _id: "2", at: daysAgo(50), route: "/a", due: daysAgo(31) },
    ]);

    await expireOn(older.provider, partition);

    assert.deepEqual(await figuresByRoute(newer), [{ route: "/a", calls: 1 }]);
    assert.equal(await newer.provider.count({ ...partition, filter: [] }), 0);
  });
});

describe("the rows of a rollup", () => {
  useNewStream();

  it("count an event once while its copies wait for a merge", async () => {
    const { calls, days } = openCalls(name, tenantId);
    const sent = CALLS.map((call, index) => ({ _id: `${index}`, ...call }));
    await calls.append(sent);
    await server.keepCopiesApart(name);
    await calls.append(sent);
    await calls.append(sent);
    assert.equal(await server.storedRows(name), 3 * CALLS.length);

    assert.deepEqual(await days.read(), [A, B, RECENT]);
  });

  it("group on values, whatever the fields and the groups are called", async () => {
    @RegisterEventStream(name, { retention: "forever" })
    class Visit extends WorkspaceEvent {
      @TimeField() declare at: Date;
      @EventField("string") declare page: string;
      @EventField("number") declare ms: number;
      @EventField("json") declare visitor: {
        id: string | number | boolean | null;
      };
    }
    const crossed = RegisterEventRollup(Visit, "crossed", {
      every: "day",
      groupBy: { ms: "page", page: "visitor.id" },
      figures: { visitor: { sum: "ms" }, at: { max: "ms" } },
      retention: "forever",
    });
    const sorted = [null, "ada", "ada!", "bob", 9, 10, false, true];
    await GetEventStream(Visit, tenantId).append(
      sorted.toReversed().flatMap((id) =>
        [2, 3].map((ms) => ({
          at: daysAgo(1),
          page: "/a",
          ms,
          visitor: { id },
        })),
      ),
    );

    assert.deepEqual(
      await GetEventRollup(crossed, tenantId).read(),
      sorted.map((page) => ({
        start: daysAgo(1),
        ms: "/a",
        page,
        visitor: 5,
        at: 3,
      })),
    );
  });

  it("belong to no workspace whose id holds half an emoji", async () => {
    const { days } = openCalls(name, "\ufffd");
    await days.restore([{ start: daysAgo(50), route: "/a", calls: 7 }]);
    const half = { stream: name, tenantId: "\ud83e" };
    const rollup = { ...half, rollup: "route_days", filter: [] };
    const row = { start: daysAgo(50), groups: { route: "/a" }, figures: {} };

    const calls = [
      () => internal.expireEvents(half, daysAgo(0)),
      () => internal.readRollup(rollup, { groupBy: [], order: [] }),
      () => internal.readKeptRows(rollup, 1),
      () => internal.writeKeptRows(half, "route_days", [row]),
      () => internal.purgeKeptRows(rollup),
    ];
    for (const call of calls) await assert.rejects(call(), TypeError);

    assert.deepEqual(await days.read(), [{ ...A, calls: 7, averageMs: null }]);
  });
});
