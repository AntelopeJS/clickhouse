import {
  EventField,
  type EventPartition,
  type EventRetention,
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
import assert from "node:assert/strict";
import { mock } from "node:test";

import { Connection } from "../connection";
import { createProvider } from "../provider";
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

/** Declares a stream and its rollup, and opens both for a workspace. */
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

describe("figures that several instances keep at once", () => {
  useNewStream();

  const connections: Connection[] = [];
  let instances: EventStoreProvider[];
  let calls: ReturnType<typeof openCalls>["calls"];
  let days: ReturnType<typeof openCalls>["days"];

  beforeEach(async () => {
    ({ calls, days } = openCalls(name, tenantId));
    await calls.append(CALLS);
    await server.keepCopiesApart(kept);
    const streams = await internal.listStreams();
    const definition = streams.find((stream) => stream.name === name);
    assert.ok(definition);
    instances = await Promise.all(
      [1, 2, 3].map(async () => {
        const connection = await Connection.open(Server.options());
        connections.push(connection);
        const { provider } = createProvider(connection);
        provider.streams.register(name, definition);
        await provider.listTenants(name);
        return provider;
      }),
    );
  });

  afterEach(async () => {
    await Promise.all(connections.splice(0).map((each) => each.close()));
  });

  it("count once, though each instance stored them", async () => {
    const { promise: allReady, resolve } = Promise.withResolvers<void>();
    let ready = 0;
    const held = mock.method(
      Connection.prototype,
      "run",
      async function (
        this: Connection,
        ...query: Parameters<Connection["run"]>
      ) {
        ready += 1;
        if (ready === instances.length) {
          held.mock.restore();
          resolve();
        }
        await allReady;
        await this.run(...query);
      },
    );

    await Promise.all(
      instances.map((each) => expireOn(each, { stream: name, tenantId })),
    );

    assert.ok((await server.storedRows(kept)) > 2, "the rows have copies");
    assert.equal(await calls.count(), 1);
    assert.deepEqual(await days.read(), [A, B, RECENT]);
    await server.mergeAll(kept);
    assert.deepEqual(await days.read(), [A, B, RECENT]);
  });

  it("count once when each instance restores them", async () => {
    const [first, second] = [
      { start: daysAgo(50), groups: { route: "/a" }, figures: { calls: 7 } },
      { start: daysAgo(50), groups: { route: "/c" }, figures: { calls: 9 } },
    ];

    await Promise.all(
      instances.map((each) =>
        each.writeKeptRows({ stream: name, tenantId }, "route_days", [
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
