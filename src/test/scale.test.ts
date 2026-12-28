import {
  EventField,
  type EventStream,
  Filterable,
  GetEventStream,
  internal,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";
import assert from "node:assert/strict";

import { newStreamName, Server } from "./helpers/server";

const NAME = newStreamName();
const EVENTS = 1_000_000;
const WORKSPACES = 10;
const FIRST_DAY = "2026-01-01 00:00:00";

@RegisterEventStream(NAME, { retention: "forever" })
class View extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare path: string;
  @EventField("json") declare details: { agent: string };
}

const PROJECT_NAME = newStreamName();

@RegisterEventStream(PROJECT_NAME, { retention: "forever" })
class Request extends ProjectEvent {
  @TimeField() declare at: Date;
}

describe("one million events", () => {
  let server: Server;
  let views: EventStream<View>;

  before(async () => {
    server = await Server.connect();
    views = GetEventStream(View, "workspace-3");
    await views.count();
    await server.run(
      `INSERT INTO ${server.table(NAME)} (_tenantId, at, _id, path, details)
      SELECT concat('workspace-', toString(number % ${WORKSPACES})),
        toDateTime64('${FIRST_DAY}', 3, 'UTC') + toIntervalSecond(number * 10),
        toString(number), concat('/', toString(number % 100)),
        concat('{"agent":"', hex(randomString(25)), '"}')
      FROM numbers(${EVENTS})`,
    );
    assert.equal(await server.storedRows(NAME), EVENTS);
  });

  after(async () => {
    internal.streams.unregister(NAME);
    await server.close();
  });

  const day = {
    from: new Date("2026-03-10T00:00:00Z"),
    to: new Date("2026-03-11T00:00:00Z"),
  };

  it("reads a small part of the table for one day of one workspace", async () => {
    assert.equal(await views.count(day), 864);
    const counted = await server.lastRead(NAME);
    const { events } = await views.read({ ...day, limit: 100 });
    const read = await server.lastRead(NAME);

    assert.equal(events.length, 100);
    assert.ok(
      counted.rows < EVENTS / 20,
      `the count read ${counted.rows} rows`,
    );
    assert.ok(read.rows < EVENTS / 20, `the page read ${read.rows} rows`);
  });

  it("reads the newest events without reading the whole workspace", async () => {
    const { events } = await views.read({ limit: 50 });
    const { rows } = await server.lastRead(NAME);

    assert.equal(events[0]._id, "999993");
    assert.ok(rows < EVENTS / WORKSPACES, `the page read ${rows} rows`);
  });

  it("reads each page without a filter in one statement", async () => {
    const before = await server.selects(NAME);

    const newest = await views.read({ limit: 50 });
    const second = await views.read({ limit: 50, after: newest.next });

    assert.equal((await server.selects(NAME)) - before, 2);
    assert.equal(second.events[0]._id, "999493");
  });
});

describe("one million events of the whole project", () => {
  let server: Server;

  before(async () => {
    server = await Server.connect();
    await GetEventStream(Request).count();
    await server.run(
      `INSERT INTO ${server.table(PROJECT_NAME)} (_tenantId, at, _id)
      SELECT '', toDateTime64('${FIRST_DAY}', 3, 'UTC') + toIntervalSecond(number * 2),
        toString(number)
      FROM numbers(${EVENTS})`,
    );
  });

  after(async () => {
    internal.streams.unregister(PROJECT_NAME);
    await server.close();
  });

  it("reads either end without reading the whole stream", async () => {
    const newest = await GetEventStream(Request).read({ limit: 50 });
    const oldest = await GetEventStream(Request).read({
      limit: 50,
      sort: { field: "at", direction: "asc" },
    });
    const rows = await server.mostRead(PROJECT_NAME);

    assert.equal(newest.events[0]._id, String(EVENTS - 1));
    assert.equal(oldest.events[0]._id, "0");
    assert.ok(rows < EVENTS / 2, `a query read ${rows} rows`);
  });
});
