import {
  EventField,
  type EventStream,
  Filterable,
  GetEventStream,
  ProjectEvent,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";
import assert from "node:assert/strict";

import { at, newStreamName, newWorkspace, Server } from "./helpers/server";

const NAME = newStreamName();

@RegisterEventStream(NAME, { retention: "forever" })
class Visit extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare page: string;
  @Filterable() @EventField("number") declare duration: number;
}

const VISITS = Array.from({ length: 8 }, (_, index) => ({
  _id: `visit-${index}`,
  at: at(`0${index}:00:00`),
  page: `/${index % 2}`,
  duration: index,
}));
const TIMES_SENT = 6;

describe("copies of an event that no merge dropped yet", () => {
  let server: Server;
  let visits: EventStream<Visit>;

  before(async () => {
    server = await Server.connect();
    visits = GetEventStream(Visit, newWorkspace());
    await visits.append(VISITS);
    await server.keepCopiesApart(NAME);
    for (let sent = 1; sent < TIMES_SENT; sent += 1) {
      await visits.append(VISITS);
    }
    assert.equal(
      await server.storedRows(NAME),
      VISITS.length * TIMES_SENT,
      "the table holds every copy",
    );
  });

  after(() => server.close());

  const idsOf = (events: { _id: string }[]) => events.map(({ _id }) => _id);

  it("counts an event once, with a limit and without", async () => {
    assert.equal(await visits.count(), 8);
    assert.equal(await visits.count({ limit: 5 }), 5);
    assert.equal(await visits.count({ limit: 50 }), 8);
    assert.equal(
      await visits.count({
        filter: [{ field: "page", op: "eq", value: "/1" }],
      }),
      4,
    );
  });

  it("aggregates an event once", async () => {
    const rows = await visits.aggregate({
      groupBy: { page: "page" },
      measures: { visits: "count", total: { sum: "duration" } },
    });

    assert.deepEqual(
      rows.sort((left, right) => left.total - right.total),
      [
        { page: "/0", visits: 4, total: 12 },
        { page: "/1", visits: 4, total: 16 },
      ],
    );
  });

  it("fills a page with different events, in both directions", async () => {
    const newest = await visits.read({ limit: 3 });
    const second = await visits.read({ limit: 3, after: newest.next });
    const third = await visits.read({ limit: 3, after: second.next });

    assert.deepEqual(
      [...newest.events, ...second.events, ...third.events].map(
        ({ duration }) => duration,
      ),
      [7, 6, 5, 4, 3, 2, 1, 0],
    );
    assert.equal(third.next, undefined);
    const { events } = await visits.read({
      sort: { direction: "asc" },
      offset: 2,
      limit: 4,
    });
    assert.deepEqual(idsOf(events), idsOf(VISITS.slice(2, 6)));
  });

  it("pages a declared sort without repeating an event", async () => {
    const { events } = await visits.read({
      sort: { field: "duration", direction: "desc" },
      offset: 1,
      limit: 3,
    });

    assert.deepEqual(idsOf(events), ["visit-6", "visit-5", "visit-4"]);
  });

  it("exports each event once", async () => {
    const exported: string[] = [];
    for await (const page of visits.export({ pageSize: 3 })) {
      exported.push(...idsOf(page));
    }

    assert.deepEqual(exported, idsOf(VISITS));
  });

  it("changes no answer when the merge comes", async () => {
    const before = await visits.read({ limit: 50 });

    await server.mergeAll(NAME);

    assert.equal(await server.storedRows(NAME), VISITS.length);
    assert.deepEqual(await visits.read({ limit: 50 }), before);
  });
});

describe("an event sent again under its id and date with other values", () => {
  const name = newStreamName();
  let server: Server;

  @RegisterEventStream(name, { retention: "forever" })
  class Job extends ProjectEvent {
    @TimeField() declare at: Date;
    @Filterable() @EventField("string") declare state: string;
  }

  before(async () => {
    server = await Server.connect();
  });

  after(() => server.close());

  it("keeps the first values, before the merge and after", async () => {
    const jobs = GetEventStream(Job);
    const job = { _id: "job", at: at("01:00:00") };
    const inState = (value: string) =>
      jobs.count({ filter: [{ field: "state", op: "eq", value }] });
    await jobs.append([{ ...job, state: "first" }]);
    await server.keepCopiesApart(name);
    await jobs.append([{ ...job, state: "second" }]);
    assert.equal(await server.storedRows(name), 2);

    assert.deepEqual([await inState("first"), await inState("second")], [1, 0]);

    await server.mergeAll(name);
    assert.equal(await server.storedRows(name), 1);
    assert.deepEqual([await inState("first"), await inState("second")], [1, 0]);
  });
});
