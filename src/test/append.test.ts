import {
  EventField,
  Filterable,
  GetEventStream,
  internal,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";
import assert from "node:assert/strict";

import { at, newStreamName, newWorkspace, Server } from "./helpers/server";

const NAME = newStreamName();

@RegisterEventStream(NAME, { retention: "forever" })
class Click extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare page: string;
}

describe("appends made at once", () => {
  let server: Server;

  before(async () => {
    server = await Server.connect();
    await GetEventStream(Click, newWorkspace()).count();
    await server.run(
      `ALTER TABLE ${server.table(NAME)} ADD CONSTRAINT known CHECK page != 'refused'`,
    );
  });

  after(async () => {
    internal.streams.unregister(NAME);
    await server.close();
  });

  it("rejects the one that ClickHouse refuses, and stores the others", async () => {
    const clicks = GetEventStream(Click, newWorkspace());
    const pages = Array.from({ length: 20 }, (_, index) =>
      index === 13 ? "refused" : `/${index}`,
    );

    const outcomes = await Promise.allSettled(
      pages.map((page) =>
        clicks.append([{ _id: page, at: at("01:00:00"), page }]),
      ),
    );

    assert.deepEqual(
      pages.filter((_, index) => outcomes[index].status === "rejected"),
      ["refused"],
    );
    const { events } = await clicks.read({ limit: 50 });
    assert.deepEqual(
      new Set(events.map(({ _id }) => _id)),
      new Set(pages.filter((page) => page !== "refused")),
    );
  });

  it("share their inserts, so that none waits for hundreds of others", async () => {
    const clicks = GetEventStream(Click, newWorkspace());
    const before = await server.inserts(NAME);

    await Promise.all(
      Array.from({ length: 2000 }, () =>
        clicks.append([{ at: at("02:00:00"), page: "/" }]),
      ),
    );

    assert.equal(await clicks.count(), 2000);
    const inserts = (await server.inserts(NAME)) - before;
    assert.ok(inserts <= 10, `ClickHouse got ${inserts} inserts`);
  });
});
