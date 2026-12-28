import {
  type EventStreamDefinition,
  EventField,
  Filterable,
  GetEventStream,
  internal,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";
import assert from "node:assert/strict";

import { Connection } from "../connection";
import { createProvider } from "../provider";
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

  it("wait for other inserts unless each month fills a batch", async () => {
    const clicks = GetEventStream(Click, newWorkspace());
    const months = [at("00:00:00"), new Date("2026-04-10T00:00:00Z")];
    const append = async (spread: number): Promise<number> => {
      const before = await server.asyncInserts(NAME);
      await clicks.append(
        Array.from({ length: 1000 }, (_, index) => ({
          at: months[index % spread],
          page: "/",
        })),
      );
      return (await server.asyncInserts(NAME)) - before;
    };

    assert.equal(await append(1), 0, "a full batch of one month");
    assert.equal(await append(2), 1, "two halves of a batch");
  });

  it("are stored when the module stops before they are", async () => {
    const connection = await Connection.open(Server.options());
    const { provider, appendsSettled } = createProvider(connection);
    const definition: EventStreamDefinition = {
      name: newStreamName(),
      scope: "project",
      timeField: "at",
      fields: { at: { type: "date", filterable: true } },
      retention: "forever",
    };
    provider.streams.register(definition.name, definition);
    const appends = Array.from({ length: 2000 }, (_, index) =>
      provider.append({ stream: definition.name }, [
        { _id: `${index}`, at: at("03:00:00") },
      ]),
    );

    await appendsSettled();
    await connection.close();

    assert.equal(await server.storedRows(definition.name), 2000);
    await Promise.all(appends);
  });
});
