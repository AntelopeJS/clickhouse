import {
  EventField,
  type EventStream,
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
const PROCEDURES = Array.from({ length: 30 }, (_, index) => `p${index}`);

@RegisterEventStream(NAME, { retention: "forever" })
class Run extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare procedure: string;
}

const run = (procedure: string, minute: number) => ({
  _id: `${procedure}-${minute}`,
  at: at(`00:0${minute}:00`),
  procedure,
});

describe("the newest events of each value", () => {
  let server: Server;
  let runs: EventStream<Run>;

  before(async () => {
    server = await Server.connect();
    runs = GetEventStream(Run, newWorkspace());
    await runs.count();
    await server.keepCopiesApart(NAME);
  });

  after(async () => {
    internal.streams.unregister(NAME);
    await server.close();
  });

  it("cost one query for 30 values, and count a copy of an event once", async () => {
    const events = PROCEDURES.flatMap((procedure) =>
      [1, 2, 3].map((minute) => run(procedure, minute)),
    );
    await runs.append(events);
    await runs.append(events);
    const before = await server.selects(NAME);

    const rows = await runs.readNewestOfEach({
      field: "procedure",
      values: PROCEDURES,
      limit: 2,
    });

    assert.equal((await server.selects(NAME)) - before, 1);
    assert.deepEqual(
      rows.map(({ events: newest }) => newest.map(({ _id }) => _id)),
      PROCEDURES.map((procedure) => [`${procedure}-3`, `${procedure}-2`]),
    );
  });
});
