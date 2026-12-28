import {
  ApplyEventRetention,
  type EventRetention,
  type EventStreamOptions,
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
import { setTimeout as sleep } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";

import { Connection } from "../connection";
import { applyRetentionDaily } from "../daily-retention";
import { start, stop } from "../index";
import { at, newStreamName, newWorkspace, Server } from "./helpers/server";

const MS_PER_MINUTE = 60_000;
const MS_PER_HOUR = 60 * MS_PER_MINUTE;
const MS_PER_DAY = 24 * MS_PER_HOUR;
const APPLIED_WITHIN_MS = 15_000;
/** How long an hour lasts for a timer of the daily pass. */
const HOUR_LASTS_MS = 5;

const daysAgo = (days: number) => new Date(Date.now() - days * MS_PER_DAY);

function declare(
  name: string,
  retention: EventStreamOptions<[tenantId: string]>["retention"],
) {
  @RegisterEventStream(name, { retention })
  class Log extends WorkspaceEvent {
    @TimeField() declare at: Date;
  }
  return Log;
}

describe("a fixed retention", () => {
  const workspace = newWorkspace();
  let server: Server;
  let name: string;

  before(async () => {
    server = await Server.connect();
  });

  after(() => server.close());

  beforeEach(() => {
    name = newStreamName();
  });

  afterEach(() => {
    internal.streams.unregister(name);
  });

  const countUnder = (retention: EventRetention) =>
    GetEventStream(declare(name, retention), workspace).count();

  it("deletes what expired in the merges of ClickHouse, without the daily pass", async () => {
    const logs = GetEventStream(declare(name, { days: 30 }), workspace);

    await logs.append([{ at: daysAgo(31) }, { at: daysAgo(29) }]);
    await server.mergeAll(name);

    assert.match(
      await server.createStatement(name),
      /toIntervalSecond\(2592000\)/,
    );
    assert.equal(await server.storedRows(name), 1);
  });

  it("loses nothing to the old one when it gets longer", async () => {
    const logs = GetEventStream(declare(name, { days: 30 }), workspace);
    await logs.count();
    await server.run(`SYSTEM STOP MERGES ${server.table(name)}`);
    await logs.append([{ at: daysAgo(40) }]);
    await logs.append([{ at: daysAgo(35) }]);

    assert.equal(await countUnder({ days: 60 }), 2);
    await server.run(`SYSTEM START MERGES ${server.table(name)}`);
    await server.mergeAll(name);

    assert.match(
      await server.createStatement(name),
      /toIntervalSecond\(5184000\)/,
    );
    assert.equal(await server.storedRows(name), 2);
  });

  it("loses nothing to the old one when it becomes forever, then fixed again", async () => {
    const logs = GetEventStream(declare(name, { days: 30 }), workspace);
    await logs.count();
    await server.run(`SYSTEM STOP MERGES ${server.table(name)}`);
    await logs.append([{ at: daysAgo(40) }]);
    await logs.append([{ at: daysAgo(35) }]);

    assert.equal(await countUnder("forever"), 2);
    assert.doesNotMatch(await server.createStatement(name), /TTL/);
    await server.run(`SYSTEM START MERGES ${server.table(name)}`);
    await server.mergeAll(name);
    assert.equal(await server.storedRows(name), 2);

    assert.equal(await countUnder({ days: 60 }), 2);
    await server.mergeAll(name);
    assert.equal(await server.storedRows(name), 2);
  });

  it("applies to the events stored before it", async () => {
    const logs = GetEventStream(declare(name, "forever"), workspace);
    await logs.append([{ at: daysAgo(40) }, { at: daysAgo(1) }]);

    await countUnder({ days: 30 });
    await server.mergeAll(name);

    assert.equal(await server.storedRows(name), 1);
  });

  it("deletes nothing when it is no number of days", async () => {
    const logs = GetEventStream(declare(name, { days: 0 }), workspace);

    await logs.append([{ at: daysAgo(1) }]);
    await server.mergeAll(name);

    assert.doesNotMatch(await server.createStatement(name), /TTL/);
    assert.equal(await server.storedRows(name), 1);
  });

  it("takes a turn only where a row of a rollup expired", async () => {
    const declared = RegisterEventRollup(declare(name, "forever"), "days", {
      every: "day",
      groupBy: {},
      figures: { logs: "count" },
      retention: "forever",
    });
    const days = GetEventRollup(declared, workspace);
    const row = { start: at("00:00:00"), logs: 7 };
    await days.restore([row]);
    const purgeBefore = (to: Date) =>
      internal.purgeKeptRows({
        stream: name,
        tenantId: workspace,
        rollup: "days",
        to,
        filter: [],
      });
    const claims = () => server.inserts(`${name}._turns`);
    const claimsBefore = await claims();

    await purgeBefore(at("00:00:00"));
    assert.equal(await claims(), claimsBefore);
    assert.deepEqual(await days.read(), [row]);

    await purgeBefore(at("01:00:00"));
    assert.notEqual(await claims(), claimsBefore);
    assert.deepEqual(await days.read(), []);
  });
});

describe("the daily pass", () => {
  beforeEach(() => {
    const start = globalThis.setTimeout;
    mock.method(globalThis, "setTimeout", (task: () => void, ms?: number) =>
      ms === undefined || ms < MS_PER_MINUTE
        ? start(task, ms)
        : start(task, (ms / MS_PER_HOUR) * HOUR_LASTS_MS),
    );
  });

  afterEach(() => {
    mock.restoreAll();
  });

  it("applies a retention read at runtime and one per workspace, again and again", async () => {
    let days = 30;
    const names = [newStreamName(), newStreamName()];
    const [short, unlimited] = [newWorkspace(), newWorkspace()];
    const runtime = GetEventStream(
      declare(names[0], () => ({ days })),
      short,
    );
    const perWorkspace = declare(names[1], (tenantId) =>
      tenantId === short ? { days: 7 } : "forever",
    );
    const logs = [
      runtime,
      GetEventStream(perWorkspace, unlimited),
      GetEventStream(perWorkspace, short),
    ];
    for (const stream of logs) {
      await stream.append([{ at: daysAgo(10) }, { at: daysAgo(1) }]);
    }
    const reach = async (expected: number[]) => {
      const deadline = performance.now() + APPLIED_WITHIN_MS;
      let counts: number[];
      do {
        await sleep(HOUR_LASTS_MS);
        counts = await Promise.all(logs.map((stream) => stream.count()));
      } while (
        !isDeepStrictEqual(counts, expected) &&
        performance.now() < deadline
      );
      assert.deepEqual(counts, expected);
    };

    const stop = applyRetentionDaily(
      () => Promise.resolve(),
      ApplyEventRetention,
    );
    try {
      await reach([2, 2, 1]);
      days = 5;
      await reach([1, 2, 1]);
    } finally {
      stop();
      for (const name of names) internal.streams.unregister(name);
    }
  });
});

describe("the pass of the module over a fixed retention", () => {
  const WORKSPACES = 5;
  let server: Server;
  let name: string;

  before(async () => {
    server = await Server.connect();
  });

  after(() => server.close());

  beforeEach(async () => {
    name = newStreamName();
    const Log = declare(name, { days: 30 });
    const workspaces = Array.from({ length: WORKSPACES }, newWorkspace);
    await GetEventStream(Log, workspaces[0]).count();
    await server.run(`SYSTEM STOP TTL MERGES ${server.table(name)}`);
    for (const workspace of workspaces) {
      await GetEventStream(Log, workspace).append([
        { at: daysAgo(40) },
        { at: daysAgo(1) },
      ]);
    }
  });

  afterEach(() => {
    mock.restoreAll();
    stop();
    internal.streams.unregister(name);
  });

  async function restartAndPass(): Promise<void> {
    const passes: (() => Promise<void>)[] = [];
    const timer = mock.method(
      globalThis,
      "setTimeout",
      (task: () => Promise<void>) => {
        passes.push(task);
        return setInterval(() => undefined, MS_PER_HOUR);
      },
    );
    stop();
    start();
    timer.mock.restore();
    await passes[0]();
  }

  it("deletes the expired events of every workspace in one mutation", async () => {
    await restartAndPass();

    assert.equal(await server.storedRows(name), WORKSPACES);
    const [[mutations]] = await server.rows(
      `SELECT count() FROM system.mutations WHERE table = '${name}'`,
    );
    assert.equal(Number(mutations), 1);
  });

  it("deletes nothing when the retention gets longer before the mutation runs", async () => {
    const held = mock.method(
      Connection.prototype,
      "mutate",
      async function (
        this: Connection,
        ...args: Parameters<Connection["mutate"]>
      ) {
        held.mock.restore();
        const longer = declare(name, { days: 60 });
        await GetEventStream(longer, newWorkspace()).count();
        await this.mutate(...args);
      },
    );

    await restartAndPass();

    assert.equal(held.mock.calls[0].arguments[0], name);
    assert.match(
      await server.createStatement(name),
      /toIntervalSecond\(5184000\)/,
    );
    assert.equal(await server.storedRows(name), 2 * WORKSPACES);
  });

  it("hides the streams it handled from its own list only", async () => {
    const { listStreams } = internal;
    const lists: ReturnType<typeof listStreams>[] = [];
    mock.method(internal, "listStreams", () => {
      lists.push(listStreams(), listStreams());
      return lists[0];
    });

    await restartAndPass();

    const isListed = (await Promise.all(lists)).map((streams) =>
      streams.some((stream) => stream.name === name),
    );
    assert.deepEqual(isListed, [false, true]);
  });
});
