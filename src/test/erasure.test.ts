import {
  EventField,
  type EventStream,
  Filterable,
  GetEventStream,
  internal,
  PurgeWorkspace,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";

import { at, newStreamName, newWorkspace, Server } from "./helpers/server";

function declareAccess(name: string) {
  @RegisterEventStream(name, { retention: "forever" })
  class Access extends WorkspaceEvent {
    @TimeField() declare at: Date;
    @Filterable() @EventField("string") declare member?: string;
    @Filterable() @EventField("json") declare actor?: { name: string };
  }
  return Access;
}

const ADA = {
  _id: "ada",
  at: at("01:00:00"),
  member: "ada@example.com",
  actor: { name: "Ada" },
};
const BOB = {
  _id: "bob",
  at: at("02:00:00"),
  member: "bob@example.com",
  actor: { name: "Bob" },
};
const HELD_BACK_MS = 250;
const isAda = [{ field: "actor.name", op: "eq", value: "Ada" }] as const;

describe("erasing events that have copies", () => {
  let server: Server;
  let name: string;
  let workspace: string;
  let accesses: EventStream<InstanceType<ReturnType<typeof declareAccess>>>;

  before(async () => {
    server = await Server.connect();
  });

  after(() => server.close());

  beforeEach(async () => {
    name = newStreamName();
    workspace = newWorkspace();
    accesses = GetEventStream(declareAccess(name), workspace);
    await accesses.append([ADA, BOB]);
    await server.keepCopiesApart(name);
  });

  afterEach(() => internal.streams.unregister(name));

  const mentionsOfAda = async () => {
    const [[count]] = await server.rows(
      `SELECT count() FROM ${server.table(name)} WHERE member LIKE 'ada%' OR actor LIKE '%Ada%'`,
    );
    return count;
  };
  const everyEvent = async () => (await accesses.read({ limit: 10 })).events;

  it("purges every copy a filter matches", async () => {
    await accesses.append([ADA, BOB]);
    assert.equal(await server.storedRows(name), 4);

    await accesses.purge({ filter: isAda });

    assert.deepEqual(await everyEvent(), [BOB]);
    assert.equal(await mentionsOfAda(), 0);
    await server.mergeAll(name);
    assert.deepEqual(await everyEvent(), [BOB]);
  });

  it("purges the copies the filter does not match, which would take the place of the one it does", async () => {
    await accesses.append([{ ...ADA, actor: { name: "Ada Lovelace" } }]);

    await accesses.purge({ filter: isAda });

    assert.deepEqual(await everyEvent(), [BOB]);
    await server.mergeAll(name);
    assert.deepEqual(await everyEvent(), [BOB]);
  });

  it("leaves an event of another date under the same id alone", async () => {
    const later = { ...BOB, _id: ADA._id, at: at("03:00:00") };
    await accesses.append([later]);

    await accesses.rewrite({ filter: isAda, set: { member: "erased" } });
    const erased = { ...ADA, member: "erased" };
    assert.deepEqual(await everyEvent(), [later, BOB, erased]);

    await accesses.purge({ filter: isAda });
    assert.deepEqual(await everyEvent(), [later, BOB]);
  });

  it("purges thousands of events that have a copy the filter does not match", async () => {
    const ids = Array.from({ length: 5000 }, () => randomUUID());
    await accesses.append(ids.map((_id) => ({ ...ADA, _id })));
    await accesses.append(ids.map((_id) => ({ ...BOB, _id, at: ADA.at })));

    await accesses.purge({ filter: isAda });

    assert.deepEqual(await everyEvent(), [BOB]);
  });

  it("purges a workspace with all its copies, and no other workspace", async () => {
    const others = GetEventStream(declareAccess(name), newWorkspace());
    await others.append([ADA]);
    await accesses.append([ADA, BOB]);

    await PurgeWorkspace(workspace);

    assert.equal(await accesses.count(), 0);
    await server.mergeAll(name);
    assert.equal(await accesses.count(), 0);
    assert.equal(await server.storedRows(name), 1);
    assert.equal(await others.count(), 1);
  });

  it("rewrites every copy, whatever a merge or a late retry brings", async () => {
    const { actor: _, ...known } = ADA;
    const erased = { ...known, member: "erased" };
    await accesses.append([ADA, { ...ADA, actor: { name: "Lady Lovelace" } }]);

    await accesses.rewrite({
      filter: isAda,
      set: { member: "erased", actor: null },
    });

    assert.deepEqual(await everyEvent(), [BOB, erased]);
    assert.equal(await mentionsOfAda(), 0);
    await accesses.append([ADA]);
    assert.deepEqual(await everyEvent(), [BOB, erased]);
    await server.mergeAll(name);
    assert.deepEqual(await everyEvent(), [BOB, erased]);
    assert.equal(await mentionsOfAda(), 0);
  });

  for (const [change, run, erased] of [
    ["purge", () => accesses.purge({ filter: isAda }), [BOB]],
    [
      "rewrite",
      () => accesses.rewrite({ filter: isAda, set: { actor: null } }),
      [BOB, { _id: ADA._id, at: ADA.at, member: ADA.member }],
    ],
  ] as const) {
    it(`resolves a ${change} once ClickHouse applied it, not before`, async () => {
      await server.run(`SYSTEM STOP MERGES ${server.table(name)}`);
      let isResolved = false;
      const changed = run().then(() => {
        isResolved = true;
      });

      await sleep(HELD_BACK_MS);
      assert.equal(isResolved, false);
      assert.deepEqual(await everyEvent(), [BOB, ADA]);

      await server.run(`SYSTEM START MERGES ${server.table(name)}`);
      await changed;
      assert.deepEqual(await everyEvent(), erased);
    });
  }

  it("brings an event back when it is appended after its purge", async () => {
    await accesses.purge({ filter: isAda });

    await accesses.append([ADA]);

    assert.deepEqual(await everyEvent(), [BOB, ADA]);
  });

  it("leaves the table alone when nothing matches", async () => {
    await accesses.purge({ to: at("01:00:00") });
    await accesses.purge({ filter: [{ field: "_id", op: "in", value: [] }] });

    const [[mutations]] = await server.rows(
      `SELECT count() FROM system.mutations WHERE table = '${name}'`,
    );
    assert.equal(mutations, 0);
  });
});
