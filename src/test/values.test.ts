import {
  type EventCondition,
  EventField,
  type EventPath,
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
import { randomUUID } from "node:crypto";

import { newStreamName, newWorkspace, Server } from "./helpers/server";

const NAME = newStreamName();

class Request extends WorkspaceEvent {
  @TimeField() declare at: Date;
  @Filterable() @EventField("string") declare uri?: string;
  @Filterable() @EventField("date") declare expiresAt?: Date;
  @Filterable() @EventField("json") declare body?: unknown;
  @Filterable() @EventField("string") declare _tenantId?: string;
  @Filterable() @EventField("string") declare "it's a `field`\\"?: string;
}

const HOSTILE = [
  "' OR 1 = 1 --",
  "\\' OR 1 = 1 --",
  "{p0:String}",
  "%",
  "\\N",
  "\u0000\t\r\n\\",
  "🦌 é",
];

const newLog = () => GetEventStream(Request, newWorkspace());

/** Declares the stream for one suite: the copy suites read all that stay declared. */
function useRequests(): void {
  before(() => {
    RegisterEventStream(NAME, { retention: "forever" })(Request);
  });

  after(() => internal.streams.unregister(NAME));
}

describe("text", () => {
  useRequests();

  it("matches text that looks like SQL to itself alone", async () => {
    const requests = newLog();
    await requests.append(
      HOSTILE.map((uri, index) => ({
        _id: `${index}`,
        at: new Date(index),
        uri,
        body: { [uri]: uri },
      })),
    );

    for (const [index, value] of HOSTILE.entries()) {
      for (const field of ["uri", `body.${value}`] as const) {
        for (const condition of [
          { field, op: "eq", value },
          { field, op: "in", value: [value] },
        ] as const) {
          const { events } = await requests.read({
            filter: [condition],
            limit: 10,
          });
          assert.deepEqual(events, [
            {
              _id: `${index}`,
              at: new Date(index),
              uri: value,
              body: { [value]: value },
            },
          ]);
        }
      }
    }
    await requests.rewrite({
      filter: [{ field: "_id", op: "eq", value: "0" }],
      set: { uri: HOSTILE[1], body: HOSTILE[1] },
    });
    assert.equal(
      await requests.count({
        filter: [{ field: "body", op: "eq", value: HOSTILE[1] }],
      }),
      1,
    );
  });

  it("stores half an emoji as U+FFFD, wherever it sits", async () => {
    const requests = newLog();
    const uris = [
      "cut \ud83e",
      "\udd8c cut",
      "a\ud83eb\udd8cc",
      "\udd8c\ud83e",
      "🦌",
    ];
    await requests.append(
      uris.map((uri, index) => ({ at: new Date(index), uri })),
    );
    const { events } = await requests.read({
      sort: { direction: "asc" },
      limit: 9,
    });
    assert.deepEqual(
      events.map(({ uri }) => uri),
      ["cut \ufffd", "\ufffd cut", "a\ufffdb\ufffdc", "\ufffd\ufffd", "🦌"],
    );
    const filter = [{ field: "uri", op: "in", value: uris }] as const;
    assert.equal(await requests.count({ filter }), uris.length);
  });

  it("refuses half an emoji in an id, where two ids would become one", async () => {
    const at = new Date(0);
    for (const half of ["\ud83e", "\udd8c"]) {
      const workspace = GetEventStream(Request, half);
      await assert.rejects(newLog().append([{ _id: half, at }]), TypeError);
      await assert.rejects(workspace.append([{ at }]), TypeError);
      await assert.rejects(workspace.count(), TypeError);
    }
  });
});

describe("a filter longer than one parameter of ClickHouse", () => {
  useRequests();

  it("finds, rewrites and purges thousands of ids", async () => {
    const requests = newLog();
    const ids = Array.from({ length: 5000 }, () => randomUUID());
    await requests.append(
      [...ids, "other"].map((_id) => ({ _id, at: new Date(0), uri: "/old" })),
    );
    const known = [{ field: "_id", op: "in", value: ids }] as const;

    assert.equal(await requests.count({ filter: known }), ids.length);
    await requests.rewrite({ filter: known, set: { uri: "/new" } });

    const { events } = await requests.read({
      filter: [{ field: "uri", op: "ne", value: "/new" }],
      limit: 10,
    });
    assert.deepEqual(
      events.map(({ _id }) => _id),
      ["other"],
    );
    await requests.purge({ filter: known });
    assert.equal(await requests.count(), 1);
  });

  it("finds and rewrites one long text", async () => {
    const requests = newLog();
    const long = `a${"🦌\\'\t".repeat(50_000)}`;
    await requests.append([
      { _id: "long", at: new Date(0), uri: long },
      { _id: "short", at: new Date(0), uri: "/short" },
    ]);
    const idsWhere = async (
      condition:
        | { op: "eq" | "contains"; value: string }
        | { op: "in"; value: string[] },
    ) => {
      const { events } = await requests.read({
        filter: [{ field: "uri", ...condition }],
        fields: ["_id"],
        limit: 10,
      });
      return events.map(({ _id }) => _id);
    };

    assert.deepEqual(await idsWhere({ op: "eq", value: long }), ["long"]);
    assert.deepEqual(await idsWhere({ op: "contains", value: long }), ["long"]);
    assert.deepEqual(await idsWhere({ op: "in", value: [long, "/short"] }), [
      "short",
      "long",
    ]);
    await requests.rewrite({
      filter: [{ field: "_id", op: "eq", value: "short" }],
      set: { uri: `${long}!` },
    });
    assert.deepEqual(await idsWhere({ op: "eq", value: `${long}!` }), [
      "short",
    ]);
  });
});

describe("a filter of more conditions than ClickHouse takes form fields", () => {
  useRequests();

  const CONDITIONS = 1100;
  const nameOf = (number: number) => `/${number}/`;
  const anyOf = (
    conditionOf: (number: number) => EventCondition<EventPath<Request>>,
  ) => [
    { any: Array.from({ length: CONDITIONS }, (_, at) => conditionOf(at)) },
  ];
  const FILTERS = {
    texts: anyOf((at) => ({ field: "uri", op: "eq", value: nameOf(at) })),
    "parts of a text": anyOf((at) => ({
      field: "uri",
      op: "contains",
      value: nameOf(at),
    })),
    dates: anyOf((at) => ({
      field: "expiresAt",
      op: "eq",
      value: new Date(at),
    })),
    "paths into json": anyOf((at) => ({
      field: "body.request.name",
      op: "eq",
      value: nameOf(at),
    })),
  };

  async function newLogOfOneMore() {
    const requests = newLog();
    await requests.append(
      Array.from({ length: CONDITIONS + 1 }, (_, at) => ({
        _id: String(at),
        at: new Date(0),
        uri: nameOf(at),
        expiresAt: new Date(at),
        body: { request: { name: nameOf(at) } },
      })),
    );
    return requests;
  }

  for (const [what, filter] of Object.entries(FILTERS)) {
    it(`finds what each condition on ${what} asks for`, async () => {
      const requests = await newLogOfOneMore();

      const { events } = await requests.read({
        filter,
        limit: CONDITIONS + 1,
        fields: [],
      });

      assert.deepEqual(
        events.map(({ _id }) => Number(_id)).toSorted((a, b) => a - b),
        Array.from({ length: CONDITIONS }, (_, at) => at),
      );
    });
  }

  it("rewrites and purges", async () => {
    const requests = await newLogOfOneMore();

    await requests.rewrite({ filter: FILTERS.dates, set: { uri: "/new" } });
    const rewritten = [{ field: "uri", op: "eq", value: "/new" }] as const;
    assert.equal(await requests.count({ filter: rewritten }), CONDITIONS);

    await requests.purge({ filter: FILTERS["paths into json"] });
    const { events } = await requests.read({ limit: 2, fields: [] });
    assert.deepEqual(
      events.map(({ _id }) => _id),
      [String(CONDITIONS)],
    );
  });
});

describe("dates", () => {
  useRequests();

  it("keeps a date to the millisecond, before 1970 too", async () => {
    const requests = newLog();
    const dates = [
      "1900-01-01T00:00:00.001Z",
      "1969-12-31T23:59:58.500Z",
      "1970-01-01T00:00:00.000Z",
      "2026-03-29T01:30:00.999Z",
      "2299-12-31T23:59:59.998Z",
    ].map((text) => new Date(text));
    await requests.append(dates.map((at) => ({ at, expiresAt: at })));

    const { events } = await requests.read({
      sort: { direction: "asc" },
      limit: 10,
    });

    assert.deepEqual(
      events.map(({ at }) => at),
      dates,
    );
    for (const value of dates) {
      assert.equal(
        await requests.count({
          from: value,
          to: new Date(value.getTime() + 1),
          filter: [{ field: "expiresAt", op: "eq", value }],
        }),
        1,
      );
    }
    assert.deepEqual(
      await requests.aggregate({
        measures: { first: { min: "expiresAt" }, last: { max: "at" } },
      }),
      [{ first: dates[0], last: dates.at(-1) }],
    );
  });

  it("refuses to store a date that ClickHouse would change", async () => {
    const requests = newLog();
    const at = new Date("2026-01-01T00:00:00Z");
    const never = new Date("9999-12-31T23:59:59.999Z");

    await assert.rejects(
      requests.append([{ at, expiresAt: never }]),
      RangeError,
    );
    await assert.rejects(requests.append([{ at: never }]), RangeError);
    await requests.append([{ at, expiresAt: at }]);
    await assert.rejects(
      requests.rewrite({ to: never, set: { expiresAt: never } }),
      RangeError,
    );
    assert.equal(await requests.count(), 1);
  });

  it("compares with dates out of its range", async () => {
    const requests = newLog();
    const [longAgo, never] = [new Date(-8.64e15), new Date(8.64e15)];
    const at = new Date("2026-01-01T00:00:00Z");
    await requests.append([{ at, expiresAt: at }]);

    assert.equal(await requests.count({ from: longAgo, to: never }), 1);
    assert.equal(await requests.count({ from: never }), 0);
    assert.equal(await requests.count({ to: longAgo }), 0);
    const matching = (op: "eq" | "gt" | "lt" | "ne", value: Date) =>
      requests.count({ filter: [{ field: "expiresAt", op, value }] });
    assert.deepEqual(
      [
        await matching("lt", never),
        await matching("gt", longAgo),
        await matching("eq", never),
        await matching("ne", never),
      ],
      [1, 1, 0, 1],
    );
  });
});

describe("numbers that add up to infinity", () => {
  it("count as 0 in the average of a rollup, and leave it a number", async () => {
    const [stream, tenantId] = [newStreamName(), newWorkspace()];
    @RegisterEventStream(stream, { retention: "forever" })
    class Payment extends WorkspaceEvent {
      @TimeField() declare at: Date;
      @EventField("number") declare amount: number;
    }
    const days = RegisterEventRollup(Payment, "days", {
      every: "day",
      groupBy: {},
      figures: { average: { avg: "amount" } },
      retention: "forever",
    });
    const [first, second] = [new Date("2026-01-01"), new Date("2026-01-02")];
    await GetEventStream(Payment, tenantId).append([
      { at: first, amount: Number.MAX_VALUE },
      { at: first, amount: Number.MAX_VALUE },
      { at: second, amount: 30 },
    ]);
    const read = () => GetEventRollup(days, tenantId).read({ groupBy: [] });
    assert.deepEqual(await read(), [{ average: 10 }]);

    await internal.expireEvents({ stream, tenantId }, second);
    assert.deepEqual(await read(), [{ average: 10 }]);
    internal.streams.unregister(stream);
  });
});

describe("the columns of a table", () => {
  useRequests();

  it("finds a path in json that ClickHouse alone could not parse", async () => {
    const requests = newLog();
    const at = new Date("2026-01-01T00:00:00Z");
    const numbers = [
      1.2345678901234567e20,
      -1.2345678901234567e20,
      0.000001234567890123456,
      1e21,
      Number.MAX_SAFE_INTEGER,
      -0.5,
    ];
    await requests.append([
      { _id: "numbers", at, body: { kind: "numbers", numbers } },
      { _id: "cut", at, body: { kind: "cut", agent: "deer \ud83e" } },
      {
        _id: "kept",
        at,
        body: { kind: "kept", text: "\\ud83e 🦌 12345678901234567890123" },
      },
    ]);

    const bodyOf = async (value: string) => {
      const { events } = await requests.read({
        filter: [{ field: "body.kind", op: "eq", value }],
        limit: 10,
      });
      return events.map(({ body }) => body);
    };
    assert.deepEqual(await bodyOf("numbers"), [{ kind: "numbers", numbers }]);
    assert.deepEqual(await bodyOf("cut"), [{ kind: "cut", agent: "deer �" }]);
    assert.deepEqual(await bodyOf("kept"), [
      { kind: "kept", text: "\\ud83e 🦌 12345678901234567890123" },
    ]);
  });

  it("reads an element of an array in json by its index", async () => {
    const requests = newLog();
    const at = new Date("2026-01-01T00:00:00Z");
    const bodies = {
      array: { list: ["a", { name: "b" }, ["c", 3]] },
      "big number": { list: [1.2345678901234567e20, { name: "b" }] },
      "key 0": { list: { first: "z", 0: "a", 1: { name: "b" } } },
      "other key": { list: { first: "a", second: { name: "b" } } },
      "no element": { list: [] },
      text: { list: "a" },
    };
    await requests.append(
      Object.entries(bodies).map(([_id, body]) => ({ _id, at, body })),
    );
    const idsWhere = async (
      field: `body.${string}`,
      value: string | number | null,
    ) => {
      const { events } = await requests.read({
        filter: [{ field, op: "eq", value }],
        fields: [],
        limit: 10,
      });
      return events.map(({ _id }) => _id).toSorted();
    };

    assert.deepEqual(await idsWhere("body.list.0", "a"), ["array", "key 0"]);
    assert.deepEqual(await idsWhere("body.list.0", 1.2345678901234567e20), [
      "big number",
    ]);
    assert.deepEqual(await idsWhere("body.list.1.name", "b"), [
      "array",
      "big number",
      "key 0",
    ]);
    assert.deepEqual(await idsWhere("body.list.2.1", 3), ["array"]);
    assert.deepEqual(await idsWhere("body.list.0", null), [
      "no element",
      "other key",
      "text",
    ]);
    assert.deepEqual(await idsWhere("body.list.00", "a"), []);

    const groups = await requests.aggregate({
      groupBy: { first: "body.list.0" },
      measures: { events: "count" },
    });
    assert.deepEqual(
      new Map(groups.map(({ first, events }) => [first, events])),
      new Map<string | number | null, number>([
        ["a", 2],
        [1.2345678901234567e20, 1],
        [null, 3],
      ]),
    );
  });

  it("stores fields named like its own columns, or like no column", async () => {
    const requests = newLog();
    const at = new Date("2026-01-01T00:00:00Z");
    const field = "it's a `field`\\";
    const request = { _id: "named", at, _tenantId: "mine", [field]: "here" };
    await requests.append([request]);

    const { events } = await requests.read({
      filter: [
        { field: "_tenantId", op: "eq", value: "mine" },
        { field, op: "contains", value: "HERE" },
      ],
      limit: 1,
    });

    assert.deepEqual(events, [request]);
  });

  it("appends a batch that spans more months than ClickHouse accepts by default", async () => {
    const requests = newLog();
    const months = Array.from({ length: 150 }, (_, month) => ({
      at: new Date(Date.UTC(2000, month, 1)),
    }));

    await requests.append(months);

    assert.equal(await requests.count(), 150);
  });
});

describe("a table the module did not create", () => {
  it("is refused and left as it is", async () => {
    const server = await Server.connect();
    const name = newStreamName();
    await server.run(
      `CREATE TABLE ${server.table(name)} (at DateTime) ENGINE = MergeTree ORDER BY at`,
    );
    const created = await server.createStatement(name);

    @RegisterEventStream(name, { retention: "forever" })
    class Taken extends WorkspaceEvent {
      @TimeField() declare at: Date;
    }

    await assert.rejects(
      GetEventStream(Taken, newWorkspace()).append([{ at: new Date() }]),
      /is not an event stream/,
    );
    assert.equal(await server.createStatement(name), created);
    internal.streams.unregister(name);
    await server.close();
  });
});
