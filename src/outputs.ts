import type {
  EventAggregateRow,
  EventFieldType,
  EventScalar,
  StoredEvent,
} from "@antelopejs/interface-event-store";

import {
  columnOf,
  ID_COLUMN,
  isJsonObject,
  jsonOf,
  scalarOf,
  selected,
} from "./columns";
import type { Row } from "./connection";
import { pickedFrom } from "./picked";

type Cell = Row[number];

export interface Output {
  as: string;
  sql: string;
  read: (cell: Cell) => EventScalar | null;
}

export function scalarOutput(
  as: string,
  type: EventFieldType,
  sql: string,
): Output {
  return {
    as,
    sql: selected(type, sql),
    read(cell) {
      if (cell === null) return null;
      if (type !== "json") return scalarOf(type, cell);
      const value = jsonOf(cell);
      return isJsonObject(value) ? null : value;
    },
  };
}

export function selectedList(outputs: readonly Output[]): string {
  return outputs.map(({ sql }) => sql).join(", ");
}

export function rowOf(
  outputs: readonly Output[],
  cells: readonly Cell[],
): EventAggregateRow {
  return Object.fromEntries(
    outputs.map(({ as, read }, index) => [as, read(cells[index])]),
  );
}

/** What to select for the paths of an event, and the event in the row it gives. */
export function eventOutput(
  paths: readonly string[],
  typeAt: (path: string) => EventFieldType,
) {
  const roots = [
    ...Map.groupBy(
      paths.map((path) => path.split(".")),
      ([root]) => root,
    ),
  ].filter(([root]) => root !== ID_COLUMN);
  const columns = [
    ID_COLUMN,
    ...roots.map(([root]) => selected(typeAt(root), columnOf(root))),
  ].join(", ");
  const eventOf = ([id, ...cells]: Row): StoredEvent => {
    const event: StoredEvent = { _id: String(id) };
    roots.forEach(([root, wanted], index) => {
      const cell = cells[index];
      if (cell === null) return;
      const type = typeAt(root);
      const below = wanted.map(([, ...keys]) => keys);
      const value =
        type === "json"
          ? pickedFrom(jsonOf(cell), below)
          : scalarOf(type, cell);
      if (value !== null) event[root] = value;
    });
    return event;
  };
  return { columns, eventOf };
}
