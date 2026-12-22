import type {
  EventAggregateRow,
  EventFieldType,
  EventScalar,
} from "@antelopejs/interface-event-store";

import { isJsonObject, jsonOf, scalarOf, selected } from "./columns";
import type { Row } from "./connection";

type Cell = Row[number];

/** A value to select, its name in a row, and how to read its cell. */
export interface Output {
  as: string;
  sql: string;
  read: (cell: Cell) => EventScalar | null;
}

/** A column of a type, `null` where it is empty or holds no scalar. */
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
