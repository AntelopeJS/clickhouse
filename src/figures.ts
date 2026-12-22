import type {
  EventFieldType,
  EventFigureSchema,
} from "@antelopejs/interface-event-store";

import { allOf, conditionSql, sourceAt } from "./conditions";
import type { EventTable } from "./event-table";
import type { Statement } from "./statement";

/**
 * The type of the column that holds a figure. An average holds its sum and its
 * count, as `json`, so that averages merge right.
 */
export function figureTypeOf(
  events: EventTable,
  figure: EventFigureSchema,
): EventFieldType {
  if (figure.op === "avg") return "json";
  const isDate = figure.op !== "count" && events.typeAt(figure.path) === "date";
  return isDate ? "date" : "number";
}

function averageOf(sum: string, count: string): string {
  return `toJSONString(map('sum', ifNull(${sum}, 0), 'count', ifNull(toFloat64(${count}), 0)))`;
}

const totalOf = (part: "sum" | "count", averages: string) =>
  `sum(JSONExtractFloat(${averages}, '${part}'))`;

/** Computes a figure from the events of a bucket. */
export function countedFigure(
  events: EventTable,
  figure: EventFigureSchema,
  statement: Statement,
): string {
  if (figure.op === "count") {
    const conditions = (figure.where ?? []).map((condition) =>
      conditionSql(events.types, condition, statement),
    );
    return `countIf(${allOf(conditions)})`;
  }
  const isDate = figureTypeOf(events, figure) === "date";
  const source = sourceAt(events.types, figure.path, statement);
  const values = source.as(isDate ? "date" : "number");
  return figure.op === "avg"
    ? averageOf(`sum(${values})`, `count(${values})`)
    : `${figure.op}(${values})`;
}

/** Merges a figure over the rows of a rollup, into what one row would hold. */
export function mergedFigure(
  { op }: EventFigureSchema,
  column: string,
): string {
  if (op === "avg") {
    return averageOf(totalOf("sum", column), totalOf("count", column));
  }
  return op === "count" || op === "sum"
    ? `ifNull(sum(${column}), 0)`
    : `${op}(${column})`;
}

/** Merges a figure over the rows of a rollup, into the value a read returns. */
export function readFigure(figure: EventFigureSchema, column: string): string {
  return figure.op === "avg"
    ? `${totalOf("sum", column)} / nullIf(${totalOf("count", column)}, 0)`
    : mergedFigure(figure, column);
}
