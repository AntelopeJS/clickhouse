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
  return `toJSONString(map('sum', ifNull(${sum}, 0), 'count', ifNull(${count}, 0)))`;
}

const totalOf = (part: "sum" | "count", averages: string) =>
  `sum(JSONExtractFloat(${averages}, '${part}'))`;

/**
 * Counts a figure over events. An average is a tuple of its sum and its count:
 * as `json`, a read of 1,000,000 events by 5,000 users took 208 ms and not 126.
 */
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
    ? `(sum(${values}), toFloat64(count(${values})))`
    : `${figure.op}(${values})`;
}

/** A figure of {@link countedFigure}, as a kept row holds it. */
export function storedFigure(
  { op }: EventFigureSchema,
  column: string,
): string {
  return op === "avg" ? averageOf(`${column}.1`, `${column}.2`) : column;
}

/** A figure of a kept row, as {@link countedFigure} gives it. */
export function keptFigure({ op }: EventFigureSchema, column: string): string {
  return op === "avg"
    ? `JSONExtract(ifNull(${column}, ''), 'Tuple(sum Float64, count Float64)')`
    : column;
}

/** Merges a figure over kept rows, into what one of them would hold. */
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

/** Merges figures of {@link countedFigure} into the value a read returns. */
export function readFigure(figure: EventFigureSchema, column: string): string {
  return figure.op === "avg"
    ? `sum(ifNotFinite(${column}.1, 0)) / nullIf(sum(${column}.2), 0)`
    : mergedFigure(figure, column);
}
