import type {
  EventCondition,
  EventFieldType,
  EventScalar,
} from "@antelopejs/interface-event-store";

import {
  columnOf,
  operandOf,
  type ScalarType,
  scalarTypeOf,
  SQL_TYPES,
} from "./columns";
import type { Statement } from "./statement";

/** The type of each declared field, and of `_id`. */
export type FieldTypes = ReadonlyMap<string, EventFieldType>;

export interface Source {
  isEmpty: string;
  /** The value, or `NULL` when it is empty or of another type. */
  as(type: ScalarType): string;
  /** What to group by, `NULL` when the value is not a scalar. */
  group: string;
}

const JSON_TYPES: Record<Exclude<ScalarType, "date">, string> = {
  string: "'String'",
  number: "'Int64', 'UInt64', 'Double'",
  boolean: "'Bool'",
};
const JSON_READERS: Record<Exclude<ScalarType, "date">, string> = {
  string: "JSONExtractString",
  number: "JSONExtractFloat",
  boolean: "JSONExtractBool",
};

function jsonSource(
  column: string,
  keys: readonly string[],
  statement: Statement,
): Source {
  const place = [
    `ifNull(${column}, 'null')`,
    ...keys.map((key) => statement.bind("String", key)),
  ].join(", ");
  const type = `JSONType(${place})`;
  return {
    isEmpty: `${type} = 'Null'`,
    as: (scalar) =>
      scalar === "date"
        ? "NULL"
        : `if(${type} IN (${JSON_TYPES[scalar]}), ${JSON_READERS[scalar]}(${place}), NULL)`,
    group: `if(${type} IN (${Object.values(JSON_TYPES).join(", ")}), JSONExtractRaw(${place}), NULL)`,
  };
}

/** Finds a declared field, `_id`, or a path into a `json` field. */
export function sourceAt(
  types: FieldTypes,
  path: string,
  statement: Statement,
): Source {
  const [root, ...keys] = path.split(".");
  const column = columnOf(root);
  if (types.get(root) === "json") {
    return jsonSource(column, keys, statement);
  }
  return { isEmpty: `isNull(${column})`, as: () => column, group: column };
}

const COMPARISONS = { lt: "<", lte: "<=", gt: ">", gte: ">=" } as const;

function isOneOf(
  source: Source,
  values: readonly EventScalar[],
  statement: Statement,
): string {
  const byType = Map.groupBy(values, scalarTypeOf);
  return anyOf(
    [...byType].flatMap(([type, sameType]) =>
      statement
        .bindLists(SQL_TYPES[type], sameType.map(operandOf))
        .map((list) => `${source.as(type)} IN ${list}`),
    ),
  );
}

function equals(
  source: Source,
  value: EventScalar | null,
  statement: Statement,
): string {
  return value === null ? source.isEmpty : isOneOf(source, [value], statement);
}

function contains(source: Source, text: string, statement: Statement): string {
  return `position(lowerUTF8(${source.as("string")}), lowerUTF8(${statement.bind("String", text)})) > 0`;
}

/** How many conditions ClickHouse may compile into one function. */
const MAX_COMPILED = 100;

/**
 * ClickHouse compiles what it ran three times, which for an `UPDATE` on 900
 * conditions takes over 9 s. It compiles nothing through `materialize`, and
 * still finds the indexes that the conditions inside can use.
 */
function apart(condition: string): string {
  return `materialize(${condition})`;
}

function joined(conditions: readonly string[], word: "AND" | "OR"): string {
  if (conditions.length <= MAX_COMPILED) {
    return `(${conditions.join(` ${word} `)})`;
  }
  const groups = Array.from(
    { length: Math.ceil(conditions.length / MAX_COMPILED) },
    (_, at) => conditions.slice(at * MAX_COMPILED, (at + 1) * MAX_COMPILED),
  );
  return joined(
    groups.map((group) => apart(joined(group, word))),
    word,
  );
}

function anyOf(conditions: readonly string[]): string {
  return conditions.length > 0 ? joined(conditions, "OR") : "0";
}

export function allOf(conditions: readonly string[]): string {
  return conditions.length > 0 ? joined(conditions, "AND") : "1";
}

/** The events a condition is not met by, those it gives `NULL` for included. */
export function not(condition: string): string {
  return `NOT ifNull(${condition}, 0)`;
}

/** SQL that is true for the events that meet the condition, else 0 or `NULL`. */
export function conditionSql(
  types: FieldTypes,
  condition: EventCondition,
  statement: Statement,
): string {
  const nested = (each: EventCondition) => conditionSql(types, each, statement);
  if ("any" in condition) return apart(anyOf(condition.any.map(nested)));
  if ("all" in condition) return apart(allOf(condition.all.map(nested)));
  const source = sourceAt(types, condition.field, statement);
  switch (condition.op) {
    case "eq":
      return equals(source, condition.value, statement);
    case "ne":
      return not(equals(source, condition.value, statement));
    case "in":
      return isOneOf(source, condition.value, statement);
    case "contains":
      return contains(source, condition.value, statement);
    case "notContains":
      return not(contains(source, condition.value, statement));
    default: {
      const type = scalarTypeOf(condition.value);
      const operand = statement.bind(
        SQL_TYPES[type],
        operandOf(condition.value),
      );
      return `${source.as(type)} ${COMPARISONS[condition.op]} ${operand}`;
    }
  }
}
