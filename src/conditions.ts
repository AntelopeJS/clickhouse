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

/** A key that an array can hold: no text of JSON has a longer index. */
const INDEX = /^(?:0|[1-9]\d{0,8})$/;

/**
 * Finds where a path leads in a JSON text. ClickHouse takes an element of an
 * array by its position only, and a member of an object by its key. So a key
 * that can be an index is a variable that holds the position of either, 0 when
 * there is none. Reading the element as a text of its own would lose numbers:
 * ClickHouse 26.3 cannot parse the long integers that it writes there.
 *
 * @returns What gives a value of the place to the SQL that reads it
 */
function jsonPlace(
  column: string,
  keys: readonly string[],
  statement: Statement,
): (read: (place: string) => string) => string {
  const place = [`ifNull(${column}, 'null')`];
  const positions: { variable: string; sql: string }[] = [];
  for (const key of keys) {
    const member = statement.bind("String", key);
    if (!INDEX.test(key)) {
      place.push(member);
      continue;
    }
    const holder = place.join(", ");
    const element = statement.bind("UInt64", Number(key) + 1);
    const variable = `_position${positions.length}`;
    positions.push({
      variable,
      sql: `if(JSONType(${holder}) = 'Array', ${element}, indexOf(JSONExtractKeys(${holder}), ${member}))`,
    });
    place.push(variable);
  }
  return (read) =>
    positions.reduceRight(
      (sql, position) =>
        `arrayMap(${position.variable} -> ${sql}, [${position.sql}])[1]`,
      read(place.join(", ")),
    );
}

function jsonSource(
  column: string,
  keys: readonly string[],
  statement: Statement,
): Source {
  const at = jsonPlace(column, keys, statement);
  return {
    isEmpty: at((place) => `JSONType(${place}) = 'Null'`),
    as: (scalar) =>
      scalar === "date"
        ? "NULL"
        : at(
            (place) =>
              `if(JSONType(${place}) IN (${JSON_TYPES[scalar]}), ${JSON_READERS[scalar]}(${place}), NULL)`,
          ),
    group: at(
      (place) =>
        `if(JSONType(${place}) IN (${Object.values(JSON_TYPES).join(", ")}), JSONExtractRaw(${place}), NULL)`,
    ),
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
