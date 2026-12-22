import type {
  EventFieldType,
  EventScalar,
  EventValue,
  JsonValue,
} from "@antelopejs/interface-event-store";

import { type Bindable, identifier } from "./statement";

/**
 * The columns the module adds to the declared fields. A field that starts with
 * an underscore gets a second one, so none can take these names.
 */
export const TENANT_COLUMN = "_tenantId";
export const ID_COLUMN = "_id";
export const VERSION_COLUMN = "_version";

export function columnNameOf(field: string): string {
  return field.startsWith("_") && field !== ID_COLUMN ? `_${field}` : field;
}

export function columnOf(field: string): string {
  return identifier(columnNameOf(field));
}

export type ScalarType = Exclude<EventFieldType, "json">;

/** Every date is in UTC, so its text means the same instant on every server. */
export const SQL_TYPES: Record<EventFieldType, string> = {
  string: "String",
  number: "Float64",
  boolean: "Bool",
  date: "DateTime64(3, 'UTC')",
  json: "String",
};

function isString(value: EventValue): value is string {
  return typeof value === "string";
}

function isNumber(value: EventValue): value is number {
  return typeof value === "number";
}

export function scalarTypeOf(value: EventScalar): ScalarType {
  if (value instanceof Date) return "date";
  if (isString(value)) return "string";
  return isNumber(value) ? "number" : "boolean";
}

const FIRST_INSTANT = Date.UTC(1900, 0, 1);
const LAST_INSTANT = Date.UTC(2299, 11, 31, 23, 59, 59, 999);

/**
 * A date as `DateTime64` reads it on every version, where a number means
 * milliseconds to one and seconds to another. A date out of the range of the
 * type becomes its first or last instant, which no stored date takes, so it
 * compares with every stored date as the original does.
 */
function dateText(date: Date): string {
  const inRange = Math.min(
    Math.max(date.getTime(), FIRST_INSTANT),
    LAST_INSTANT,
  );
  return new Date(inRange).toISOString().replace("T", " ").replace("Z", "");
}

export function operandOf(value: EventScalar): string | number | boolean {
  return value instanceof Date ? dateText(value) : value;
}

export function isJsonObject(
  value: EventValue,
): value is Extract<JsonValue, object> {
  return (
    typeof value === "object" && value !== null && !(value instanceof Date)
  );
}

const UNREADABLE = /\\ud[89a-f]|\d{19}/;
const TOKENS = /"[^"\\]*(?:\\.[^"\\]*)*"|-?\d[\d.e+-]*/g;
const LONG_INTEGER = /^-?\d{19,}$/;
const ESCAPES = /\\(?:(ud[89a-f][0-9a-f]{2})|.)/g;

function readableToken(token: string): string {
  if (LONG_INTEGER.test(token)) return Number(token).toExponential();
  if (!token.startsWith('"')) return token;
  return token.replaceAll(ESCAPES, (escape, loneSurrogate?: string) =>
    loneSurrogate ? "\\ufffd" : escape,
  );
}

/**
 * A JSON text that ClickHouse can parse. One integer over 64 bits or one half
 * of a surrogate pair makes some versions read the whole text as empty: the
 * integer takes an exponent, the half becomes U+FFFD as in any UTF-8 text.
 */
function jsonText(value: JsonValue): string {
  const text = JSON.stringify(value);
  return UNREADABLE.test(text) ? text.replaceAll(TOKENS, readableToken) : text;
}

/** What is stored of a value. Refuses a date that ClickHouse would change. */
export function storedOf(type: EventFieldType, value: EventValue): Bindable {
  if (value instanceof Date) {
    const time = value.getTime();
    if (time <= FIRST_INSTANT || time >= LAST_INSTANT) {
      throw new RangeError(
        `ClickHouse stores dates from 1900 to 2299, not ${value.toISOString()}`,
      );
    }
    return dateText(value);
  }
  if (value === null) return null;
  if (type === "json" || isJsonObject(value)) return jsonText(value);
  return isString(value) ? value.toWellFormed() : value;
}

/** The id of an event or a workspace. As U+FFFD, a half would merge two ids. */
export function identityOf(id: string): string {
  if (id.isWellFormed()) return id;
  throw new TypeError(`Half an emoji in the id ${JSON.stringify(id)}`);
}

/** What to select of a column for {@link scalarOf} to read. */
export function selected(type: EventFieldType, sql: string): string {
  return type === "date" ? `toUnixTimestamp64Milli(${sql})` : sql;
}

/** A scalar, from what {@link selected} gave. */
export function scalarOf(
  type: EventFieldType,
  cell: string | number | boolean,
): EventScalar {
  return type === "date" ? new Date(Number(cell)) : cell;
}

export function jsonOf(cell: string | number | boolean): JsonValue {
  // SAFETY: the text comes from JSON.stringify or from a JSON function of ClickHouse; JSON.parse types its value any.
  return JSON.parse(String(cell)) as JsonValue;
}
