/** A value as the driver binds it: a scalar, or a list for `Array(...)`. */
export type Bindable = string | number | boolean | null | readonly Bindable[];

/**
 * ClickHouse refuses a parameter over 131,072 bytes. Escaped, a character takes
 * 4 at most.
 */
const MAX_LENGTH = 30_000;
const PARTS = new RegExp(`.{1,${MAX_LENGTH}}`, "gsu");

/** The quotes and the comma around a value of a list. */
const SEPARATORS_LENGTH = 3;

function isLongText(value: Bindable): value is string {
  return typeof value === "string" && value.length > MAX_LENGTH;
}

/** The parameters of one SQL statement, bound on the server, never in the text. */
export class Statement {
  readonly params: Record<string, Bindable> = {};
  /** What `system.processes` lists the statement under while it runs. */
  queryId?: string;
  #count = 0;

  /** Binds a value and returns what stands for it in the SQL. */
  bind(type: string, value: Bindable): string {
    if (!isLongText(value)) return this.#parameter(type, value);
    const parts = value.match(PARTS) ?? [];
    return `concat(${parts.map((part) => this.#parameter("String", part)).join(", ")})`;
  }

  #parameter(type: string, value: Bindable): string {
    const name = `p${this.#count}`;
    this.#count += 1;
    this.params[name] = value;
    return `{${name}:${type}}`;
  }

  /** Binds values as arrays of a type, as many as their length asks for. */
  bindLists(
    type: string,
    values: readonly (string | number | boolean)[],
  ): string[] {
    const lists: (string | number | boolean)[][] = [];
    let length = MAX_LENGTH;
    for (const value of values) {
      const added = String(value).length + SEPARATORS_LENGTH;
      length += added;
      if (length > MAX_LENGTH) {
        lists.push([]);
        length = added;
      }
      lists[lists.length - 1].push(value);
    }
    return lists.map((list) =>
      isLongText(list[0])
        ? `[${this.bind(type, list[0])}]`
        : this.#parameter(`Array(${type})`, list),
    );
  }
}

function escaped(text: string, quote: string): string {
  const inside = text.replaceAll("\\", "\\\\").replaceAll(quote, `\\${quote}`);
  return quote + inside + quote;
}

export function identifier(name: string): string {
  return escaped(name, "`");
}

/** A text in the DDL clauses that take no parameter. */
export function literal(text: string): string {
  return escaped(text, "'");
}
