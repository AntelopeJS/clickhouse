/** A value as the driver binds it: a scalar, or a list for `Array(...)`. */
export type Bindable = string | number | boolean | null | readonly Bindable[];

/** The parameters of one SQL statement, bound on the server, never in the text. */
export class Statement {
  readonly params: Record<string, Bindable> = {};
  /** What `system.processes` lists the statement under while it runs. */
  queryId?: string;
  #count = 0;

  /** Binds a value and returns what stands for it in the SQL. */
  bind(type: string, value: Bindable): string {
    const name = `p${this.#count}`;
    this.#count += 1;
    this.params[name] = value;
    return `{${name}:${type}}`;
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
