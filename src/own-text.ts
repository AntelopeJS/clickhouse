import { deserialize, serialize } from "node:v8";

/** Values that only this module stores in ClickHouse, as text, and reads back. */
export class OwnText<Value> {
  readonly #format: "json" | "v8";

  /** @param format `json` reads well in ClickHouse, `v8` also keeps dates */
  constructor(format: "json" | "v8") {
    this.#format = format;
  }

  write(value: Value): string {
    return this.#format === "json"
      ? JSON.stringify(value)
      : serialize(value).toString("base64");
  }

  read(text: string): Value {
    const value: unknown =
      this.#format === "json"
        ? JSON.parse(text)
        : deserialize(Buffer.from(text, "base64"));
    // SAFETY: the text comes from `write`, which takes a value of this type.
    return value as Value;
  }
}
