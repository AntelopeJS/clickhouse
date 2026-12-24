/** The `config` of the module in `antelope.config.ts`. */
export interface Options {
  /**
   * HTTP or HTTPS address of ClickHouse, `http://localhost:8123` when left out.
   * The `@clickhouse/client` driver reads its own options from the query
   * string, such as `?request_timeout=60000`.
   */
  url?: string;
  /** The user, `default` when left out. */
  username?: string;
  /** The password of the user, empty when left out. */
  password?: string;
  /**
   * The database that holds the tables, `antelopejs` when left out. The module
   * creates it when it is missing.
   */
  database?: string;
}

export const DEFAULT_URL = "http://localhost:8123";
export const DEFAULT_DATABASE = "antelopejs";
