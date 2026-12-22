import { defineConfig } from "@antelopejs/interface-core/config";
import {
  ClickHouseContainer,
  type StartedClickHouseContainer,
} from "@testcontainers/clickhouse";

const IMAGE =
  process.env.CLICKHOUSE_TEST_IMAGE ??
  "clickhouse/clickhouse-server:26.8-alpine";

let container: StartedClickHouseContainer | undefined;

export default defineConfig({
  name: "clickhouse-test",
  cacheFolder: ".antelope/cache",
  modules: {
    local: {
      source: { type: "local", path: "." },
    },
  },
  test: {
    folder: "dist/test",
    async setup() {
      container = await new ClickHouseContainer(IMAGE).start();
      const config = {
        url: container.getHttpUrl(),
        username: container.getUsername(),
        password: container.getPassword(),
        database: "event_store_test",
      };
      process.env.CLICKHOUSE_TEST_URL = config.url;
      process.env.CLICKHOUSE_TEST_USERNAME = config.username;
      process.env.CLICKHOUSE_TEST_PASSWORD = config.password;
      process.env.CLICKHOUSE_TEST_DATABASE = config.database;
      return { modules: { local: { config } } };
    },
    async cleanup() {
      await container?.stop();
    },
  },
});
