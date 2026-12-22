import { ImplementInterface } from "@antelopejs/interface-core";
import * as eventStore from "@antelopejs/interface-event-store";

import type { Options } from "./config";
import { Connection } from "./connection";
import { applyRetentionDaily } from "./daily-retention";
import { createProvider } from "./provider";

export type { Options } from "./config";

let connection: Connection | undefined;
let stopRetention: (() => void) | undefined;

export async function construct(options?: Options): Promise<void> {
  connection = await Connection.open(options);
  ImplementInterface(eventStore, { internal: createProvider(connection) });
}

export function start(): void {
  stopRetention = applyRetentionDaily();
}

export function stop(): void {
  stopRetention?.();
}

export async function destroy(): Promise<void> {
  await connection?.close();
  connection = undefined;
}
