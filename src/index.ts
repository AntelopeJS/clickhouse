import { ImplementInterface } from "@antelopejs/interface-core";
import * as eventStore from "@antelopejs/interface-event-store";

import type { Options } from "./config";
import { Connection } from "./connection";
import { applyRetentionDaily } from "./daily-retention";
import { createProvider, type EventStore } from "./provider";

export type { Options } from "./config";

let connection: Connection | undefined;
let store: EventStore | undefined;
let stopRetention: (() => void) | undefined;

export async function construct(options?: Options): Promise<void> {
  connection = await Connection.open(options);
  store = createProvider(connection);
  ImplementInterface(eventStore, { internal: store.provider });
  eventStore.OfferNewestOfEach(store.readNewestOfEach);
}

export function start(): void {
  stopRetention = applyRetentionDaily(
    async () => store?.finishLeft(),
    async () => store?.applyRetention(),
  );
}

export function stop(): void {
  stopRetention?.();
}

export async function destroy(): Promise<void> {
  await store?.appendsSettled();
  await connection?.close();
  store = undefined;
  connection = undefined;
}
