import { ApplyEventRetention } from "@antelopejs/interface-event-store";

import { Logger } from "./logger";

const MS_PER_HOUR = 3_600_000;
const FIRST_PASS_MS = 60_000;

/** Twice a day, so one pass that fails or runs late still leaves one a day. */
const PASS_EVERY_MS = 12 * MS_PER_HOUR;

/**
 * Applies the retention of every declared stream now and then, until stopped.
 *
 * @param finishLeft Finishes the changes of dead instances, before each pass
 * @returns Stops it
 */
export function applyRetentionDaily(
  finishLeft: () => Promise<void>,
): () => void {
  let timer = setTimeout(pass, FIRST_PASS_MS).unref();
  let isStopped = false;

  async function pass(): Promise<void> {
    for (const step of [finishLeft, ApplyEventRetention]) {
      try {
        await step();
      } catch (failure) {
        if (!isStopped) {
          Logger.Error("Retention was not applied whole:", failure);
        }
      }
    }
    if (!isStopped) timer = setTimeout(pass, PASS_EVERY_MS).unref();
  }

  return () => {
    isStopped = true;
    clearTimeout(timer);
  };
}
