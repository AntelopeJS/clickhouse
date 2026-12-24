import { ClickHouseError } from "@clickhouse/client";

/** A call that waits for ClickHouse, and may share a statement with others. */
export interface SharedCall {
  settle: (outcome: Promise<void>) => void;
}

export function isServerError(outcome: Promise<void>): Promise<boolean> {
  return outcome.then(
    () => false,
    (failure: unknown) => failure instanceof ClickHouseError,
  );
}

export function settleAll(
  calls: readonly SharedCall[],
  outcome: Promise<void>,
): void {
  for (const { settle } of calls) settle(outcome);
}

/** Sends calls together. When ClickHouse refuses some, only those reject. */
export async function sendTogether<Call extends SharedCall>(
  calls: readonly Call[],
  send: (calls: readonly Call[]) => Promise<void>,
): Promise<void> {
  const outcome = send(calls);
  if (!(await isServerError(outcome)) || calls.length === 1) {
    settleAll(calls, outcome);
    return;
  }
  const half = Math.ceil(calls.length / 2);
  await sendTogether(calls.slice(0, half), send);
  await sendTogether(calls.slice(half), send);
}
