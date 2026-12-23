export type Turns = <Result>(task: () => Promise<Result>) => Promise<Result>;

/** Runs tasks in the order they come, `atOnce` of them at the same time. */
export function createTurns(atOnce = 1): Turns {
  const waiting: (() => void)[] = [];
  let running = 0;
  return async (task) => {
    if (running === atOnce) {
      await new Promise<void>((resolve) => {
        waiting.push(resolve);
      });
    } else {
      running += 1;
      await Promise.resolve();
    }
    try {
      return await task();
    } finally {
      const next = waiting.shift();
      if (next) next();
      else running -= 1;
    }
  };
}
