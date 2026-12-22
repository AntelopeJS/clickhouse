/** Runs each task once the one before has settled. */
export type Turns = <Result>(task: () => Promise<Result>) => Promise<Result>;

export function createTurns(): Turns {
  let lastTurn: Promise<unknown> = Promise.resolve();
  return (task) => {
    const result = lastTurn.then(task);
    lastTurn = result.catch(() => undefined);
    return result;
  };
}
