import type { JsonValue } from "@antelopejs/interface-event-store";

import { isJsonObject } from "./columns";

/** What lies at some paths of a value, in place. `null` when all are empty. */
export function pickedFrom(
  value: JsonValue,
  paths: readonly (readonly string[])[],
): JsonValue {
  if (paths.some((path) => path.length === 0)) return value;
  if (!isJsonObject(value)) return null;
  const members = new Map(Object.entries(value));
  const picked = [...Map.groupBy(paths, ([key]) => key)]
    .map(([key, wanted]) => {
      const below = wanted.map(([, ...rest]) => rest);
      return [key, pickedFrom(members.get(key) ?? null, below)] as const;
    })
    .filter(([, member]) => member !== null);
  return picked.length > 0 ? Object.fromEntries(picked) : null;
}
