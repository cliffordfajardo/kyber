import type { PendingQuery } from "kybersql/pglite";
import { type DependencyList, useEffect, useState } from "react";

interface Watched<T> {
  data: T[] | undefined;
  error: Error | undefined;
}

/** A query on the device, kept current. `deps` are the values it is made from: when one changes, it starts again. */
export function useWatch<T extends { id: string }>(query: () => PendingQuery<T[]>, deps: DependencyList): Watched<T> {
  const [state, setState] = useState<Watched<T>>({ data: undefined, error: undefined });
  useEffect(() => {
    let over = false;
    const show = (data: T[]) => over || setState({ data, error: undefined });
    const fail = (e: unknown) => over || setState((s) => ({ ...s, error: e as Error }));
    const live = query().watch({ key: (row) => row.id, onValue: show, onError: fail });
    live.then((l) => show(l.data), fail);
    return () => {
      over = true;
      live.then((l) => l.close(), () => {});
    };
  }, deps);
  return state;
}
