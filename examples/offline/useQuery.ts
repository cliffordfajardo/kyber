import { type DependencyList, useEffect, useState } from "react";
import type { PendingQuery } from "kybersql/pglite";

/**
 * A live query on this device's Postgres, as a hook. It returns `{ data, error, isLoading }`, as TanStack
 * Query's `useQuery` does, but has nothing to refetch or invalidate: it renders again after every commit
 * that changes its rows, made here or by anyone else. It is part of this example, not of kybersql.
 */
export function useQuery<T extends object>(query: () => PendingQuery<T[]>, deps: DependencyList) {
  const [state, setState] = useState<{ data?: T[]; error?: unknown }>({});

  useEffect(() => {
    let gone = false;
    const show = (data: T[]) => gone || setState({ data });
    const fail = (error: unknown) => gone || setState((last) => ({ ...last, error }));
    const live = query().watch({ onValue: show, onError: fail });
    live.then((l) => show(l.data), fail);
    return () => {
      gone = true;
      void live.then((l) => l.close(), () => {});
    };
  }, deps);

  return { data: state.data, error: state.error, isLoading: !state.data && !state.error };
}
