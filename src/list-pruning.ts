import type { SessionListRequest, SessionListValue } from "@deepseek-ai/dsh-api-session-controller";

/**
 * Default projection keys retained on each `session/list` summary row when
 * `lazySessionList` is enabled.
 *
 * Covers DSH core list consumers (`title`, `sessionListMetadata`,
 * `subagentCatalog`, `subagent`, `agentPreset`, `tokenUsage`),
 * `dsh-better-sidebar` / `dsh-context` (`agentTeam`, `subagentTiming`,
 * `tokenUsage`), and `dsh-kagari` (`turnOutline`). Per-session projections
 * such as `goal`, `better-goal-history`, `plan`, `todos`, `inbox`,
 * `permissions`, and `forgeChangeRequests` are omitted from list rows and
 * loaded on demand when a Session is opened via `follow` or `projections`.
 */
export const DEFAULT_LIST_PROJECTION_KEYS: readonly string[] = Object.freeze([
  "title",
  "sessionListMetadata",
  "subagentCatalog",
  "subagent",
  "agentPreset",
  "tokenUsage",
  "agentTeam",
  "subagentTiming",
  "turnOutline",
]);

interface InflightList {
  promise: Promise<SessionListValue>;
  readonly controller: AbortController;
  waiters: number;
}

/**
 * Create a `session/list` handler that coalesces simultaneous in-flight calls
 * with identical request parameters (zero TTL caching), aborts the underlying
 * call once every waiter cancels, optionally omits settled subagent child rows
 * whose parent is present in the same list (leaving all subagents on disk and
 * reachable via parent `subagentCatalog`), and optionally prunes each summary
 * row's `projections.values` down to the configured whitelist.
 */
export function createCoalescedSessionList(
  originalList: (request: SessionListRequest, signal: AbortSignal) => Promise<SessionListValue>,
  lazySessionList: boolean,
  listProjectionKeysSet: ReadonlySet<string>,
  omitInactiveSubagentsEnabled = false,
): (request: SessionListRequest, signal: AbortSignal) => Promise<SessionListValue> {
  const inflightLists = new Map<string, InflightList>();

  return async function (
    request: SessionListRequest,
    signal: AbortSignal,
  ): Promise<SessionListValue> {
    signal.throwIfAborted();
    const key = stableSerialize(request);
    let entry = inflightLists.get(key);
    if (entry === undefined) {
      const ac = new AbortController();
      const pending = originalList(request, ac.signal)
        .then((value) => {
          let next = omitInactiveSubagentsEnabled ? omitInactiveSubagents(value) : value;
          if (lazySessionList) next = pruneSessionList(next, listProjectionKeysSet);
          return next;
        })
        .finally(() => {
          if (inflightLists.get(key) === current) inflightLists.delete(key);
        });
      // Prevent unhandled rejections if every waiter aborts before `run` rejects.
      void pending.catch(() => {});
      const current: InflightList = {
        promise: pending,
        controller: ac,
        waiters: 0,
      };
      entry = current;
      inflightLists.set(key, entry);
    }
    entry.waiters += 1;
    let released = false;
    const release = (aborted: boolean): void => {
      if (released) return;
      released = true;
      entry.waiters -= 1;
      if (aborted && entry.waiters === 0) {
        if (inflightLists.get(key) === entry) inflightLists.delete(key);
        entry.controller.abort(signal.reason);
      }
    };
    try {
      return await raceAbort(entry.promise, signal);
    } finally {
      release(signal.aborted);
    }
  };
}

/**
 * Omit settled (non-running) subagent rows whose parent Session is present in
 * the same `session/list` response. All subagent sessions remain untouched on
 * disk and in the index, and remain directly accessible through their parent's
 * `subagentCatalog` projection and `session/follow`.
 *
 * Root sessions, ordinary forks, running subagents, and orphan subagents (whose
 * parent is absent from `items`) are always preserved verbatim.
 */
export function omitInactiveSubagents(result: SessionListValue): SessionListValue {
  if (typeof result !== "object" || result === null || !Array.isArray(result.items)) {
    return result;
  }
  const presentIds = new Set<string>();
  for (const item of result.items) {
    if (typeof item === "object" && item !== null && typeof item.sessionId === "string") {
      presentIds.add(item.sessionId);
    }
  }
  const kept = result.items.filter((item) => {
    if (typeof item !== "object" || item === null) return true;
    if (item.running === true) return true;
    const isSubagent =
      (item as { origin?: unknown }).origin === "subagent" ||
      (item.projections?.values as { subagent?: unknown } | undefined)?.subagent !== undefined;
    if (!isSubagent) return true;
    const parentId = (item as { parentSessionId?: unknown }).parentSessionId;
    if (typeof parentId !== "string" || !presentIds.has(parentId)) return true;
    return false;
  });
  if (kept.length === result.items.length) return result;
  return { ...result, items: kept };
}

/**
 * Filter each `session/list` summary row's `projections.values` down to the
 * configured whitelist without mutating the source payload, synthesizing
 * missing keys, or altering row count, order, or non-projection metadata.
 * Rows whose filtered `projections.values` become empty omit `projections`,
 * matching upstream `hintsOf` semantics.
 *
 * @param result - original `session/list` response value.
 * @param allowedKeys - whitelist of projection keys to retain.
 * @returns pruned `SessionListValue` (or `result` unchanged when no row changed).
 */
export function pruneSessionList(
  result: SessionListValue,
  allowedKeys: ReadonlySet<string>,
): SessionListValue {
  if (typeof result !== "object" || result === null || !Array.isArray(result.items)) {
    return result;
  }
  let changed = false;
  const nextItems = result.items.map((item) => {
    if (typeof item !== "object" || item === null) return item;
    const projections = item.projections;
    if (typeof projections !== "object" || projections === null) return item;
    const rawValues = projections.values as Readonly<Record<string, unknown>> | undefined;
    if (typeof rawValues !== "object" || rawValues === null) return item;

    const filtered: Record<string, unknown> = {};
    let kept = 0;
    let dropped = 0;
    for (const [key, val] of Object.entries(rawValues)) {
      if (allowedKeys.has(key)) {
        filtered[key] = val;
        kept += 1;
      } else {
        dropped += 1;
      }
    }
    if (dropped === 0 && kept > 0) return item;
    changed = true;
    if (kept === 0) {
      const rest = { ...item };
      delete (rest as { projections?: unknown }).projections;
      return rest;
    }
    return {
      ...item,
      projections: {
        ...projections,
        values: filtered as typeof projections.values,
      },
    };
  });
  if (!changed) return result;
  return { ...result, items: nextItems };
}

function stableSerialize(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map((item) => stableSerialize(item)).join(",")}]`;
  const keys = Object.keys(value as Record<string, unknown>).sort();
  const entries: string[] = [];
  for (const key of keys) {
    const entryVal = (value as Record<string, unknown>)[key];
    if (entryVal === undefined) continue;
    entries.push(`${JSON.stringify(key)}:${stableSerialize(entryVal)}`);
  }
  return `{${entries.join(",")}}`;
}

function raceAbort<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(signal.reason);
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error) => {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
}
