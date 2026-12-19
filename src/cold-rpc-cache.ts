const MAX_MNEMON_READ_LRU = 512;
const MNEMON_READ_TTL_MS = 60_000;

export interface InflightCall<T> {
  readonly promise: Promise<T>;
  readonly controller: AbortController;
  waiters: number;
}

export interface MnemonReadIdentity {
  readonly size: number;
  readonly mtime: number;
  readonly revision: string;
}

interface MnemonReadEntry {
  readonly sessionId: string;
  readonly size: number;
  readonly mtime: number;
  readonly revision: string;
  readonly cachedAt: number;
  readonly response: unknown;
}

/** Deterministic JSON serialization for RPC coalescing and cache keys. */
export function stableSerialize(value: unknown): string {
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

/**
 * Coalesce simultaneous in-flight async calls sharing `key`, decoupling the
 * underlying work from individual callers' `AbortSignal`s and aborting the
 * shared request only once every active waiter cancels.
 */
export async function coalesceInflight<T>(
  map: Map<string, InflightCall<T>>,
  key: string,
  signal: AbortSignal,
  run: (sharedSignal: AbortSignal) => Promise<T>,
): Promise<T> {
  signal.throwIfAborted();
  let entry = map.get(key);
  if (entry === undefined) {
    const controller = new AbortController();
    const entryRef: { current?: InflightCall<T> } = {};
    const promise = run(controller.signal).finally(() => {
      if (entryRef.current !== undefined && map.get(key) === entryRef.current) {
        map.delete(key);
      }
    });
    // Prevent unhandled rejections if every waiter aborts before `run` settles.
    void promise.catch(() => {});
    const created: InflightCall<T> = {
      promise,
      controller,
      waiters: 0,
    };
    entryRef.current = created;
    entry = created;
    map.set(key, entry);
  }
  entry.waiters += 1;
  let released = false;
  const release = (aborted: boolean): void => {
    if (released) return;
    released = true;
    entry.waiters -= 1;
    if (aborted && entry.waiters === 0) {
      if (map.get(key) === entry) map.delete(key);
      entry.controller.abort(signal.reason);
    }
  };
  try {
    return await raceAbort(entry.promise, signal);
  } finally {
    release(signal.aborted);
  }
}

function setBoundedLru<K, V>(map: Map<K, V>, key: K, value: V, maxSize: number): void {
  map.delete(key);
  map.set(key, value);
  while (map.size > maxSize) {
    const oldest = map.keys().next().value;
    if (oldest === undefined) break;
    map.delete(oldest);
  }
}

/**
 * In-flight coalescer for `dshMnemon/settings` and bounded in-memory LRU cache
 * for cold `dshMnemon/read` calls keyed by `(principal, sessionId, payload)` and
 * validated against `(size, mtime, revision)`.
 */
export class MnemonColdCache {
  readonly inflightSettings = new Map<string, InflightCall<unknown>>();
  readonly inflightReads = new Map<string, InflightCall<unknown>>();
  private readonly readLru = new Map<string, MnemonReadEntry>();
  private globalGen = 0;
  private readonly sessionGens = new Map<string, number>();
  private disposed = false;

  snapshotGenerations(sessionId: string): { readonly global: number; readonly session: number } {
    return {
      global: this.globalGen,
      session: this.sessionGens.get(sessionId) ?? 0,
    };
  }

  isCurrent(
    sessionId: string,
    snapshot: { readonly global: number; readonly session: number },
  ): boolean {
    return (
      !this.disposed &&
      this.globalGen === snapshot.global &&
      (this.sessionGens.get(sessionId) ?? 0) === snapshot.session
    );
  }

  getRead(key: string, identity: MnemonReadIdentity, now = Date.now()): unknown {
    if (this.disposed) return undefined;
    const entry = this.readLru.get(key);
    if (entry === undefined) return undefined;
    if (
      now - entry.cachedAt >= MNEMON_READ_TTL_MS ||
      entry.size !== identity.size ||
      entry.mtime !== identity.mtime ||
      entry.revision !== identity.revision
    ) {
      this.readLru.delete(key);
      return undefined;
    }
    setBoundedLru(this.readLru, key, entry, MAX_MNEMON_READ_LRU);
    return entry.response;
  }

  setRead(
    key: string,
    sessionId: string,
    identity: MnemonReadIdentity,
    response: unknown,
    now = Date.now(),
  ): void {
    if (this.disposed) return;
    setBoundedLru(
      this.readLru,
      key,
      {
        sessionId,
        size: identity.size,
        mtime: identity.mtime,
        revision: identity.revision,
        cachedAt: now,
        response,
      },
      MAX_MNEMON_READ_LRU,
    );
  }

  invalidateSession(sessionId: string): void {
    this.sessionGens.set(sessionId, (this.sessionGens.get(sessionId) ?? 0) + 1);
    for (const [key, entry] of this.readLru) {
      if (entry.sessionId === sessionId) this.readLru.delete(key);
    }
  }

  invalidateAll(): void {
    this.globalGen += 1;
    this.readLru.clear();
  }

  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    for (const entry of this.inflightSettings.values()) entry.controller.abort();
    for (const entry of this.inflightReads.values()) entry.controller.abort();
    this.inflightSettings.clear();
    this.inflightReads.clear();
    this.readLru.clear();
    this.sessionGens.clear();
  }
}

const MAX_SKILL_LIST_LRU = 128;

interface SkillListCacheEntry<T> {
  readonly value: T;
  readonly cachedAt: number;
}

/**
 * Bounded LRU + in-flight coalescing + stale-while-revalidate cache for
 * `skills/list` responses keyed by resolved `(cwd, agentPreset)` or `sessionId`.
 */
export class SkillListCache<T> {
  private readonly lru = new Map<string, SkillListCacheEntry<T>>();
  private readonly inflight = new Map<string, InflightCall<T>>();
  private readonly bgControllers = new Set<AbortController>();
  private readonly freshTtlMs: number;
  private readonly staleTtlMs: number;
  private disposed = false;

  constructor(freshTtlMs = 15_000, staleTtlMs = 60_000) {
    this.freshTtlMs = freshTtlMs;
    this.staleTtlMs = Math.max(freshTtlMs, staleTtlMs);
  }

  async getOrFetch(
    key: string,
    signal: AbortSignal,
    fetcher: (fetchSignal: AbortSignal) => Promise<T>,
    now = Date.now(),
  ): Promise<T> {
    if (this.disposed || this.freshTtlMs <= 0) {
      return fetcher(signal);
    }
    const entry = this.lru.get(key);
    if (entry !== undefined) {
      const age = now - entry.cachedAt;
      if (age < this.freshTtlMs) {
        setBoundedLru(this.lru, key, entry, MAX_SKILL_LIST_LRU);
        return entry.value;
      }
      if (age < this.staleTtlMs) {
        setBoundedLru(this.lru, key, entry, MAX_SKILL_LIST_LRU);
        this.refreshInBackground(key, fetcher);
        return entry.value;
      }
      this.lru.delete(key);
    }
    const result = await coalesceInflight(this.inflight, key, signal, fetcher);
    if (!this.disposed) {
      setBoundedLru(this.lru, key, { value: result, cachedAt: now }, MAX_SKILL_LIST_LRU);
    }
    return result;
  }

  private refreshInBackground(
    key: string,
    fetcher: (fetchSignal: AbortSignal) => Promise<T>,
  ): void {
    if (this.disposed || this.inflight.has(key)) return;
    const ac = new AbortController();
    this.bgControllers.add(ac);
    void coalesceInflight(this.inflight, key, ac.signal, fetcher)
      .then((value) => {
        if (!this.disposed) {
          setBoundedLru(this.lru, key, { value, cachedAt: Date.now() }, MAX_SKILL_LIST_LRU);
        }
      })
      .catch(() => {})
      .finally(() => {
        this.bgControllers.delete(ac);
      });
  }

  invalidateAll(): void {
    this.lru.clear();
  }

  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    for (const entry of this.inflight.values()) entry.controller.abort();
    for (const ac of this.bgControllers) ac.abort();
    this.inflight.clear();
    this.bgControllers.clear();
    this.lru.clear();
  }
}

const MAX_FORGE_REVISIT_TRACKED = 512;

/**
 * Coalesces and decouples `forgePanel/revisit` (which returns `void` and pushes
 * updates asynchronously over `forgePanel/follow`) so session switches never
 * block on synchronous `git` / `gh` subprocess checks.
 */
export class AsyncForgeRevisitScheduler {
  private readonly lastRunAt = new Map<string, number>();
  private readonly inflight = new Map<string, AbortController>();
  private readonly cooldownMs: number;
  private disposed = false;

  constructor(cooldownMs = 30_000) {
    this.cooldownMs = cooldownMs;
  }

  /**
   * Schedule a background revisit unless one is already in-flight or ran within
   * the cooldown window. Returns whether a new background refresh was launched.
   */
  schedule(
    sessionId: string,
    runner: (signal: AbortSignal) => Promise<unknown>,
    now = Date.now(),
  ): boolean {
    if (this.disposed) return false;
    if (this.inflight.has(sessionId)) return false;
    const prev = this.lastRunAt.get(sessionId);
    if (prev !== undefined && now - prev < this.cooldownMs) return false;
    setBoundedLru(this.lastRunAt, sessionId, now, MAX_FORGE_REVISIT_TRACKED);
    const ac = new AbortController();
    this.inflight.set(sessionId, ac);
    void Promise.resolve()
      .then(() => runner(ac.signal))
      .catch(() => {})
      .finally(() => {
        if (this.inflight.get(sessionId) === ac) this.inflight.delete(sessionId);
      });
    return true;
  }

  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    for (const ac of this.inflight.values()) ac.abort();
    this.inflight.clear();
    this.lastRunAt.clear();
  }
}
